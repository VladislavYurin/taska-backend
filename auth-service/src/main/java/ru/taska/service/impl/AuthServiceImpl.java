package ru.taska.service.impl;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Map;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.codec.digest.DigestUtils;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.publisher.Mono;
import ru.taska.api.common.v1.UserContext;
import ru.taska.dto.AuthResponseDto;
import ru.taska.entity.Credential;
import ru.taska.entity.CredentialType;
import ru.taska.entity.HashingAlgorithm;
import ru.taska.entity.User;
import ru.taska.entity.UserStatus;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.mapper.UserMapper;
import ru.taska.repository.CredentialRepository;
import ru.taska.repository.InviteTokenRepository;
import ru.taska.repository.OutboxEventRepository;
import ru.taska.repository.UserRepository;
import ru.taska.security.JwtService;
import ru.taska.security.PasswordHashService;
import ru.taska.security.RefreshTokenService;
import ru.taska.security.config.SecurityProperties;
import ru.taska.service.AccountLockService;
import ru.taska.service.AuthService;
import ru.taska.util.DataMaskingHelper;
import ru.taska.util.JwtValidator;
import ru.taska.util.PasswordValidator;

/**
 * Реализация сервиса аутентификации.
 * <p>Обрабатывает логин с защитой от перебора паролей (блокировка при превышении лимита попыток)
 * и ротацию refresh-токенов.</p>
 *
 * <p>Поведение при блокировке (ADR: см. docs/adr-lock-behavior.md):</p>
 * <ul>
 *   <li>{@code LOCKED} — временный лок за неудачные попытки входа. Источник правды —
 *       {@code users.locked_until}. {@code LOCKED} <b>не</b> отзывает уже выпущенный
 *       access-токен: легитимная сессия на другом устройстве не должна страдать от
 *       перебора пароля третьей стороной. Лок снимается лениво на {@code login}
 *       (через {@link AccountLockService#resolveLockState(User)}) и на {@code refresh}
 *       (через {@link RefreshTokenService#validateAndRotate(String)}). {@code refresh}
 *       <b>не</b> выдаёт новые токены, пока аккаунт {@code LOCKED}.</li>
 *   <li>{@code BLOCKED} и {@code INVITED} — терминальные статусы (админский бан и
 *       незавершённая активация). Отзывают уже выпущенный access-токен немедленно:
 *       {@link #validateAccessToken(String)} читает статус из БД на каждом запросе.</li>
 * </ul>
 */
@Service
@Slf4j
@RequiredArgsConstructor
public class AuthServiceImpl implements AuthService {

    @org.springframework.beans.factory.annotation.Value("${taska.b2b.sessions.enabled:false}")
    private boolean nativeWebSessions;

    private final UserRepository userRepository;
    private final CredentialRepository credentialRepository;
    private final PasswordHashService passwordHashService;
    private final JwtService jwtService;
    private final RefreshTokenService refreshTokenService;
    private final SecurityProperties securityProperties;
    private final InviteTokenRepository inviteTokenRepository;
    private final OutboxEventRepository outboxEventRepository;
    private final UserMapper userMapper;
    private final PasswordValidator passwordValidator;
    private final JwtValidator jwtValidator;
    private final AccountLockService accountLockService;
    private final ru.taska.security.pat.PersonalAccessTokenService personalTokens;

    /**
     * Транзакционный оператор с propagation REQUIRES_NEW.
     *
     * <p>Явно указан через {@link Qualifier}, потому что в контексте два бина
     * {@link TransactionalOperator}:
     * <ul>
     *   <li>{@code transactionalOperator} — PROPAGATION_REQUIRED;</li>
     *   <li>{@code requiresNewTransactionalOperator} — PROPAGATION_REQUIRES_NEW.</li>
     * </ul>
     *
     * <p>{@code @Qualifier} копируется Lombok'ом с поля на параметр конструктора
     * благодаря {@code lombok.config} в корне модуля.
     */
    @Qualifier("requiresNewTransactionalOperator")
    private final TransactionalOperator requiresNewTransactionalOperator;

    /**
     * {@inheritDoc}
     */
    @Override
    public Mono<AuthResponseDto> login(String email, String password) {
        if (email == null || email.isBlank() || password == null || password.isBlank()) {
      return Mono.error(
          new DomainException(DomainStatus.FAILED_PRECONDITION, "Email and password are required"));
        }

        String normalizedEmail = email.trim().toLowerCase();

    return userRepository
        .findByEmail(normalizedEmail)
        .switchIfEmpty(
            Mono.error(new DomainException(DomainStatus.UNAUTHENTICATED, "Invalid credentials")))
        .flatMap(
            user ->
                credentialRepository
                    .findByUserIdAndCredentialType(user.getId(), CredentialType.PASSWORD)
                    .switchIfEmpty(
                        Mono.error(
                            new DomainException(
                                DomainStatus.UNAUTHENTICATED, "Invalid credentials")))
                    .flatMap(
                        credential ->
                            accountLockService
                                .resolveLockState(user)
                                .flatMap(
                                    refreshed -> {
                                      if (refreshed.getStatus() == UserStatus.LOCKED) {
                                        log.warn(
                                            "Login attempt for LOCKED user: {}",
                                            DataMaskingHelper.maskEmail(email));
                                        return Mono.error(
                                            accountLockedError(refreshed.getLockedUntil()));
                                      }
                                      if (refreshed.getStatus() == UserStatus.BLOCKED
                                          || refreshed.getStatus() == UserStatus.INVITED) {
                                        log.warn(
                                            "Login attempt for {} user: {}",
                                            refreshed.getStatus(),
                                            DataMaskingHelper.maskEmail(email));
                                        return Mono.error(
                                            new DomainException(
                                                DomainStatus.UNAUTHENTICATED,
                                                "Invalid credentials"));
                                      }
                                      return authenticate(refreshed, credential, password);
                                    })));
    }

    @Override
    public Mono<UserContext> authenticateOAuthCredentials(String email, String password) {
        return authenticateWebCredentials(email, password)
                .flatMap(this::legacyWebAccess).map(this::buildUserContext);
    }

    @Override
    public Mono<User> authenticateWebCredentials(String email, String password) {
    if (email == null
        || email.isBlank()
        || email.length() > 320
        || password == null
        || password.isBlank()
        || password.length() > 128)
      return Mono.error(new DomainException(DomainStatus.UNAUTHENTICATED, "Invalid credentials"));
    return userRepository
        .findByEmail(email.trim().toLowerCase(java.util.Locale.ROOT))
        .switchIfEmpty(
            Mono.error(new DomainException(DomainStatus.UNAUTHENTICATED, "Invalid credentials")))
        .flatMap(
            user ->
                credentialRepository
                    .findByUserIdAndCredentialType(user.getId(), CredentialType.PASSWORD)
                    .switchIfEmpty(
                        Mono.error(
                            new DomainException(
                                DomainStatus.UNAUTHENTICATED, "Invalid credentials")))
                    .flatMap(
                        credential ->
                            accountLockService
                                .resolveLockState(user)
                                .flatMap(
                                    current -> {
                                      if (current.getStatus() == UserStatus.LOCKED)
                                        return Mono.error(
                                            accountLockedError(current.getLockedUntil()));
                                      return current.getStatus() == UserStatus.ACTIVE
                                          ? Mono.just(current)
                                          : Mono.empty();
                                    })
                                .switchIfEmpty(
                                    Mono.error(
                                        new DomainException(
                                            DomainStatus.UNAUTHENTICATED, "Invalid credentials")))
                                .flatMap(
                                    current ->
                                        verifyPassword(credential, password, current)
                                            .flatMap(
                                                valid ->
                                                    requiresNewTransactionalOperator.transactional(
                                                        resetFailedAttempts(current, valid)
                                                            .thenReturn(
                                                                current))))));
    }

    /**
     * {@inheritDoc}
     */
    @Override
    @Transactional
    public Mono<AuthResponseDto> refresh(String refreshToken) {
        if (refreshToken == null || refreshToken.isBlank()) {
            return Mono.error(new DomainException(DomainStatus.INVALID_ARGUMENT, "Refresh token cannot be blank"));
        }

        // Статус и локаут проверяются внутри validateAndRotate — до создания нового токена,
        // чтобы отказ не сжигал старый refresh.
        return refreshTokenService.validateAndRotate(refreshToken)
                .flatMap(rotationResult -> {
                    String newRawRefreshToken = rotationResult.getRawToken();
                    UUID userId = rotationResult.getRefreshToken().getUserId();

                    return userRepository.findById(userId)
                            .switchIfEmpty(Mono.error(new DomainException(DomainStatus.NOT_FOUND, "User not found")))
                            .flatMap(this::legacyWebAccess)
                            .flatMap(user -> generateAccessTokenOnlySetRefreshToken(user, newRawRefreshToken));
                });
    }

    @Override
    @Transactional
    public Mono<Void> setPasswordByToken(String requestId, String token, String newPassword) {
        return setPasswordByToken(requestId, token, newPassword, null);
    }

    @Override
    @Transactional
    public Mono<Void> setPasswordByToken(String requestId, String token, String newPassword, String displayName) {
        String normalizedName = displayName == null ? null : ru.taska.util.DisplayNames.normalize(displayName);
        if (token == null || token.isBlank()) {
            return Mono.error(new DomainException(DomainStatus.INVALID_ARGUMENT, "Token required"));
        }

        passwordValidator.validate(newPassword);
        String tokenHash = hashToken(token);

        log.debug("setPasswordByToken: processing token hash: {}", DataMaskingHelper.maskJwt(tokenHash));

        if (token.length() > 256) {
            return Mono.error(new DomainException(DomainStatus.INVALID_ARGUMENT,
                    "Invite token is too long"));
        }
        // Lock the account before its tokens: same order as resend, preventing activation/resend races.
        return inviteTokenRepository.findByTokenHash(tokenHash)
                .flatMap(tokenEntity -> userRepository.findByIdForUpdate(tokenEntity.getUserId()))
                .filter(user -> user.getStatus() == UserStatus.INVITED)
                .switchIfEmpty(Mono.error(new DomainException(DomainStatus.UNAUTHENTICATED, "Invalid or expired token")))
                .flatMap(user -> inviteTokenRepository.markTokenAsUsedIfValid(tokenHash)
                        .flatMap(updated -> updated == 1 ? activateInvitedUser(user, newPassword, requestId, normalizedName)
                                .then(userRepository.confirmFreeSignup(user.getId(), tokenHash)).then()
                                : Mono.error(new DomainException(DomainStatus.UNAUTHENTICATED, "Invalid or expired token"))))
                .then();
    }

    @Override
    public Mono<ru.taska.dto.InvitationPreview> previewInvitation(String token) {
        if (token == null || token.isBlank() || token.length() > 256) return invalidInvitation();
        return inviteTokenRepository.findByTokenHash(hashToken(token))
                .filter(invite -> invite.getUsedAt() == null && invite.getExpiresAt().isAfter(java.time.Instant.now()))
                .flatMap(invite -> userRepository.findById(invite.getUserId())
                        .filter(user -> user.getStatus() == UserStatus.INVITED)
                        .map(user -> new ru.taska.dto.InvitationPreview(user.getEmail(), user.getDisplayName(),
                                user.getCreatedVia() == ru.taska.entity.UserCreatedVia.SIGNUP ? "SIGNUP" : "INVITATION", invite.getExpiresAt())))
                .switchIfEmpty(invalidInvitation());
    }

    private <T> Mono<T> invalidInvitation() {
        return Mono.error(new DomainException(DomainStatus.UNAUTHENTICATED, "Invalid or expired token"));
    }

    private Mono<Void> activateInvitedUser(User user, String newPassword, String requestId, String displayName) {
        return credentialRepository.findByUserIdAndCredentialType(user.getId(), CredentialType.PASSWORD)
                .defaultIfEmpty(createEmptyCredential(user.getId()))
                .flatMap(credential -> Mono.fromCallable(() -> passwordHashService.encode(newPassword, HashingAlgorithm.BCRYPT))
                        .subscribeOn(reactor.core.scheduler.Schedulers.boundedElastic())
                        .flatMap(hash -> {
                            credential.setSecretHash(hash);
                            credential.setAlgo(HashingAlgorithm.BCRYPT);
                            return credentialRepository.save(credential);
                        }))
                .then(Mono.defer(() -> personalTokens.revokeAll(user, "PASSWORD_CHANGED", requestId)))
                .then(Mono.defer(() -> {
                    user.setStatus(UserStatus.ACTIVE);
                    if (displayName != null) user.setDisplayName(displayName);
                    return userRepository.save(user)
                            .then(Mono.fromCallable(() -> userMapper.buildUserActivatedOutboxEvent(user, requestId)))
                            .flatMap(outboxEventRepository::save);
                })).then();
    }

    /**
     * {@inheritDoc}
     * <p>Читает статус пользователя из БД на каждом вызове.</p>
     *
     * <p>Отзывает уже выпущенный access-токен немедленно для терминальных статусов:</p>
     * <ul>
     *   <li>{@code BLOCKED} — админский бан;</li>
     *   <li>{@code INVITED} — аккаунт не активирован.</li>
     * </ul>
     *
     * <p>Для {@code LOCKED} access-токен <b>не</b> отзывается: лок — это анти-брутфорс
     * на форме входа, легитимная сессия на другом устройстве не должна страдать.
     * Метод лок <b>не</b> снимает.
     * Истёкшее окно снимается на ближайшем {@code login} или {@code refresh}.</p>
     */
    @Override
    public Mono<UserContext> validateAccessToken(String accessToken) {
        if (accessToken != null && accessToken.startsWith(ru.taska.security.pat.PersonalAccessTokenService.PREFIX)) {
            return personalTokens.validate(accessToken);
        }
        if (accessToken != null && accessToken.startsWith("tsk_")) {
      return Mono.error(new DomainException(DomainStatus.UNAUTHENTICATED, "Invalid access token"));
        }
    return jwtValidator
        .validate(accessToken)
        .flatMap(
            claims -> {
              UUID userId = UUID.fromString(claims.getSubject());
              return userRepository
                  .findById(userId)
                  .switchIfEmpty(
                      Mono.error(
                          () -> {
                            log.debug("User not found, userId: {}", userId);
                            return new DomainException(
                                DomainStatus.UNAUTHENTICATED, "User not found");
                          }))
                  .filter(
                      user -> validGeneration(claims.get("password_version"), user.getPasswordVersion()))
                  .switchIfEmpty(
                      Mono.error(
                          new DomainException(DomainStatus.UNAUTHENTICATED, "Token revoked")))
                  .flatMap(this::validateUserStatus)
                  .flatMap(this::legacyWebAccess)
                  .map(this::buildUserContext);
            });
        }

    private Credential createEmptyCredential(UUID userId) {
        return Credential.builder()
                .userId(userId)
                .credentialType(CredentialType.PASSWORD)
                .algo(HashingAlgorithm.BCRYPT)
                .failedAttempts(0)
                .build();
    }

    private String hashToken(String rawToken) {
        return DigestUtils.sha256Hex(rawToken);
    }

    /**
     * Проверяет статус пользователя для доступа по access-токену.
     *
     * <p>Режет только терминальные статусы: {@code BLOCKED} (админский бан) и
     * {@code INVITED} (не завершена активация). {@code LOCKED} не режется — лок
     * это анти-брутфорс формы входа; access-токен легитимной сессии продолжает
     * работать.</p>
     */
    private Mono<User> validateUserStatus(User user) {
        return switch (user.getStatus()) {
            case BLOCKED -> {
                log.warn("User is blocked, userId: {}", user.getId());
                yield Mono.error(new DomainException(DomainStatus.UNAUTHENTICATED, "User not found or inactive"));
            }
            case INVITED -> {
                log.warn("User is not activated, userId: {}", user.getId());
                yield Mono.error(new DomainException(DomainStatus.UNAUTHENTICATED, "User not found or inactive"));
            }
            default -> Mono.just(user);
        };
    }

    private UserContext buildUserContext(User user) {
    return ru.taska.util.UserContexts.builder(user)
        .setTokenKind(ru.taska.api.common.v1.AccessTokenKind.ACCESS_TOKEN_KIND_JWT)
        .setAuthVersion(user.getAuthVersion())
        .build();
    }

    private Mono<AuthResponseDto> authenticate(User user, Credential credential, String password) {
    return verifyPassword(credential, password, user)
        .flatMap(
            valid ->
                requiresNewTransactionalOperator.transactional(
                    resetFailedAttempts(user, valid)
                        .then(Mono.defer(() -> generateTokens(user.getId())))));
    }
    /**
     * Сверяет переданный пароль с хэшем в учётных данных.
     *
     * @param credential  учётные данные
     * @param rawPassword пароль в открытом виде
     * @param user        пользователь (для логирования)
     * @return учётные данные при успешной проверке, иначе обработка неудачной попытки
     */
    private Mono<Credential> verifyPassword(Credential credential, String rawPassword, User user) {
    return passwordHashService
        .matches(credential, rawPassword)
        .subscribeOn(reactor.core.scheduler.Schedulers.boundedElastic())
        .flatMap(
            matches -> {
              if (matches) {
                log.info(
                    "Successful login for user: {}", DataMaskingHelper.maskEmail(user.getEmail()));
                return Mono.just(credential);
              } else {
                log.warn(
                    "Failed login attempt for user: {}",
                    DataMaskingHelper.maskEmail(user.getEmail()));
                return handleFailedAttempt(credential, user);
              }
            });
    }

    /**
     * Обрабатывает неудачную попытку входа: увеличивает счётчик, при необходимости
     * переводит аккаунт в {@code LOCKED} и проставляет {@code lockedUntil}.
     *
     * @param credential учётные данные
     * @param user       пользователь
     * @return никогда не возвращает успех, всегда ошибка {@link DomainException}
     */
  private Mono<Credential> handleFailedAttempt(Credential credential, User observed) {
    // Independent transaction persists the attempt even when the caller fails. Lock account
    // before reading credential so a concurrent reset can never be overwritten by this snapshot.
    return requiresNewTransactionalOperator
        .transactional(
            userRepository
                .findByIdForUpdate(observed.getId())
                .filter(current -> current.getAuthVersion() == observed.getAuthVersion())
                .flatMap(
                    current ->
                        credentialRepository
                            .findByUserIdAndCredentialType(current.getId(), CredentialType.PASSWORD)
                            .filter(
                                fresh ->
                                    java.util.Objects.equals(
                                        fresh.getSecretHash(), credential.getSecretHash()))
                            .flatMap(
                                fresh -> {
                                  int attempts = fresh.getFailedAttempts() + 1;
                                  boolean lock =
                                      attempts >= securityProperties.getMaxFailedAttempts();
                                  Instant now = Instant.now();
                                  Instant until =
                                      lock
                                          ? now.plus(securityProperties.getLockDuration())
                                              .truncatedTo(ChronoUnit.MICROS)
                                          : null;
                                  fresh.setFailedAttempts(attempts);
                                  fresh.setLastFailedAt(now);
                                  Mono<?> updateUser = Mono.empty();
                                  if (lock
                                      && (current.getStatus() == UserStatus.ACTIVE
                                          || current.getStatus() == UserStatus.LOCKED)) {
                                    current.setStatus(UserStatus.LOCKED);
                                    current.setLockedUntil(until);
                                    updateUser = userRepository.save(current);
                                  }
                                  return credentialRepository
                                      .save(fresh)
                                      .then(updateUser)
                                      .thenReturn(
                                          lock
                                              ? accountLockedError(until)
                                              : new DomainException(
                                                  DomainStatus.UNAUTHENTICATED,
                                                  "Invalid credentials"));
                                }))
                .defaultIfEmpty(
                    new DomainException(DomainStatus.UNAUTHENTICATED, "Invalid credentials")))
        .flatMap(Mono::error);
  }

  static boolean validGeneration(Object claim, long current) {
    // Compatibility: JWT issued before generation tracking belongs only to generation one.
    if (claim == null) return current == 1;
    if (!(claim instanceof Number n)) return false;
    return n.longValue() > 0
        && n.longValue() == current
        && n.toString().equals(Long.toString(n.longValue()));
    }

    private DomainException accountLockedError(Instant lockedUntil) {
        return new DomainException(DomainStatus.PERMISSION_DENIED,
                "Account is locked until " + lockedUntil + ". Try again later.",
                lockedUntil == null ? Map.of("code", "ACCOUNT_LOCKED")
                        : Map.of("code", "ACCOUNT_LOCKED", "lockedUntil", lockedUntil.toString()));
    }

    /**
     * Сбрасывает счётчик неудачных попыток и лок после успешного входа.
     *
     * @param user       пользователь
     * @param credential учётные данные
     * @return сохранённые учётные данные
     */
  private Mono<Void> resetFailedAttempts(User observed, Credential credential) {
    // The enclosing login transaction retains this lock through token issuance.
    return userRepository
        .findByIdForUpdate(observed.getId())
        .filter(
            current ->
                current.getAuthVersion() == observed.getAuthVersion()
                    && current.getStatus() == UserStatus.ACTIVE)
        .switchIfEmpty(
            Mono.error(new DomainException(DomainStatus.UNAUTHENTICATED, "Invalid credentials")))
        .flatMap(
            current ->
                credentialRepository.findByUserIdAndCredentialType(
                    current.getId(), CredentialType.PASSWORD))
        .filter(
            fresh -> java.util.Objects.equals(fresh.getSecretHash(), credential.getSecretHash()))
        .switchIfEmpty(
            Mono.error(new DomainException(DomainStatus.UNAUTHENTICATED, "Invalid credentials")))
        .flatMap(
            fresh -> {
              fresh.setFailedAttempts(0);
              fresh.setLastFailedAt(null);
              return credentialRepository.save(fresh);
            })
        .then();
    }

    /**
     * Генерирует новую пару access + refresh токенов для пользователя.
     *
     * @param userId идентификатор пользователя
     * @return DTO с токенами
     */
    private Mono<AuthResponseDto> generateTokens(UUID userId) {
        return userRepository.findById(userId)
                .switchIfEmpty(Mono.error(new DomainException(DomainStatus.NOT_FOUND, "User not found")))
                .flatMap(this::legacyWebAccess)
                .flatMap(user -> jwtService.generateAccessToken(user)
                        .zipWith(refreshTokenService.createRefreshToken(user))
                        .zipWith(jwtService.getExpiresIn())
                        .map(tuple -> {
                            String accessToken = tuple.getT1().getT1();
                            String rawRefreshToken = tuple.getT1().getT2();
                            Long expiresIn = tuple.getT2();

                            return AuthResponseDto.builder()
                                    .accessToken(accessToken)
                                    .refreshToken(rawRefreshToken)
                                    .expiresIn(expiresIn)
                                    .build();
                        })
                );
    }

    private Mono<User> legacyWebAccess(User user) {
        return nativeWebSessions && user.getGlobalRole() == ru.taska.domain.GlobalRole.GLOBAL_ADMIN
                ? Mono.error(new DomainException(DomainStatus.PERMISSION_DENIED, "Требуется подтверждение MFA",
                    java.util.Map.of("code", "MFA_REQUIRED")))
                : Mono.just(user);
    }

    /**
     * Генерирует только новый access-токен, используя уже существующий (новый) refresh-токен.
     * Применяется при ротации refresh-токена.
     *
     * @param user            пользователь
     * @param newRefreshToken уже созданный сырой refresh-токен
     * @return DTO с токенами
     */
    private Mono<AuthResponseDto> generateAccessTokenOnlySetRefreshToken(User user, String newRefreshToken) {
        return jwtService.generateAccessToken(user)
                .zipWith(jwtService.getExpiresIn())
                .map(tuple -> AuthResponseDto.builder()
                        .accessToken(tuple.getT1())
                        .refreshToken(newRefreshToken)
                        .expiresIn(tuple.getT2())
                        .build()
                );
    }
}
