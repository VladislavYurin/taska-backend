package ru.taska.security;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.time.Instant;
import java.util.Base64;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import reactor.core.publisher.Mono;
import ru.taska.dto.RefreshTokenResponseDto;
import ru.taska.entity.RefreshToken;
import ru.taska.entity.User;
import ru.taska.entity.UserStatus;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.repository.RefreshTokenRepository;
import ru.taska.repository.UserRepository;
import ru.taska.security.config.JwtProperties;
import ru.taska.service.AccountLockService;
import ru.taska.util.DataMaskingHelper;

@Service
@Slf4j
@RequiredArgsConstructor
public class RefreshTokenServiceImpl implements RefreshTokenService {

    private final RefreshTokenRepository refreshTokenRepository;
    private final UserRepository userRepository;
    private final JwtProperties jwtProperties;
    private final AccountLockService accountLockService;

    private static final String HASH_ALGORITHM = "SHA-256";

    private static final SecureRandom secureRandom = new SecureRandom();

    private String hashToken(String rawToken) {
        try {
            MessageDigest digest = MessageDigest.getInstance(HASH_ALGORITHM);
            byte[] hash = digest.digest(rawToken.getBytes(StandardCharsets.UTF_8));
            return Base64.getEncoder().encodeToString(hash);
        } catch (NoSuchAlgorithmException e) {
            throw new DomainException(DomainStatus.INTERNAL, "Hashing algorithm not available");
        }
    }

    private String generateRawToken() {
        byte[] bytes = new byte[32];
        secureRandom.nextBytes(bytes);
        return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
    }

    @Override
    @Transactional
    public Mono<String> createRefreshToken(User user) {
        return Mono.fromCallable(() -> {
            String rawToken = generateRawToken();
            String tokenHash = hashToken(rawToken); // SHA-256, всегда одинаковый для одного токена

            Instant now = Instant.now();
            RefreshToken refreshToken = RefreshToken.builder()
                    .userId(user.getId())
                    .tokenHash(tokenHash)
                    .issuedAt(now)
                    .expiresAt(now.plusSeconds(jwtProperties.getRefreshTokenTtl().getSeconds()))
                    .createdAt(now)
                    .build();

            log.debug("Creating refresh token for user: {}", user.getId());
            return new TokenPair(refreshToken, rawToken);
        }).flatMap(tokenPair -> refreshTokenRepository.save(tokenPair.refreshToken)
                .thenReturn(tokenPair.rawToken));
    }

    /**
     * Проверяет refresh-токен и, если он валиден, заменяет его.
     *
     * <p>Порядок:</p>
     * <ol>
     *   <li>найти валидный токен по хэшу (не истёкший, не отозванный);</li>
     *   <li>загрузить пользователя;</li>
     *   <li>снять истёкший лок через {@link AccountLockService#resolveLockState(User)}
     *       — это write-путь, транзакция уже открыта {@code @Transactional};</li>
     *   <li>проверить статус: {@code BLOCKED}, {@code INVITED}, {@code LOCKED}
     *       → {@code UNAUTHENTICATED};</li>
     *   <li>создать новый refresh, пометить старый как заменённый
     *       ({@code markReplacedIfActive}) — атомарно.</li>
     * </ol>
     *
     * <p>Если любая из проверок падает, старый refresh остаётся валидным:
     * отказ не должен «сжигать» токен.</p>
     *
     * @param rawToken сырой refresh-токен из клиента
     * @return результат валидации и ротации refresh-токена
     */
    @Override
    @Transactional
    public Mono<RefreshTokenResponseDto> validateAndRotate(String rawToken) {
        String tokenHash = hashToken(rawToken);

    log.debug("Validating and rotating refresh token: {}", DataMaskingHelper.maskJwt(tokenHash));

        Instant now = Instant.now();
    return refreshTokenRepository
        .findValidLegacyToken(tokenHash, now)
        .switchIfEmpty(
            Mono.error(
                new DomainException(
                    DomainStatus.UNAUTHENTICATED, "Invalid or expired refresh token")))
        .flatMap(
            existingToken ->
                // Правильная обработка проверки пользователя
                userRepository
                    .findByIdForUpdate(existingToken.getUserId())
                    .switchIfEmpty(
                        Mono.error(new DomainException(DomainStatus.NOT_FOUND, "User not found")))
                    .flatMap(accountLockService::resolveLockState)
                    .flatMap(
                        user -> {
                          // Проверки статуса — до создания нового токена,
                          // чтобы отказ не сжёг старый refresh
                          if (user.getStatus() == UserStatus.BLOCKED
                              || user.getStatus() == UserStatus.INVITED
                              || user.getStatus() == UserStatus.LOCKED) {
                            log.debug(
                                "Token refresh FAILED for user id={} status={}: token id={}",
                                user.getId(),
                                user.getStatus(),
                                existingToken.getId());
                            return Mono.error(
                                new DomainException(
                                    DomainStatus.UNAUTHENTICATED, "Invalid credentials"));
                          }
                          log.debug("Found existing token with id: {}", existingToken.getId());

                          String newRawToken = generateRawToken();
                          String newTokenHash = hashToken(newRawToken);

                          RefreshToken newRefreshToken =
                              RefreshToken.builder()
                                  .userId(existingToken.getUserId())
                                  .tokenHash(newTokenHash)
                                  .issuedAt(now)
                                  .expiresAt(
                                      now.plusSeconds(
                                          jwtProperties.getRefreshTokenTtl().getSeconds()))
                                  .createdAt(now)
                                  .build();

                          return refreshTokenRepository
                              .findValidLegacyToken(tokenHash, Instant.now())
                              .switchIfEmpty(
                                  Mono.error(
                                      new DomainException(
                                          DomainStatus.UNAUTHENTICATED, "Invalid refresh token")))
                              .then(refreshTokenRepository.save(newRefreshToken))
                              .flatMap(
                                  savedNewToken -> {
                                    log.debug("Saved new token with id: {}", savedNewToken.getId());
                                    return refreshTokenRepository
                                        .markReplacedIfActive(
                                            existingToken.getId(), newRefreshToken.getId(), now)
                                        .flatMap(
                                            updated ->
                                                updated == 1L
                                                    ? Mono.just(updated)
                                                    : Mono.error(
                                                        new DomainException(
                                                            DomainStatus.UNAUTHENTICATED,
                                                            "Invalid refresh token")))
                                        .thenReturn(
                                            new RefreshTokenResponseDto(
                                                savedNewToken, newRawToken));
                                  });
                        }));
    }

    // Вспомогательный класс
    private static class TokenPair {
        final RefreshToken refreshToken;
        final String rawToken;

        TokenPair(RefreshToken refreshToken, String rawToken) {
            this.refreshToken = refreshToken;
            this.rawToken = rawToken;
        }
    }
}