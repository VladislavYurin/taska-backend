package ru.taska.oauth;

import java.time.Clock;
import ru.taska.brand.ProductBrand;
import java.util.Optional;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.MfaChallenge;
import ru.taska.domain.GlobalRole;
import ru.taska.dto.AuthResponseDto;
import ru.taska.entity.Credential;
import ru.taska.entity.CredentialType;
import ru.taska.entity.User;
import ru.taska.entity.UserCreatedVia;
import ru.taska.entity.UserStatus;
import ru.taska.mapper.UserMapper;
import ru.taska.repository.CredentialRepository;
import ru.taska.repository.InviteTokenRepository;
import ru.taska.repository.OutboxEventRepository;
import ru.taska.repository.UserRepository;
import ru.taska.security.JwtService;
import ru.taska.security.RefreshTokenService;
import ru.taska.security.session.AdminMfaStore;
import ru.taska.security.session.TenantAccessIssuer;
import ru.taska.security.session.WebSessionStore;
import ru.taska.service.AccountLockService;
import ru.taska.util.DisplayNames;

@Service
@RequiredArgsConstructor
public class OAuthAccountService {
    @org.springframework.beans.factory.annotation.Value("${taska.b2b.sessions.enabled:false}")
    private boolean nativeWebSessions;
    private final ProductBrand brand;
    private final UserRepository users;
    private final CredentialRepository credentials;
    private final InviteTokenRepository invitations;
    private final OutboxEventRepository outbox;
    private final UserMapper mapper;
    private final DatabaseClient database;
    private final AccountLockService locks;
    private final JwtService jwt;
    private final RefreshTokenService refresh;
    private final Clock clock;
    private final ru.taska.config.props.SignupProperties signup;
    private final ObjectProvider<AdminMfaStore> adminMfa;
    private final ObjectProvider<WebSessionStore> webSessions;
    private final ObjectProvider<TenantAccessIssuer> accessIssuer;

    record WebSignIn(AuthResponseDto session, MfaChallenge challenge) {}

    /** Состояние аккаунта и флаг регистрации повторно проверяются под блокировкой. */
    public Mono<Void> check(OAuthIdentity identity) { return check(identity, true); }
    public Mono<Void> checkSignIn(OAuthIdentity identity) { return check(identity, false); }
    private Mono<Void> check(OAuthIdentity identity, boolean signupPolicy) {
        return binding(identity).flatMap(credential -> users.findById(credential.getUserId()))
                .switchIfEmpty(Mono.defer(() -> users.findByEmail(identity.email())))
                .doOnNext(user -> {
                    checkStatus(user);
                    if (!signupPolicy && requiresAdminMfa(user)) throw OAuthErrors.failure("MFA_REQUIRED");
                }).map(ignored -> true)
                .switchIfEmpty(Mono.defer(() -> !signupPolicy || signup.isEnabled() ? Mono.just(true) : Mono.error(OAuthErrors.failure("SIGNUP_DISABLED")))).then();
    }
    @Transactional
    public Mono<Optional<AuthResponseDto>> signIn(OAuthIdentity identity, String displayName, String requestId) {
        return resolve(identity, displayName, requestId, true, false).flatMap(user -> user.isPresent()
                ? session(user.get()).map(Optional::of) : Mono.just(Optional.empty()));
    }
    /** Продолжает вход в UI после проверки одноразового OAuth-кода. */
    @Transactional
    public Mono<Optional<WebSignIn>> signInWeb(OAuthIdentity identity, String requestId) {
        return resolve(identity, null, requestId, true, true).flatMap(found -> {
            if (found.isEmpty()) return Mono.just(Optional.empty());
            User user = found.get();
            if (!requiresAdminMfa(user)) return session(user)
                    .map(value -> Optional.of(new WebSignIn(value, null)));
            AdminMfaStore store = adminMfa.getIfAvailable();
            if (store == null) return Mono.error(OAuthErrors.failure("PROVIDER_UNAVAILABLE"));
            return store.start(user.getId(), user.getAuthVersion(), UUID.randomUUID())
                    .map(challenge -> Optional.of(new WebSignIn(null, challenge)));
        });
    }

    /** Вход браузера OAuth Server разрешает существующий аккаунт без выдачи JWT или refresh. */
    @Transactional
    public Mono<User> signInSubject(OAuthIdentity identity, String requestId) {
        return resolve(identity, null, requestId, false, false).flatMap(user -> user.map(Mono::just)
                .orElseGet(() -> Mono.error(OAuthErrors.failure("SIGNUP_REQUIRED", brand))));
    }
    private Mono<Optional<User>> resolve(OAuthIdentity identity, String displayName, String requestId, boolean allowCreate, boolean allowAdminChallenge) {
        return resolveSubject(identity, displayName, requestId, allowCreate, allowAdminChallenge)
                .flatMap(subject -> {
                    if (subject.isEmpty() || subject.get().getGlobalRole() != GlobalRole.USER)
                        return Mono.just(subject);
                    // The provider confirms its current email. A stable subject may still be bound
                    // to a different local address, which this login cannot verify.
                    return database.sql("""
                            UPDATE taska.users SET free_verified_contact_version=contact_version
                            WHERE id=:u AND global_role='USER' AND status='ACTIVE' AND account_deleted_at IS NULL
                              AND lower(btrim(email))=lower(btrim(:email))
                              AND free_verified_contact_version IS DISTINCT FROM contact_version
                            """).bind("u", subject.get().getId()).bind("email", identity.email())
                            .then().thenReturn(subject);
                });
    }

    private Mono<Optional<User>> resolveSubject(OAuthIdentity identity, String displayName, String requestId, boolean allowCreate, boolean allowAdminChallenge) {
        return Mono.defer(() -> {
            String name = displayName == null ? null : DisplayNames.normalize(displayName);
            return mutex("oauth:" + identity.provider() + ":" + identity.subject()).then(mutex(identity.email()))
                    .then(Mono.defer(() -> binding(identity).flatMap(credential -> users.findByIdForUpdate(credential.getUserId())
                                    .switchIfEmpty(Mono.error(OAuthErrors.failure("PROVIDER_UNAVAILABLE"))))
                            .flatMap(user -> existing(user, identity, false, requestId, allowAdminChallenge))
                            .switchIfEmpty(Mono.defer(() -> users.findByCanonicalEmailForUpdate(identity.email())
                                    .flatMap(user -> existing(user, identity, true, requestId, allowAdminChallenge))
                                    .switchIfEmpty(Mono.defer(() -> {
                                        if (!allowCreate) return Mono.just(Optional.empty());
                                        if (!signup.isEnabled()) return Mono.error(OAuthErrors.failure("SIGNUP_DISABLED"));
                                        if (name == null) return Mono.just(Optional.empty());
                                        return users.save(User.builder().email(identity.email()).displayName(name).createdVia(UserCreatedVia.OAUTH)
                                                        .status(UserStatus.ACTIVE).globalRole(ru.taska.domain.GlobalRole.USER).build())
                                                .flatMap(user -> link(user, identity).then(activated(user, requestId)).thenReturn(user)).map(Optional::of);
                                    }))))));
        });
    }
    private Mono<Optional<User>> existing(User user, OAuthIdentity identity, boolean link, String requestId, boolean allowAdminChallenge) {
        return locks.resolveLockState(user).flatMap(current -> {
            checkStatus(current);
            if (requiresAdminMfa(current)) {
                if (!allowAdminChallenge || current.getStatus() != UserStatus.ACTIVE)
                    return Mono.error(OAuthErrors.failure("MFA_REQUIRED"));
                // Проверка второго фактора не должна создавать новую привязку провайдера.
                return Mono.just(Optional.of(current));
            }
            Mono<User> active = current.getStatus() == UserStatus.INVITED
                    ? activateInvited(current, requestId) : Mono.just(current);
            return active.flatMap(saved -> (link ? link(saved, identity) : Mono.<Void>empty()).thenReturn(saved)).map(Optional::of);
        });
    }
    private Mono<User> activateInvited(User user, String requestId) {
        // Вызывается под блокировкой пользователя, общей с завершением регистрации по приглашению.
        return database.sql("""
                SELECT EXISTS (SELECT 1 FROM taska.tenant_invitation_registration_grants
                               WHERE used_user_id=:user AND activated_at IS NULL)
                """).bind("user", user.getId()).mapValue(Boolean.class).one()
                .flatMap(pending -> {
                    if (pending) return Mono.error(OAuthErrors.failure("INVITATION_REGISTRATION_PENDING"));
                    user.setStatus(UserStatus.ACTIVE);
                    return users.save(user).flatMap(saved -> invitations.revokeUnusedForUser(saved.getId())
                            .then(activated(saved, requestId)).thenReturn(saved));
                });
    }

    private boolean requiresAdminMfa(User user) {
        return nativeWebSessions && user.getGlobalRole() == GlobalRole.GLOBAL_ADMIN;
    }
    private void checkStatus(User user) {
        if (user.getStatus() == UserStatus.BLOCKED) throw OAuthErrors.failure("ACCOUNT_BLOCKED");
        if (user.getStatus() == UserStatus.LOCKED && user.getLockedUntil() != null && user.getLockedUntil().isAfter(clock.instant()))
            throw OAuthErrors.locked(user.getLockedUntil());
    }
    private Mono<Void> activated(User user, String requestId) { return outbox.save(mapper.buildUserActivatedOutboxEvent(user, requestId)).then(); }
    private Mono<Void> link(User user, OAuthIdentity identity) {
        return credentials.save(Credential.builder().userId(user.getId()).credentialType(type(identity.provider()))
                .provider(identity.provider()).subject(identity.subject()).failedAttempts(0).build()).then();
    }
    private Mono<Credential> binding(OAuthIdentity identity) {
        return credentials.findExternal(type(identity.provider()), identity.provider(), identity.subject());
    }
    private CredentialType type(String provider) { return provider.equals("github") ? CredentialType.OAUTH : CredentialType.OIDC; }
    private Mono<Void> mutex(String value) {
        return database.sql("SELECT pg_advisory_xact_lock(hashtextextended(:email, 0))").bind("email", value).map((row, metadata) -> true).one().then();
    }
    private Mono<AuthResponseDto> session(User user) {
        if (nativeWebSessions) {
            WebSessionStore sessions = webSessions.getIfAvailable();
            TenantAccessIssuer issuer = accessIssuer.getIfAvailable();
            if (sessions == null || issuer == null) {
                return Mono.error(OAuthErrors.failure("PROVIDER_UNAVAILABLE"));
            }
            return sessions.openGlobal(user.getId(), "SOCIAL", UUID.randomUUID(), user.getAuthVersion())
                    .map(issued -> AuthResponseDto.builder()
                            .accessToken(issuer.issue(issued))
                            .refreshToken(issued.refreshToken())
                            .expiresIn(issuer.expiresIn(issued))
                            .sessionId(issued.sessionId())
                            .userId(issued.userId())
                            .mfaVerified(issued.mfaVerified())
                            .administrative(issued.administrative())
                            .build());
        }
        return jwt.generateAccessToken(user).zipWith(refresh.createRefreshToken(user)).zipWith(jwt.getExpiresIn())
                .map(value -> AuthResponseDto.builder().accessToken(value.getT1().getT1()).refreshToken(value.getT1().getT2()).expiresIn(value.getT2()).build());
    }
}
