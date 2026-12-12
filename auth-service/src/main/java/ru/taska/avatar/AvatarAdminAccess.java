package ru.taska.avatar;

import java.util.Map;
import java.util.UUID;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.CredentialKind;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.security.tenant.RpcContextBridge;
import ru.taska.security.tenant.VerifiedTenantContext;

/** Подтверждённая глобальная веб-сессия оператора для замены аватара. */
@Component
final class AvatarAdminAccess {
    record Operator(UUID actorId, UUID sessionId, long authVersion, UUID requestId) {}

    private final DatabaseClient db;

    AvatarAdminAccess(DatabaseClient db) {
        this.db = db;
    }

    Mono<Operator> current(String action) {
        return Mono.deferContextual(context -> {
            if (!context.hasKey(VerifiedTenantContext.class)) return Mono.error(denied());
            var verified = VerifiedTenantContext.require(context);
            var claims = RpcContextBridge.details(verified).getContext();
            if (!action.equals(verified.action())
                    || !"api-gateway".equals(claims.getIssuerService())
                    || !"auth-service".equals(claims.getAudienceService())
                    || claims.getCredentialKind() != CredentialKind.CREDENTIAL_KIND_WEB_GLOBAL
                    || verified.actorId() == null
                    || claims.hasTenantId() || claims.hasGrantId() || claims.hasGrantGeneration()
                    || claims.hasAdministrativeScope() || claims.hasAdministrativeLevel() || claims.getManageGlobalAccounts()
                    || claims.hasMembershipGeneration() || !claims.hasSessionId()
                    || !claims.getSessionId().equals(claims.getCredentialId())
                    || claims.getScopesCount() != 1
                    || !verified.scopes().contains("account:write")) return Mono.error(denied());
            try {
                var operator = new Operator(UUID.fromString(verified.actorId()), UUID.fromString(claims.getSessionId()),
                        Long.parseLong(claims.getActorGeneration()), UUID.fromString(verified.requestId()));
                return requireCurrent(operator).thenReturn(operator);
            } catch (IllegalArgumentException error) {
                return Mono.error(denied());
            }
        });
    }

    Mono<Void> requireCurrent(Operator operator) {
        return db.sql("""
                SELECT 1 FROM taska.web_sessions s JOIN taska.users u ON u.id=s.user_id
                WHERE s.id=:session AND s.user_id=:actor AND s.state='ACTIVE'
                  AND s.revoked_at IS NULL AND s.expires_at>clock_timestamp()
                  AND s.assurance='ADMIN_EMAIL_MFA' AND s.auth_version=:version
                  AND u.auth_version=:version AND u.status='ACTIVE' AND u.global_role='GLOBAL_ADMIN'
                """).bind("session", operator.sessionId()).bind("actor", operator.actorId())
                .bind("version", operator.authVersion()).map((row, metadata) -> true).one()
                .switchIfEmpty(Mono.error(denied())).then();
    }

    private static DomainException denied() {
        return new DomainException(DomainStatus.PERMISSION_DENIED, "Требуется активная сессия администратора с MFA",
                Map.of("reason", "ADMIN_AVATAR_ACCESS_REQUIRED"));
    }
}
