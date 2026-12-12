package ru.taska.service;

import lombok.AllArgsConstructor;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;
import ru.taska.entity.User;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.security.trust.GrpcMembershipAuthority;

import java.util.Map;
import java.util.UUID;

/**
 * Класс для проверки пользователя в членстве компании
 */
@Component
@AllArgsConstructor
public class DirectoryMembershipAccess {

    private final ObjectProvider<GrpcMembershipAuthority> grpcMembershipAuthorityProvider;

    /**
     * Проверка, что переданный пользователь находится в компании tenantId.
     * @param user пользователь;
     * @param tenantId UUID компании;
     * @return успешное завершение, если пользователь член организации, иначе ошибка.
     */
    public Mono<Void> check(User user, String tenantId) {
        GrpcMembershipAuthority grpcMembershipAuthority = grpcMembershipAuthorityProvider.getIfAvailable();
        if (grpcMembershipAuthority == null) {
            return Mono.error(new DomainException(
                    DomainStatus.UNAVAILABLE,
                    "Tenant membership verification is unavailable"
            ));
        }
        return Mono.deferContextual(context -> {
            if (context.hasKey(ru.taska.security.tenant.VerifiedTenantContext.class)) {
                var verified = ru.taska.security.tenant.VerifiedTenantContext.require(context);
                if (user.getGlobalRole() == ru.taska.domain.GlobalRole.GLOBAL_ADMIN
                        && tenantId.equals(verified.tenantId()) && user.getId().toString().equals(verified.actorId())) {
                    var claims = ru.taska.security.tenant.RpcContextBridge.details(verified).getContext();
                    if (ru.taska.security.tenant.AdministrativeAccess.selectedTarget(claims))
                        return grpcMembershipAuthority.administrativeTarget(parseResponseUuid(tenantId), user.getId());
                }
            }
            return grpcMembershipAuthority.current(parseResponseUuid(tenantId), user.getId())
                .switchIfEmpty(Mono.error(new DomainException(
                        DomainStatus.PERMISSION_DENIED,
                        "Tenant membership is required",
                        Map.of("reason", "TENANT_MEMBERSHIP_REQUIRED")
                )))
                .then();
        });
    }

    private static UUID parseResponseUuid(String value) {
        if (value == null) {
            throw invalidDirectoryResponse();
        }

        final UUID parsed;
        try {
            parsed = UUID.fromString(value);
        } catch (IllegalArgumentException exception) {
            throw invalidDirectoryResponse();
        }

        if (!parsed.toString().equalsIgnoreCase(value)) {
            throw invalidDirectoryResponse();
        }

        return parsed;
    }

    private static DomainException invalidDirectoryResponse() {
        return new DomainException(
                DomainStatus.UNAVAILABLE,
                "Incomplete or invalid directory response"
        );
    }
}
