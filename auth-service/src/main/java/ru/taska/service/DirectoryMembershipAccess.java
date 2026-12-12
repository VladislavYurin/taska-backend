package ru.taska.service;

import lombok.AllArgsConstructor;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.MembershipValidationBatch;
import ru.taska.entity.User;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.security.trust.GrpcMembershipAuthority;

import java.util.List;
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

    /** BatchValidateMemberships возвращает по одной записи в порядке запроса. */
    public static MembershipValidationBatch checkedBatch(
            String tenantId, List<UUID> requested, MembershipValidationBatch batch) {
        if (!batch.getTenantId().equals(tenantId) || batch.getItemsCount() != requested.size()
                || batch.getTenantMembershipVersion().isBlank()) {
            throw invalidDirectoryResponse();
        }
        for (int i = 0; i < requested.size(); i++) {
            var item = batch.getItems(i);
            String expected = requested.get(i).toString();
            if (!expected.equals(item.getUserId())) {
                throw invalidDirectoryResponse();
            }
            // TenantMembershipService.read выставляет membership только для найденной строки.
            // Даже явно переданное пустое message нарушает контракт отрицательного ответа.
            if (!item.getFound()) {
                if (item.hasMembership()) {
                    throw invalidDirectoryResponse();
                }
                continue;
            }
            if (!item.hasMembership()) {
                throw invalidDirectoryResponse();
            }
            var member = item.getMembership();
            if (!member.getTenantId().equals(tenantId) || !expected.equals(member.getUserId())
                    || !batch.getTenantMembershipVersion().equals(member.getTenantMembershipVersion())) {
                throw invalidDirectoryResponse();
            }
        }
        return batch;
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
