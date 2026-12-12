package ru.taska.service.impl;

import java.util.Map;
import java.util.UUID;
import java.util.function.Supplier;
import reactor.core.publisher.Mono;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.security.tenant.VerifiedTenantContext;

/** The project outbox needs a verified company UUID before any effect is attempted. */
public final class ProjectOutboxScope {
    private ProjectOutboxScope() {}

    public static <T> Mono<T> withTenant(Supplier<Mono<T>> command) {
        return Mono.deferContextual(context -> {
            VerifiedTenantContext verified = context.getOrDefault(VerifiedTenantContext.class, null);
            if (verified == null || !companyId(verified.tenantId())) {
                return Mono.error(new DomainException(DomainStatus.FAILED_PRECONDITION,
                        "Project writes require verified tenant context", Map.of("code", "TENANT_REQUIRED")));
            }
            return command.get();
        });
    }

    private static boolean companyId(String value) {
        if (value == null) return false;
        try {
            return UUID.fromString(value).toString().equalsIgnoreCase(value);
        } catch (IllegalArgumentException invalid) {
            return false;
        }
    }
}
