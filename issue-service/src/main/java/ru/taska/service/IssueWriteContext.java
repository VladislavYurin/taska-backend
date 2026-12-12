package ru.taska.service;

import java.util.Map;
import java.util.UUID;
import java.util.function.Supplier;
import reactor.core.publisher.Mono;
import reactor.util.context.ContextView;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.security.tenant.VerifiedTenantContext;

/** Classic commands that publish issue events need a verified company before any effects. */
public final class IssueWriteContext {
    private IssueWriteContext() {}

    public static <T> Mono<T> writeWithTenant(Supplier<Mono<T>> mutation) {
        return Mono.deferContextual(context -> {
            requireTenant(context);
            return mutation.get();
        });
    }

    public static UUID requireTenant(ContextView context) {
        VerifiedTenantContext verified = context.getOrDefault(VerifiedTenantContext.class, null);
        var tenantId = verified == null ? null : verified.tenantId();
        if (tenantId != null && tenantId.length() == 36) {
            try {
                UUID id = UUID.fromString(tenantId);
                if (id.toString().equalsIgnoreCase(tenantId)) return id;
            } catch (IllegalArgumentException ignored) {
                // A malformed tenant identifier cannot be used as the outbox scope.
            }
        }
        throw new DomainException(DomainStatus.FAILED_PRECONDITION,
                "Issue writes require verified tenant context", Map.of("code", "TENANT_REQUIRED"));
    }
}
