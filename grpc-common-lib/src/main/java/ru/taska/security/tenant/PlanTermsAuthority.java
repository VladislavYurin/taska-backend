package ru.taska.security.tenant;

import java.time.Instant;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.CredentialKind;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;

/** Additional exact purpose/identity checks after signature, replay and online authority. */
public final class PlanTermsAuthority {
  private PlanTermsAuthority() {}

  public static Mono<VerifiedTenantContext> require(
      String issuer, String action, String scope, UUID tenant) {
    return VerifiedTenantContext.current()
        .flatMap(
            v -> {
              var c = RpcContextBridge.details(v).getContext();
              if (c.getCredentialKind() != CredentialKind.CREDENTIAL_KIND_SERVICE
                  || v.actorId() != null
                  || !Objects.equals(v.tenantId(), tenant == null ? null : tenant.toString())
                  || !issuer.equals(c.getIssuerService())
                  || !issuer.equals(c.getServiceIdentity())
                  || !"BILLING_PLAN_TERMS".equals(c.getServicePurpose())
                  || !action.equals(v.action())
                  || !v.scopes().equals(Set.of(scope))) return Mono.error(denied());
              if (!Instant.now().isBefore(Instant.parse(c.getExpiresAt())))
                return Mono.error(denied());
              return Mono.just(v);
            });
  }

  public static UUID uuid(String text) {
    try {
      UUID id = UUID.fromString(text);
      if (id.toString().equals(text)) return id;
    } catch (IllegalArgumentException ignored) {
    }
    throw new DomainException(DomainStatus.INVALID_ARGUMENT, "VALIDATION_FAILED");
  }

  public static DomainException denied() {
    return new DomainException(DomainStatus.PERMISSION_DENIED, "PLAN_TERMS_AUTHORITY_REQUIRED");
  }
}
