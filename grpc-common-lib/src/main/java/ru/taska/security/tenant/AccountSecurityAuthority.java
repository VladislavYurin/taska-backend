package ru.taska.security.tenant;

import java.util.Set;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.CredentialKind;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;

/** Exact private service command; user authority is verified separately at the data owner. */
public final class AccountSecurityAuthority {
  private AccountSecurityAuthority() {}

  public static Mono<Void> require(String issuer, String action, String scope) {
    return VerifiedTenantContext.current()
        .flatMap(
            c -> {
              var q = RpcContextBridge.details(c).getContext();
              if (c.actorId() != null
                  || c.tenantId() != null
                  || !c.action().equals(action)
                  || !c.scopes().equals(Set.of(scope))
                  || q.getCredentialKind() != CredentialKind.CREDENTIAL_KIND_SERVICE
                  || !q.getIssuerService().equals(issuer)
                  || !q.getServiceIdentity().equals(issuer)
                  || !q.getServicePurpose().equals("ACCOUNT_SECURITY"))
                return Mono.error(
                    new DomainException(DomainStatus.PERMISSION_DENIED, "SCOPE_DENIED"));
              return Mono.empty();
            });
  }
}
