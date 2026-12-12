package ru.taska.security.tenant;

import java.util.Set;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.CredentialKind;

/** No human or integration scope can take the place of a resource owner. */
public final class RetentionAuthority {
  private RetentionAuthority() {}

  public static Mono<String> issuer(String action, String scope, Set<String> issuers) {
    return VerifiedTenantContext.current()
        .flatMap(
            c -> {
              var q = RpcContextBridge.details(c).getContext();
              if (c.actorId() != null
                  || c.tenantId() != null
                  || !action.equals(c.action())
                  || !c.scopes().equals(Set.of(scope))
                  || q.getCredentialKind() != CredentialKind.CREDENTIAL_KIND_SERVICE
                  || !issuers.contains(q.getIssuerService())
                  || !q.getIssuerService().equals(q.getServiceIdentity())
                  || !q.getServicePurpose().equals("RETENTION"))
                return Mono.error(io.grpc.Status.PERMISSION_DENIED.asRuntimeException());
              return Mono.just(q.getIssuerService());
            });
  }
}
