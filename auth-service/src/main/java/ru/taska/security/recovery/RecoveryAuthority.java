package ru.taska.security.recovery;

import java.util.Set;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.CredentialKind;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.security.tenant.*;

final class RecoveryAuthority {
  static Mono<VerifiedTenantContext> service(
      String service, String purpose, String action, String scope) {
    return VerifiedTenantContext.current()
        .flatMap(
            c -> {
              var q = RpcContextBridge.details(c).getContext();
              return c.actorId() == null
                      && c.tenantId() == null
                      && c.action().equals(action)
                      && c.scopes().equals(Set.of(scope))
                      && q.getCredentialKind() == CredentialKind.CREDENTIAL_KIND_SERVICE
                      && q.getIssuerService().equals(service)
                      && q.getServiceIdentity().equals(service)
                      && q.getServicePurpose().equals(purpose)
                  ? Mono.just(c)
                  : Mono.error(denied());
            });
  }

  static Mono<VerifiedTenantContext> own() {
    return VerifiedTenantContext.current()
        .flatMap(
            c -> {
              var q = RpcContextBridge.details(c).getContext();
              boolean web =
                  q.getCredentialKind() == CredentialKind.CREDENTIAL_KIND_WEB_GLOBAL
                      || q.getCredentialKind() == CredentialKind.CREDENTIAL_KIND_WEB_TENANT;
              return web
                      && q.hasSessionId()
                      && c.actorId() != null
                      && c.action().equals("getMyPasswordState")
                      && c.scopes().contains(c.tenantId() == null ? "account:read" : "read")
                  ? Mono.just(c)
                  : Mono.error(denied());
            });
  }

  static DomainException denied() {
    return new DomainException(DomainStatus.PERMISSION_DENIED, "RECOVERY_AUTHORITY_REQUIRED");
  }

  static <T> Mono<T> errors(Mono<T> work) {
    return work.onErrorMap(
            DomainException.class, mapper.GrpcExceptionMapper::toStatusRuntimeException)
        .onErrorMap(mapper.GrpcExceptionMapper::toGrpcStatus);
  }

  static java.util.UUID key(String raw) {
    try {
      var id = java.util.UUID.fromString(raw);
      if (id.toString().equals(raw)) return id;
    } catch (IllegalArgumentException ignored) {
    }
    throw new DomainException(DomainStatus.INVALID_ARGUMENT, "Invalid idempotency key");
  }
}
