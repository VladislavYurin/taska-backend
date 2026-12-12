package ru.taska.billing;

import static ru.taska.billing.CatalogErrors.*;

import java.util.UUID;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.exception.DomainStatus;
import ru.taska.security.tenant.*;

/**
 * Platform reads require a fresh actor lookup. A route is never itself authority to read a tenant.
 */
final class WireAccess {
  private final RpcTrustBackend authority;
  private final RpcContextSecurity guard;

  WireAccess(RpcTrustBackend authority, RpcContextSecurity guard) {
    this.authority = authority;
    this.guard = guard;
  }

  record Actor(VerifiedTenantContext context, String rpc, boolean write) {
    UUID id() {
      return UUID.fromString(context.actorId());
    }
  }

  Mono<Actor> current(String action, boolean write) {
    String rpc =
        WireReceiptServiceGrpc.SERVICE_NAME
            + "/"
            + Character.toUpperCase(action.charAt(0))
            + action.substring(1);
    return VerifiedTenantContext.current()
        .onErrorMap(
            IllegalStateException.class,
            e -> fail(DomainStatus.UNAUTHENTICATED, "AUTHENTICATION_REQUIRED"))
        .flatMap(
            v -> {
              var request = RpcContextBridge.details(v);
              var c = request.getContext();
              if (c.getCredentialKind() != CredentialKind.CREDENTIAL_KIND_WEB_GLOBAL
                  || c.hasTenantId()
                  || !c.hasSessionId()
                  || !c.getSessionId().equals(c.getCredentialId())
                  || v.actorId() == null
                  || !action.equals(v.action())
                  || !v.scopes().contains("tenants:select")
                  || !"api-gateway".equals(c.getIssuerService())
                  || !"billing-service".equals(c.getAudienceService()))
                throw fail(DomainStatus.PERMISSION_DENIED, "SCOPE_DENIED");
              if (authority == null || guard == null)
                throw fail(DomainStatus.UNAVAILABLE, "DEPENDENCY_UNAVAILABLE");
              return authority
                  .actorFacts(request, rpc, new RpcContextSecurity.Policy(false, write))
                  .switchIfEmpty(
                      Mono.error(fail(DomainStatus.UNAVAILABLE, "DEPENDENCY_UNAVAILABLE")))
                  .map(
                      f -> {
                        if (!f.getGlobalAdmin()
                            || !f.getWebMfa()
                            || !f.getActorUserId().equals(v.actorId())
                            || !f.getCredentialId().equals(c.getCredentialId())
                            || !f.getSessionId().equals(c.getSessionId())
                            || !f.getScopesList().contains("tenants:select")
                            || !java.time.Instant.now()
                                .isBefore(java.time.Instant.parse(f.getExpiresAt()))
                            || !f.getActorGeneration().equals(c.getActorGeneration()))
                          throw fail(DomainStatus.PERMISSION_DENIED, "SCOPE_DENIED");
                        return new Actor(v, rpc, write);
                      });
            });
  }

  Mono<VerifiedTenantContext> selected(Actor actor, UUID tenant) {
    var request = RpcContextBridge.details(actor.context());
    var claims =
        request.getContext().toBuilder()
            .setTenantId(tenant.toString())
            .setAdministrativeScope(
                AdminScope.newBuilder()
                    .setKind(AdminScope.KindValue.KIND_TENANT_SET)
                    .addTenantIds(tenant.toString()))
            .setAdministrativeLevel(AdminGrant.LevelValue.LEVEL_MODIFY)
            .clearScopes()
            .addScopes("read")
            .addScopes("write");
    return guard
        .authorize(
            request.toBuilder().setContext(claims).build(),
            actor.rpc(),
            new RpcContextSecurity.Policy(true, true))
        .filter(
            v ->
                tenant.toString().equals(v.tenantId())
                    && actor.context().actorId().equals(v.actorId()))
        .switchIfEmpty(Mono.error(fail(DomainStatus.PERMISSION_DENIED, "SCOPE_DENIED")));
  }
}
