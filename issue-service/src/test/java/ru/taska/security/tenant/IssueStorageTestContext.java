package ru.taska.security.tenant;

import java.util.Set;
import java.util.UUID;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.CredentialKind;
import ru.taska.api.b2b.v1.RequestContext;
import ru.taska.api.b2b.v1.TrustedTenantContext;
import ru.taska.capability.TypeOperationAuthority;

/** Only the test artifact can mint this authority; production must verify TAS-306 assertions. */
public final class IssueStorageTestContext {
  public static VerifiedTenantContext verified(TrustedTenantContext claims) {
    return verified(RequestContext.newBuilder().setContext(claims).build());
  }

  public static VerifiedTenantContext verified(RequestContext request) {
    var claims = request.getContext();
    return new VerifiedTenantContext(
        claims.hasActorUserId() ? claims.getActorUserId() : null,
        claims.hasTenantId() ? claims.getTenantId() : null,
        request.hasHeader() ? request.getHeader().getRequestId() : UUID.randomUUID().toString(),
        claims.getAction(),
        Set.copyOf(claims.getScopesList()),
        request.toByteArray());
  }

  public static RequestContext gateway(
      UUID tenant, UUID actor, String operation, String channel, UUID tokenId) {
    var header = ru.taska.api.common.v1.Header.newBuilder()
        .setRequestId(UUID.randomUUID().toString())
        .setNodeId("api-gateway")
        .setActionChannel(channel);
    if (tokenId != null) header.setTokenId(tokenId.toString());
    var claims = TrustedTenantContext.newBuilder()
        .setTenantId(tenant.toString())
        .setActorUserId(actor.toString())
        .setAction(operation)
        .setActorGeneration("3")
        .setMembershipGeneration("5")
        .addScopes("read")
        .addScopes("write")
        .setIssuerService("api-gateway")
        .setAudienceService("issue-service")
        .setCredentialKind(tokenId == null
            ? CredentialKind.CREDENTIAL_KIND_WEB_TENANT : CredentialKind.CREDENTIAL_KIND_USER_PAT)
        .setCredentialId((tokenId == null ? UUID.randomUUID() : tokenId).toString());
    return RequestContext.newBuilder().setContext(claims).setHeader(header).build();
  }

  public static <T> Mono<T> attributed(RequestContext request, Mono<T> work) {
    return work.contextWrite(verified(request)::install);
  }

  /** Только тестовая authority: рабочий transport обязан проверить managed mTLS/JWS. */
  public static <T> Mono<T> recovering(UUID tenant, Mono<T> work) {
    var claims = TrustedTenantContext.newBuilder()
        .setCredentialKind(CredentialKind.CREDENTIAL_KIND_SERVICE)
        .setServiceIdentity("project-service")
        .setServicePurpose(TypeOperationAuthority.PURPOSE)
        .setIssuerService("project-service")
        .addAllScopes(TypeOperationAuthority.SCOPES).build();
    var context = new VerifiedTenantContext(null, tenant.toString(), UUID.randomUUID().toString(),
        "cancel", TypeOperationAuthority.SCOPES,
        RequestContext.newBuilder().setContext(claims).build().toByteArray());
    return work.contextWrite(context::install);
  }

  public static <T> Mono<T> as(UUID tenant, UUID actor, Mono<T> work) {
    return as(tenant, actor, "createIssue", work);
  }

  public static <T> Mono<T> as(UUID tenant, UUID actor, String action, Mono<T> work) {
    var wire =
        RequestContext.newBuilder()
            .setContext(
                TrustedTenantContext.newBuilder()
                    .setActorGeneration("3")
                    .setMembershipGeneration("5"))
            .build()
            .toByteArray();
    var context =
        new VerifiedTenantContext(
            actor == null ? null : actor.toString(),
            tenant.toString(),
            UUID.randomUUID().toString(),
            action,
            Set.of("read", "write"),
            wire);
    return work.contextWrite(context::install);
  }
}
