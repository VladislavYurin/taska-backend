package ru.taska.security.tenant;

import java.util.*;
import mapper.GrpcExceptionMapper;
import org.springframework.beans.factory.ObjectProvider;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.capability.ManagedDomainReads;
import ru.taska.exception.*;

/**
 * A signed worker command is insufficient without current primary proof of the exact deletion step.
 */
public abstract class TenantCleanupOwner extends ReactorTenantCleanupGrpc.TenantCleanupImplBase {
  private final String owner;
  private final ObjectProvider<ManagedDomainReads> clients;

  protected TenantCleanupOwner(String owner, ObjectProvider<ManagedDomainReads> clients) {
    this.owner = owner;
    this.clients = clients;
  }

  public static Mono<UUID> authority(String issuer, String action) {
    return VerifiedTenantContext.current()
        .map(
            c -> {
              var x = RpcContextBridge.details(c).getContext();
              if (!action.equals(c.action())
                  || !c.scopes().equals(Set.of("tenant:close"))
                  || c.tenantId() == null
                  || c.actorId() != null
                  || x.getCredentialKind() != CredentialKind.CREDENTIAL_KIND_SERVICE
                  || !"TENANT_CLEANUP".equals(x.getServicePurpose())
                  || !issuer.equals(x.getServiceIdentity())
                  || !issuer.equals(x.getIssuerService())) throw denied();
              return UUID.fromString(c.tenantId());
            });
  }

  protected abstract Mono<Boolean> clean(UUID tenant, UUID operation, UUID actor);

  public static DomainException denied() {
    return new DomainException(DomainStatus.PERMISSION_DENIED, "TENANT_CLEANUP_PROOF_REQUIRED");
  }

  @Override
  public Mono<TenantCleanupReceipt> clean(Mono<TenantCleanupRequest> request) {
    return RpcContextBridge.inbound(
            request.flatMap(
                q ->
                    authority("tenant-service", "cleanTenantDomain")
                        .flatMap(
                            t -> {
                              var reads = clients.getObject();
                              if (!owner.equals(q.getOwner())) return Mono.error(denied());
                              return reads
                                  .service(
                                      "TENANT_CLEANUP",
                                      "tenant-service",
                                      TenantCleanupAuthorityGrpc.getInspectMethod()
                                          .getFullMethodName(),
                                      "inspectTenantDeletion",
                                      t,
                                      Set.of("tenant:close"),
                                      c ->
                                          TenantCleanupRequest.newBuilder()
                                              .setContext(c)
                                              .setOwner(owner)
                                              .setOperationId(q.getOperationId())
                                              .build(),
                                      (query, auth) ->
                                          ReactorTenantCleanupAuthorityGrpc.newReactorStub(
                                                  reads.channel("tenant-service"))
                                              .withInterceptors(auth)
                                              .inspect(query))
                                  .filter(
                                      p ->
                                          p.getTenantId().equals(t.toString())
                                              && p.getOwner().equals(owner)
                                              && p.getOperationId().equals(q.getOperationId()))
                                  .switchIfEmpty(Mono.error(denied()))
                                  .flatMap(
                                      p ->
                                          clean(
                                              t,
                                              UUID.fromString(p.getOperationId()),
                                              UUID.fromString(p.getInitiatorId())))
                                  .map(
                                      done ->
                                          TenantCleanupReceipt.newBuilder()
                                              .setTenantId(t.toString())
                                              .setOperationId(q.getOperationId())
                                              .setOwner(owner)
                                              .setComplete(done)
                                              .build());
                            })))
        .onErrorMap(DomainException.class, GrpcExceptionMapper::toStatusRuntimeException)
        .onErrorMap(GrpcExceptionMapper::toGrpcStatus);
  }
}
