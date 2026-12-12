package ru.taska.tenant;

import java.util.UUID;
import mapper.GrpcExceptionMapper;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.grpc.server.service.GrpcService;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.exception.DomainException;
import ru.taska.security.tenant.*;

@GrpcService
@ConditionalOnExpression(
    "${taska.rpc.context.enabled:false} && '${taska.rpc.trust.snapshot:}' != ''")
final class TenantCleanupAuthorityRpc
    extends ReactorTenantCleanupAuthorityGrpc.TenantCleanupAuthorityImplBase {
  private final TenantCleanupCoordinator coordinator;

  TenantCleanupAuthorityRpc(TenantCleanupCoordinator coordinator) {
    this.coordinator = coordinator;
  }

  @Override
  public Mono<TenantCleanupProof> inspect(Mono<TenantCleanupRequest> request) {
    return RpcContextBridge.inbound(
            request.flatMap(
                q ->
                    TenantCleanupOwner.authority(q.getOwner(), "inspectTenantDeletion")
                        .flatMap(
                            t ->
                                coordinator
                                    .proof(t, UUID.fromString(q.getOperationId()), q.getOwner())
                                    .map(
                                        actor ->
                                            TenantCleanupProof.newBuilder()
                                                .setTenantId(t.toString())
                                                .setOperationId(q.getOperationId())
                                                .setInitiatorId(actor.toString())
                                                .setOwner(q.getOwner())
                                                .build()))))
        .onErrorMap(DomainException.class, GrpcExceptionMapper::toStatusRuntimeException)
        .onErrorMap(GrpcExceptionMapper::toGrpcStatus);
  }
}
