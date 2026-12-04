package ru.taska.issuestorage;

import mapper.GrpcExceptionMapper;
import org.springframework.grpc.server.service.GrpcService;
import reactor.core.publisher.Mono;
import ru.taska.api.registry.v1.IssueTypeDeletionKey;
import ru.taska.api.registry.v1.IssueTypeMoveOutcome;
import ru.taska.api.registry.v1.IssueTypeMoveState;
import ru.taska.api.registry.v1.ReactorIssueTypeIssueMigrationGrpc;
import ru.taska.exception.DomainException;
import ru.taska.security.tenant.RpcContextBridge;

/** Большие бизнес-отказы передаются в теле typed RPC, не в ограниченных trailers. */
@GrpcService
public final class TenantTypeMigrationGrpc
    extends ReactorIssueTypeIssueMigrationGrpc.IssueTypeIssueMigrationImplBase {
  private final TenantTypeMigrationApi api;

  public TenantTypeMigrationGrpc(TenantTypeMigrationApi api) {
    this.api = api;
  }

  @Override
  public Mono<IssueTypeMoveOutcome> apply(Mono<IssueTypeDeletionKey> q) {
    return errors(
        q.flatMap(key -> api.execute(key, false))
            .onErrorResume(
                DomainException.class,
                e ->
                    Mono.just(
                        IssueTypeMoveOutcome.newBuilder()
                            .setState(IssueTypeMoveState.ISSUE_TYPE_MOVE_STATE_REJECTED)
                            .setRejectionStatus(e.getStatus().name())
                            .setRejectionMessage(e.getMessage())
                            .putAllRejectionDetails(e.getDetails())
                            .build())));
  }

  @Override
  public Mono<IssueTypeMoveOutcome> cancel(Mono<IssueTypeDeletionKey> q) {
    return errors(q.flatMap(key -> api.execute(key, true)));
  }

  private static <T> Mono<T> errors(Mono<T> work) {
    return RpcContextBridge.inbound(work)
        .onErrorMap(DomainException.class, GrpcExceptionMapper::toStatusRuntimeException)
        .onErrorMap(GrpcExceptionMapper::toGrpcStatus);
  }
}
