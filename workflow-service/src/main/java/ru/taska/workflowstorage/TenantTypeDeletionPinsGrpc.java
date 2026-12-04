package ru.taska.workflowstorage;

import com.google.protobuf.Empty;
import mapper.GrpcExceptionMapper;
import org.springframework.grpc.server.service.GrpcService;
import reactor.core.publisher.Mono;
import ru.taska.api.registry.v1.IssueTypeDeletionKey;
import ru.taska.api.registry.v1.IssueTypeMoveWorkflowSnapshot;
import ru.taska.api.registry.v1.ReactorIssueTypeWorkflowReservationGrpc;
import ru.taska.exception.DomainException;
import ru.taska.security.tenant.RpcContextBridge;

/** Tenant-scoped транспорт резервирования и закрытия графа удаления типа. */
@GrpcService
public final class TenantTypeDeletionPinsGrpc
    extends ReactorIssueTypeWorkflowReservationGrpc.IssueTypeWorkflowReservationImplBase {
  private final TenantTypeDeletionPins pins;

  public TenantTypeDeletionPinsGrpc(TenantTypeDeletionPins pins) {
    this.pins = pins;
  }

  @Override
  public Mono<IssueTypeMoveWorkflowSnapshot> reserve(Mono<IssueTypeDeletionKey> q) {
    return errors(q.flatMap(k -> pins.execute(k, TenantTypeDeletionPins.Mode.RESERVE)));
  }

  @Override
  public Mono<IssueTypeMoveWorkflowSnapshot> get(Mono<IssueTypeDeletionKey> q) {
    return errors(q.flatMap(k -> pins.execute(k, TenantTypeDeletionPins.Mode.GET)));
  }

  @Override
  public Mono<Empty> release(Mono<IssueTypeDeletionKey> q) {
    return errors(
        q.flatMap(k -> pins.execute(k, TenantTypeDeletionPins.Mode.RELEASE))
            .thenReturn(Empty.getDefaultInstance()));
  }

  private static <T> Mono<T> errors(Mono<T> work) {
    return RpcContextBridge.inbound(work)
        .onErrorMap(DomainException.class, GrpcExceptionMapper::toStatusRuntimeException)
        .onErrorMap(GrpcExceptionMapper::toGrpcStatus);
  }
}
