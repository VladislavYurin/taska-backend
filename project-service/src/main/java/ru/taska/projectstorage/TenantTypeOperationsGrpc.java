package ru.taska.projectstorage;

import com.google.protobuf.Empty;
import mapper.GrpcExceptionMapper;
import org.springframework.grpc.server.service.GrpcService;
import reactor.core.publisher.Mono;
import ru.taska.api.registry.v1.ProjectTypeOperationGate;
import ru.taska.api.registry.v1.ReactorProjectTypeOperationsGrpc;
import ru.taska.api.registry.v1.TypeOperationKey;
import ru.taska.api.registry.v1.TypeOperationProjectRequest;
import ru.taska.exception.DomainException;
import ru.taska.security.tenant.RpcContextBridge;

/** Чтение tenant-scoped блокировки типов без допуска новых операций. */
@GrpcService
public final class TenantTypeOperationsGrpc
    extends ReactorProjectTypeOperationsGrpc.ProjectTypeOperationsImplBase {
  private final TenantProjectTypeLifecycle lifecycle;
  private final ProjectTypeRecoveryService recovery;

  public TenantTypeOperationsGrpc(
      TenantProjectTypeLifecycle lifecycle, ProjectTypeRecoveryService recovery) {
    this.lifecycle = lifecycle;
    this.recovery = recovery;
  }

  @Override
  public Mono<ProjectTypeOperationGate> getGate(Mono<TypeOperationProjectRequest> request) {
    return RpcContextBridge.inbound(request.flatMap(q -> lifecycle.gate(q.getProjectId())))
        .onErrorMap(DomainException.class, GrpcExceptionMapper::toStatusRuntimeException)
        .onErrorMap(GrpcExceptionMapper::toGrpcStatus);
  }

  @Override
  public Mono<Empty> recover(Mono<TypeOperationKey> request) {
    return RpcContextBridge.inbound(
            request
                .flatMap(
                    q ->
                        recovery.recover(
                            TenantProjectApi.uuid(q.getProjectId()),
                            TenantProjectApi.uuid(q.getOperationId())))
                .thenReturn(Empty.getDefaultInstance()))
        .onErrorMap(DomainException.class, GrpcExceptionMapper::toStatusRuntimeException)
        .onErrorMap(GrpcExceptionMapper::toGrpcStatus);
  }
}
