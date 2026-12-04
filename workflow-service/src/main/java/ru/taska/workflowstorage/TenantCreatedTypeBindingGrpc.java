package ru.taska.workflowstorage;

import mapper.GrpcExceptionMapper;
import org.springframework.grpc.server.service.GrpcService;
import reactor.core.publisher.Mono;
import ru.taska.api.registry.v1.CreatedTypeBindingOutcome;
import ru.taska.api.registry.v1.ReactorWorkflowCreatedTypeBindingGrpc;
import ru.taska.api.registry.v1.TypeOperationKey;
import ru.taska.exception.DomainException;
import ru.taska.security.tenant.RpcContextBridge;

/** Верифицированный транспорт привязки нового поколения типа. */
@GrpcService
public final class TenantCreatedTypeBindingGrpc
    extends ReactorWorkflowCreatedTypeBindingGrpc.WorkflowCreatedTypeBindingImplBase {
  private final TenantCreatedTypeBinding binding;

  public TenantCreatedTypeBindingGrpc(TenantCreatedTypeBinding binding) {
    this.binding = binding;
  }

  @Override
  public Mono<CreatedTypeBindingOutcome> apply(Mono<TypeOperationKey> request) {
    return execute(request, false);
  }

  @Override
  public Mono<CreatedTypeBindingOutcome> cancel(Mono<TypeOperationKey> request) {
    return execute(request, true);
  }

  private Mono<CreatedTypeBindingOutcome> execute(Mono<TypeOperationKey> request, boolean cancel) {
    return RpcContextBridge.inbound(request.flatMap(key -> binding.execute(key, cancel)))
        .onErrorMap(DomainException.class, GrpcExceptionMapper::toStatusRuntimeException)
        .onErrorMap(GrpcExceptionMapper::toGrpcStatus);
  }
}
