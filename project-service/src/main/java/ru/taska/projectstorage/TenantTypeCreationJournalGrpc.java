package ru.taska.projectstorage;

import mapper.GrpcExceptionMapper;
import org.springframework.grpc.server.service.GrpcService;
import reactor.core.publisher.Mono;
import ru.taska.api.registry.v1.IssueTypeCreationIntent;
import ru.taska.api.registry.v1.ReactorProjectIssueTypeCreationJournalGrpc;
import ru.taska.api.registry.v1.TypeOperationKey;
import ru.taska.exception.DomainException;
import ru.taska.security.tenant.RpcContextBridge;

/** Журнал читает только проверенный контекст и доказательство из БД владельца. */
@GrpcService
public final class TenantTypeCreationJournalGrpc
    extends ReactorProjectIssueTypeCreationJournalGrpc.ProjectIssueTypeCreationJournalImplBase {
  private final TenantProjectTypeLifecycle lifecycle;

  public TenantTypeCreationJournalGrpc(TenantProjectTypeLifecycle lifecycle) {
    this.lifecycle = lifecycle;
  }

  @Override
  public Mono<IssueTypeCreationIntent> get(Mono<TypeOperationKey> request) {
    return RpcContextBridge.inbound(request.flatMap(lifecycle::creationIntent))
        .onErrorMap(DomainException.class, GrpcExceptionMapper::toStatusRuntimeException)
        .onErrorMap(GrpcExceptionMapper::toGrpcStatus);
  }
}
