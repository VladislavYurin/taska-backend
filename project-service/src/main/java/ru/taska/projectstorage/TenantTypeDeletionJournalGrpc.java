package ru.taska.projectstorage;

import mapper.GrpcExceptionMapper;
import org.springframework.grpc.server.service.GrpcService;
import reactor.core.publisher.Mono;
import ru.taska.api.registry.v1.IssueTypeDeletionIntent;
import ru.taska.api.registry.v1.IssueTypeDeletionKey;
import ru.taska.api.registry.v1.ReactorIssueTypeDeletionJournalGrpc;
import ru.taska.exception.DomainException;
import ru.taska.security.tenant.RpcContextBridge;

/** Журнал владельца возвращает сохранённые поколения только авторизованному вызывающему. */
@GrpcService
public final class TenantTypeDeletionJournalGrpc
    extends ReactorIssueTypeDeletionJournalGrpc.IssueTypeDeletionJournalImplBase {
  private final TenantTypeDeletion deletion;

  public TenantTypeDeletionJournalGrpc(TenantTypeDeletion deletion) {
    this.deletion = deletion;
  }

  @Override
  public Mono<IssueTypeDeletionIntent> getIntent(Mono<IssueTypeDeletionKey> q) {
    return RpcContextBridge.inbound(q.flatMap(deletion::intent))
        .onErrorMap(DomainException.class, GrpcExceptionMapper::toStatusRuntimeException)
        .onErrorMap(GrpcExceptionMapper::toGrpcStatus);
  }
}
