package ru.taska.tenant;

import mapper.GrpcExceptionMapper;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.ContentStorageQuota;
import ru.taska.api.b2b.v1.GetContentStorageQuotaRequest;
import ru.taska.api.b2b.v1.ReactorContentQuotaServiceGrpc;
import ru.taska.security.tenant.RpcContextBridge;

@Service
public final class ContentQuotaGrpcService
    extends ReactorContentQuotaServiceGrpc.ContentQuotaServiceImplBase {
  private final StorageQuotaStore storage;

  public ContentQuotaGrpcService(StorageQuotaStore storage) {
    this.storage = storage;
  }

  @Override
  public Mono<ContentStorageQuota> getContentStorageQuota(
      Mono<GetContentStorageQuotaRequest> request) {
    return RpcContextBridge.inbound(
            request.flatMap(
                q -> storage.contentSnapshot(TenantRegistryService.uuid(q.getTenantId()))))
        .onErrorMap(
            ru.taska.exception.DomainException.class, GrpcExceptionMapper::toStatusRuntimeException)
        .onErrorMap(GrpcExceptionMapper::toGrpcStatus);
  }
}
