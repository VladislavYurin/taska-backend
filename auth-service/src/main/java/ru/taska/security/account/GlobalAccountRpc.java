package ru.taska.security.account;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.grpc.server.service.GrpcService;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.exception.*;
import ru.taska.security.tenant.*;

@GrpcService
@ConditionalOnProperty(name = "taska.b2b.sessions.enabled", havingValue = "true")
public class GlobalAccountRpc
    extends ReactorAdminUserManagementServiceGrpc.AdminUserManagementServiceImplBase {
  private final GlobalAccountStore store;

  GlobalAccountRpc(GlobalAccountStore store) {
    this.store = store;
  }

  private static Mono<TrustedTenantContext> authority() {
    return VerifiedTenantContext.current()
        .onErrorMap(
            IllegalStateException.class,
            e -> GlobalAccountStore.error(DomainStatus.UNAUTHENTICATED, "AUTHENTICATION_REQUIRED"))
        .map(c -> RpcContextBridge.details(c).getContext());
  }

  private static Mono<AdminAccount> safe(Mono<AdminAccount> work) {
    return RpcContextBridge.inbound(work)
        .onErrorMap(DomainException.class, mapper.GrpcExceptionMapper::toStatusRuntimeException)
        .onErrorMap(mapper.GrpcExceptionMapper::toGrpcStatus);
  }

  @Override
  public Mono<AdminAccount> getGlobalAccount(Mono<GetGlobalAccountRpcRequest> request) {
    return safe(
        request.flatMap(
            q -> authority().flatMap(c -> store.read(c, GlobalAccountStore.uuid(q.getUserId())))));
  }

  @Override
  public Mono<AdminAccount> changeGlobalAccount(Mono<ChangeGlobalAccountRpcRequest> request) {
    return safe(
        request.flatMap(
            q ->
                authority()
                    .flatMap(
                        c -> {
                          if (!q.getUnknownFields().asMap().isEmpty())
                            throw GlobalAccountStore.error(
                                DomainStatus.INVALID_ARGUMENT, "VALIDATION_FAILED");
                          return store.change(
                              c,
                              GlobalAccountStore.uuid(q.getUserId()),
                              q.getPayload(),
                              q.getMutation());
                        })));
  }
}
