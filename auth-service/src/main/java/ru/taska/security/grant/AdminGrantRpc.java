package ru.taska.security.grant;

import static ru.taska.security.grant.AdminGrantCommands.*;

import com.google.protobuf.Empty;
import java.util.function.Function;
import mapper.GrpcExceptionMapper;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.grpc.server.service.GrpcService;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.security.tenant.*;

@GrpcService
@ConditionalOnProperty(name = "taska.rpc.context.enabled", havingValue = "true")
public final class AdminGrantRpc
    extends ReactorAdminIntegrationGrantServiceGrpc.AdminIntegrationGrantServiceImplBase {
  private final AdminGrantStore grants;

  public AdminGrantRpc(AdminGrantStore grants) {
    this.grants = grants;
  }

  private <T> Mono<T> run(String action, Function<Actor, Mono<T>> work) {
    return RpcContextBridge.inbound(
            VerifiedTenantContext.current()
                .flatMap(v -> work.apply(actor(RpcContextBridge.details(v).getContext(), action))))
        .onErrorMap(
            ru.taska.exception.DomainException.class, GrpcExceptionMapper::toStatusRuntimeException)
        .onErrorMap(GrpcExceptionMapper::toGrpcStatus);
  }

  @Override
  public Mono<AdminGrantPage> listAdminIntegrationGrants(
      Mono<ListAdminIntegrationGrantsRpcRequest> request) {
    return run(
        "listAdminIntegrationGrants", a -> request.flatMap(q -> grants.list(a, q.getPage())));
  }

  @Override
  public Mono<AdminGrantCreated> createAdminIntegrationGrant(
      Mono<CreateAdminIntegrationGrantRpcRequest> request) {
    return run(
        "createAdminIntegrationGrant",
        a ->
            request.flatMap(
                q -> grants.mutate(a, "CREATE", null, q.getPayload(), q.getMutation())));
  }

  @Override
  public Mono<AdminGrant> replaceAdminIntegrationGrant(
      Mono<ReplaceAdminIntegrationGrantRpcRequest> request) {
    return run(
        "replaceAdminIntegrationGrant",
        a ->
            request
                .flatMap(
                    q ->
                        grants.mutate(
                            a, "REPLACE", q.getGrantId(), q.getPayload(), q.getMutation()))
                .map(AdminGrantCreated::getGrant));
  }

  @Override
  public Mono<Empty> revokeAdminIntegrationGrant(
      Mono<RevokeAdminIntegrationGrantRpcRequest> request) {
    return run(
        "revokeAdminIntegrationGrant",
        a ->
            request
                .flatMap(q -> grants.mutate(a, "REVOKE", q.getGrantId(), null, q.getMutation()))
                .map(result -> Empty.getDefaultInstance()));
  }
}
