package ru.taska.controller;

import com.google.protobuf.Message;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.stub.MetadataUtils;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.BiFunction;
import java.util.function.Function;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;
import ru.taska.api.AdminIntegrationGrantsApi;
import ru.taska.api.b2b.v1.AdminGrant;
import ru.taska.api.b2b.v1.AdminGrantRequest;
import ru.taska.api.b2b.v1.AdminIntegrationGrantServiceGrpc;
import ru.taska.api.b2b.v1.AdminScope;
import ru.taska.api.b2b.v1.CreateAdminIntegrationGrantRpcRequest;
import ru.taska.api.b2b.v1.CredentialKind;
import ru.taska.api.b2b.v1.ListAdminIntegrationGrantsRpcRequest;
import ru.taska.api.b2b.v1.MutationOptions;
import ru.taska.api.b2b.v1.PageRequest;
import ru.taska.api.b2b.v1.ReactorAdminIntegrationGrantServiceGrpc;
import ru.taska.api.b2b.v1.ReplaceAdminIntegrationGrantRpcRequest;
import ru.taska.api.b2b.v1.RequestContext;
import ru.taska.api.b2b.v1.RevokeAdminIntegrationGrantRpcRequest;
import ru.taska.api.b2b.v1.ReactorAdminIntegrationGrantServiceGrpc.ReactorAdminIntegrationGrantServiceStub;
import ru.taska.config.GrpcClientConfig;
import ru.taska.domain.EndpointSecurity;
import ru.taska.domain.GatewayContext;
import ru.taska.domain.dto.AdminGrantCreatedDto;
import ru.taska.domain.dto.AdminGrantDto;
import ru.taska.domain.dto.AdminGrantPageDto;
import ru.taska.domain.dto.AdminGrantRequestDto;
import ru.taska.domain.dto.AdminScopeDto;
import ru.taska.filter.GatewayRequestExecutor;
import ru.taska.security.tenant.RpcContextBridge;
import ru.taska.security.tenant.RpcContextSecurity;

@RestController
public class AdminIntegrationGrantsController implements AdminIntegrationGrantsApi {
  private final GatewayRequestExecutor executor;
  private final ObjectProvider<RpcContextSecurity> security;
  private final ReactorAdminIntegrationGrantServiceStub stub;

  public AdminIntegrationGrantsController(
      GatewayRequestExecutor executor,
      ObjectProvider<RpcContextSecurity> security,
      GrpcClientConfig config) {
    this.executor = executor;
    this.security = security;
    stub = ReactorAdminIntegrationGrantServiceGrpc.newReactorStub(config.authManagedChannel());
  }

  private static io.grpc.StatusRuntimeException invalid() {
    return Status.INVALID_ARGUMENT.asRuntimeException(
        mapper.GrpcErrorDetails.encode(Map.of("code", "VALIDATION_FAILED")));
  }

  private static io.grpc.StatusRuntimeException invalid(String field) {
    return Status.INVALID_ARGUMENT.asRuntimeException(
        mapper.GrpcErrorDetails.encode(Map.of("code", "VALIDATION_FAILED", "field", field)));
  }

  private static io.grpc.StatusRuntimeException required(String field) {
    return Status.INVALID_ARGUMENT.asRuntimeException(mapper.GrpcErrorDetails.encode(
        Map.of("code", "VALIDATION_FAILED", "field", field, "violation", "REQUIRED")));
  }

  private <T> Mono<ResponseEntity<T>> web(
      ServerWebExchange exchange, Function<GatewayContext, Mono<ResponseEntity<T>>> work) {
    exchange.getResponse().getHeaders().setCacheControl("private, no-store");
    return executor.execute(
        exchange,
        EndpointSecurity.GLOBAL_ADMIN_REQUIRED,
        c -> {
          if (c.verified() == null
              || RpcContextBridge.details(c.verified()).getContext().getCredentialKind()
                  != CredentialKind.CREDENTIAL_KIND_WEB_GLOBAL)
            return Mono.error(Status.PERMISSION_DENIED.asRuntimeException());
          return work.apply(c);
        });
  }

  private <Q extends Message, R> Mono<R> call(
      GatewayContext c,
      String action,
      boolean write,
      Function<RequestContext, Q> make,
      BiFunction<ReactorAdminIntegrationGrantServiceStub, Q, Mono<R>> send) {
    var trust = security.getIfAvailable();
    if (trust == null) return Mono.error(Status.UNAVAILABLE.asRuntimeException());
    Q message =
        make.apply(
            trust.delegate(
                c.verified(),
                "auth-service",
                action,
                Set.of(write ? "account:write" : "account:read")));
    String method =
        AdminIntegrationGrantServiceGrpc.SERVICE_NAME
            + "/"
            + Character.toUpperCase(action.charAt(0))
            + action.substring(1);
    return trust
        .sign(c.verified(), message, method, new RpcContextSecurity.Policy(false, write))
        .flatMap(
            signature -> {
              var h = new Metadata();
              h.put(
                  Metadata.Key.of("x-taska-context", Metadata.ASCII_STRING_MARSHALLER), signature);
              return send.apply(
                  stub.withDeadlineAfter(5, java.util.concurrent.TimeUnit.SECONDS)
                      .withInterceptors(MetadataUtils.newAttachHeadersInterceptor(h)),
                  message);
            });
  }

  private static MutationOptions mutation(ServerWebExchange exchange, UUID key, boolean expected) {
    var headers = exchange.getRequest().getHeaders();
    if (key == null || !headers.getOrEmpty("Idempotency-Key").equals(List.of(key.toString())))
      throw invalid("Idempotency-Key");
    var out = MutationOptions.newBuilder().setIdempotencyKey(key.toString());
    if (expected) {
      var versions = headers.getOrEmpty("If-Match");
      if (versions.isEmpty())
        throw Status.FAILED_PRECONDITION.asRuntimeException(
            mapper.GrpcErrorDetails.encode(Map.of("code", "VERSION_CONFLICT")));
      if (versions.size() != 1 || !versions.getFirst().matches("\"[1-9][0-9]{0,18}\""))
        throw invalid("If-Match");
      try {
        Long.parseLong(versions.getFirst().substring(1, versions.getFirst().length() - 1));
      } catch (NumberFormatException overflow) {
        throw invalid("If-Match");
      }
      out.setExpectedVersion(versions.getFirst().substring(1, versions.getFirst().length() - 1));
    }
    return out.build();
  }

  private static AdminGrantRequest payload(AdminGrantRequestDto value) {
    if (value.getScope() == null) throw required("scope");
    if (value.getScope().getKind() == null) throw required("scope.kind");
    if (value.getKind() == null) throw required("kind");
    if (value.getLevel() == null) throw required("level");
    if (value.getName() == null) throw required("name");
    if (value.getManageGlobalAccounts() == null) throw required("manageGlobalAccounts");
    if (value.getExpiresInDays() == null) throw required("expiresInDays");
    var scope =
        AdminScope.newBuilder()
            .setKind(AdminScope.KindValue.valueOf("KIND_" + value.getScope().getKind().name()));
    var ids = value.getScope().getTenantIds();
    if (ids != null)
      for (var id : ids) {
        if (id == null) throw invalid("scope.tenantIds");
        scope.addTenantIds(id.toString());
      }
    var out =
        AdminGrantRequest.newBuilder()
            .setKind(AdminGrantRequest.KindValue.valueOf("KIND_" + value.getKind().name()))
            .setName(value.getName())
            .setLevel(AdminGrantRequest.LevelValue.valueOf("LEVEL_" + value.getLevel().name()))
            .setScope(scope)
            .setManageGlobalAccounts(value.getManageGlobalAccounts())
            .setExpiresInDays(value.getExpiresInDays());
    if (value.getOauthClientId() != null) out.setOauthClientId(value.getOauthClientId());
    return out.build();
  }

  static AdminGrantDto grant(AdminGrant g) {
    var scope =
        new AdminScopeDto()
            .kind(AdminScopeDto.KindEnum.valueOf(g.getScope().getKind().name().substring(5)));
    if (g.getScope().getTenantIdsCount() > 0)
      scope.tenantIds(g.getScope().getTenantIdsList().stream().map(UUID::fromString).toList());
    var result = new AdminGrantDto()
        .id(UUID.fromString(g.getId()))
        .actorUserId(UUID.fromString(g.getActorUserId()))
        .name(g.getName())
        .scope(scope)
        .kind(AdminGrantDto.KindEnum.valueOf(g.getKind().name().substring(5)))
        .level(AdminGrantDto.LevelEnum.valueOf(g.getLevel().name().substring(6)))
        .manageGlobalAccounts(g.getManageGlobalAccounts())
        .expiresAt(OffsetDateTime.parse(g.getExpiresAt()))
        .version(g.getVersion())
        .revoked(g.getRevoked());
    if (g.hasOauthClientId()) result.oauthClientId(g.getOauthClientId());
    if (g.hasActive()) result.active(g.getActive());
    return result;
  }

  @Override
  public Mono<ResponseEntity<AdminGrantPageDto>> listAdminIntegrationGrants(
      String cursor, Integer limit, ServerWebExchange exchange) {
    return web(
        exchange,
        c -> {
          var page = PageRequest.newBuilder().setLimit(limit == null ? 50 : limit);
          if (cursor != null) page.setCursor(cursor);
          return call(
                  c,
                  "listAdminIntegrationGrants",
                  false,
                  ctx ->
                      ListAdminIntegrationGrantsRpcRequest.newBuilder()
                          .setContext(ctx)
                          .setPage(page)
                          .build(),
                  (client, q) -> client.listAdminIntegrationGrants(q))
              .map(
                  r ->
                      ResponseEntity.ok(
                          new AdminGrantPageDto()
                              .items(
                                  r.getItemsList().stream()
                                      .map(AdminIntegrationGrantsController::grant)
                                      .toList())
                              .nextCursor(r.hasNextCursor() ? r.getNextCursor() : null)));
        });
  }

  @Override
  public Mono<ResponseEntity<AdminGrantCreatedDto>> createAdminIntegrationGrant(
      UUID key, Mono<AdminGrantRequestDto> body, ServerWebExchange exchange) {
    return web(
        exchange,
        c ->
            body.switchIfEmpty(Mono.error(invalid()))
                .flatMap(
                    p ->
                        call(
                            c,
                            "createAdminIntegrationGrant",
                            true,
                            ctx ->
                                CreateAdminIntegrationGrantRpcRequest.newBuilder()
                                    .setContext(ctx)
                                    .setMutation(mutation(exchange, key, false))
                                    .setPayload(payload(p))
                                    .build(),
                            (client, q) -> client.createAdminIntegrationGrant(q)))
                .map(
                    r ->
                        ResponseEntity.status(201)
                            .body(
                                new AdminGrantCreatedDto()
                                    .grant(grant(r.getGrant()))
                                    .secret(r.hasSecret() ? r.getSecret() : null))));
  }

  @Override
  public Mono<ResponseEntity<AdminGrantDto>> replaceAdminIntegrationGrant(
      UUID grant,
      UUID key,
      Mono<AdminGrantRequestDto> body,
      String version,
      ServerWebExchange exchange) {
    return web(
        exchange,
        c ->
            body.switchIfEmpty(Mono.error(invalid()))
                .flatMap(
                    p ->
                        call(
                            c,
                            "replaceAdminIntegrationGrant",
                            true,
                            ctx ->
                                ReplaceAdminIntegrationGrantRpcRequest.newBuilder()
                                    .setContext(ctx)
                                    .setGrantId(grant.toString())
                                    .setMutation(mutation(exchange, key, true))
                                    .setPayload(payload(p))
                                    .build(),
                            (client, q) -> client.replaceAdminIntegrationGrant(q)))
                .map(r -> ResponseEntity.ok(grant(r))));
  }

  @Override
  public Mono<ResponseEntity<Void>> revokeAdminIntegrationGrant(
      UUID grant, UUID key, String version, ServerWebExchange exchange) {
    return web(
        exchange,
        c ->
            call(
                    c,
                    "revokeAdminIntegrationGrant",
                    true,
                    ctx ->
                        RevokeAdminIntegrationGrantRpcRequest.newBuilder()
                            .setContext(ctx)
                            .setGrantId(grant.toString())
                            .setMutation(mutation(exchange, key, true))
                            .build(),
                    (client, q) -> client.revokeAdminIntegrationGrant(q))
                .thenReturn(ResponseEntity.noContent().build()));
  }
}
