package ru.taska.transport.grpc;

import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;
import ru.taska.api.oauth.v1.ConnectedApp;
import ru.taska.api.oauth.v1.ListConnectedAppsRequest;
import ru.taska.api.oauth.v1.ReactorConnectedAppsServiceGrpc;
import ru.taska.api.oauth.v1.RevokeConnectedAppRequest;
import ru.taska.api.oauth.v1.RevokeConnectedAppWithoutTenantRequest;
import ru.taska.config.GrpcClientConfig;
import ru.taska.config.props.GrpcClientProperties;
import ru.taska.domain.GatewayContext;
import ru.taska.domain.dto.ConnectedAppDto;
import ru.taska.domain.dto.ConnectedAppsResponseDto;
import ru.taska.mapper.MappingUtils;

@Component
public class GrpcConnectedAppsClient {
  private final ReactorConnectedAppsServiceGrpc.ReactorConnectedAppsServiceStub stub;
  private final GrpcClientProperties properties;

  public GrpcConnectedAppsClient(GrpcClientConfig config, GrpcClientProperties properties) {
    this.stub = ReactorConnectedAppsServiceGrpc.newReactorStub(config.authManagedChannel());
    this.properties = properties;
  }

  public Mono<ConnectedAppsResponseDto> list(String session, GatewayContext context) {
    return ru.taska.security.tenant.RpcContextBridge.outbound(() -> dynamicStub()
        .listConnectedApps(
            ListConnectedAppsRequest.newBuilder()
                .setHeader(MappingUtils.buildGrpcHeader(context))
                .setUserId(context.userContext().userId().toString())
                .setSessionAccessToken(session)
                .build()))
        .map(
            response ->
                new ConnectedAppsResponseDto()
                    .available(response.getAvailable())
                    .items(
                        response.getItemsList().stream()
                            .map(GrpcConnectedAppsClient::app)
                            .toList()));
  }

  public Mono<Void> revoke(UUID appId, String session, GatewayContext context) {
    return revoke(appId, null, session, context);
  }

  public Mono<Void> revoke(UUID appId, UUID tenantId, String session, GatewayContext context) {
    var request = RevokeConnectedAppRequest.newBuilder()
        .setHeader(MappingUtils.buildGrpcHeader(context))
        .setUserId(context.userContext().userId().toString())
        .setSessionAccessToken(session).setAppId(appId.toString());
    if (tenantId != null) request.setTenantId(tenantId.toString());
    return ru.taska.security.tenant.RpcContextBridge.outbound(() -> dynamicStub()
        .revokeConnectedApp(request.build()))
        .then();
  }

  public Mono<Void> revokeWithoutTenant(UUID appId, String session, GatewayContext context) {
    var request = RevokeConnectedAppWithoutTenantRequest.newBuilder()
        .setHeader(MappingUtils.buildGrpcHeader(context))
        .setUserId(context.userContext().userId().toString())
        .setSessionAccessToken(session)
        .setAppId(appId.toString())
        .build();
    return ru.taska.security.tenant.RpcContextBridge.outbound(
            () -> dynamicStub().revokeConnectedAppWithoutTenant(request))
        .then();
  }

  private ReactorConnectedAppsServiceGrpc.ReactorConnectedAppsServiceStub dynamicStub() {
    return stub.withDeadlineAfter(
        properties.authService().deadlineDuration().toMillis(), TimeUnit.MILLISECONDS);
  }

  private static ConnectedAppDto app(ConnectedApp value) {
    return new ConnectedAppDto()
        .appId(UUID.fromString(value.getAppId()))
        .tenantId(value.hasTenantId() ? UUID.fromString(value.getTenantId()) : null)
        .name(value.getName())
        .host(value.getHost())
        .metadataUrl(value.hasMetadataUrl() ? java.net.URI.create(value.getMetadataUrl()) : null)
        .scopes(value.getScopesList())
        .connectedAt(
            value.hasConnectedAt() ? MappingUtils.toOffsetDateTime(value.getConnectedAt()) : null)
        .lastUsedAt(
            value.hasLastUsedAt() ? MappingUtils.toOffsetDateTime(value.getLastUsedAt()) : null)
        .expiresAt(
            value.hasExpiresAt() ? MappingUtils.toOffsetDateTime(value.getExpiresAt()) : null);
  }
}
