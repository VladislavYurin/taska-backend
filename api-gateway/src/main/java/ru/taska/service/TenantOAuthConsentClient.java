package ru.taska.service;

import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.stub.MetadataUtils;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;
import ru.taska.api.b2b.v1.*;
import ru.taska.config.props.GrpcClientProperties;
import ru.taska.domain.GatewayContext;
import ru.taska.security.tenant.*;

/** Publishes approval without accepting browser assertions about client, actor or scopes. */
@Service
public final class TenantOAuthConsentClient implements AutoCloseable {
  private final ObjectProvider<RpcContextSecurity> security;
  private final ObjectProvider<TrustedRpcChannels> channels;
  private final GrpcClientProperties properties;
  private ManagedChannel opened;

  public TenantOAuthConsentClient(
      ObjectProvider<RpcContextSecurity> security,
      ObjectProvider<TrustedRpcChannels> channels,
      GrpcClientProperties properties) {
    this.security = security;
    this.channels = channels;
    this.properties = properties;
  }

  private synchronized ManagedChannel channel() {
    if (opened == null) {
      var factory = channels.getIfAvailable();
      if (factory == null) throw Status.UNAVAILABLE.asRuntimeException();
      opened =
          factory.create(
              properties.authService().host(), properties.authService().port(), "auth-service");
    }
    return opened;
  }

  public Mono<Map<String, Object>> approve(
      UUID tenant, String state, MutationOptions mutation, GatewayContext context) {
    return Mono.defer(
            () -> {
              var parent = context.verified();
              var guard = security.getIfAvailable();
              if (parent == null || guard == null)
                return Mono.error(Status.UNAVAILABLE.asRuntimeException());
              var claims = RpcContextBridge.details(parent).getContext();
              if (claims.getCredentialKind() != CredentialKind.CREDENTIAL_KIND_WEB_TENANT
                  || !claims.hasSessionId()) return Mono.error(denied("SESSION_REQUIRED"));
              if (!tenant.toString().equals(parent.tenantId()))
                return Mono.error(denied("TENANT_MISMATCH"));
              if (!parent.scopes().contains("write")) return Mono.error(denied("SCOPE_DENIED"));
              var request =
                  ApproveTenantOAuthGrantRpcRequest.newBuilder()
                      .setContext(
                          guard.delegate(
                              parent, "auth-service", "approveTenantOAuthGrant", Set.of("write")))
                      .setMutation(mutation)
                      .setPayload(
                          OAuthConsentRequest.newBuilder()
                              .setTenantId(tenant.toString())
                              .setAuthorizationRequestId(state))
                      .build();
              return guard
                  .sign(
                      parent,
                      request,
                      TenantOAuthGrantServiceGrpc.getApproveTenantOAuthGrantMethod()
                          .getFullMethodName(),
                      new RpcContextSecurity.Policy(true, true))
                  .flatMap(
                      assertion -> {
                        var headers = new Metadata();
                        headers.put(
                            Metadata.Key.of("x-taska-context", Metadata.ASCII_STRING_MARSHALLER),
                            assertion);
                        return ReactorTenantOAuthGrantServiceGrpc.newReactorStub(channel())
                            .withDeadlineAfter(8, TimeUnit.SECONDS)
                            .withInterceptors(MetadataUtils.newAttachHeadersInterceptor(headers))
                            .approveTenantOAuthGrant(request);
                      })
                  .map(
                      result -> {
                        if (!result.getTenantId().equals(tenant.toString())
                            || !result
                                .getGrantId()
                                .matches(
                                    "[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
                            || !result
                                .getRedirectPath()
                                .equals(
                                    "/consent?state="
                                        + URLEncoder.encode(state, StandardCharsets.UTF_8)
                                        + "&tenant_grant="
                                        + result.getGrantId()))
                          throw Status.UNAVAILABLE
                              .withDescription("Invalid OAuth consent result")
                              .asRuntimeException();
                        return Map.<String, Object>of(
                            "grantId",
                            result.getGrantId(),
                            "tenantId",
                            result.getTenantId(),
                            "redirectPath",
                            result.getRedirectPath());
                      });
            })
        .subscribeOn(Schedulers.boundedElastic());
  }

  private static io.grpc.StatusRuntimeException denied(String code) {
    return Status.PERMISSION_DENIED
        .withDescription(code)
        .asRuntimeException(mapper.GrpcErrorDetails.encode(Map.of("code", code)));
  }

  @Override
  public synchronized void close() {
    if (opened != null) opened.shutdownNow();
  }
}
