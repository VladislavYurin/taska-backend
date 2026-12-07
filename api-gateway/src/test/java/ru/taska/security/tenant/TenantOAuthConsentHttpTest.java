package ru.taska.security.tenant;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import io.grpc.*;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;
import org.springframework.http.MediaType;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.config.props.GrpcClientProperties;
import ru.taska.controller.TenantOAuthConsentController;
import ru.taska.domain.*;
import ru.taska.error.*;
import ru.taska.filter.*;
import ru.taska.service.TenantOAuthConsentClient;

/** Real HTTP/controller/client/RPC serialization; primary trust and DB have separate tests. */
class TenantOAuthConsentHttpTest {
  static final String PATH = "/api/v1/auth/tenant-oauth-consents", STATE = "pending_A.~=-1";
  final UUID tenant = UUID.randomUUID(),
      user = UUID.randomUUID(),
      grant = UUID.randomUUID(),
      key = UUID.randomUUID();
  final GatewayContextFactory contexts = mock(GatewayContextFactory.class);
  final RpcContextSecurity security = mock(RpcContextSecurity.class);
  final AtomicInteger calls = new AtomicInteger();
  Server server;
  ManagedChannel channel;
  TenantOAuthConsentClient client;
  WebTestClient http;
  boolean mismatch, corrupt;

  void actor(CredentialKind kind) {
    var claims =
        TrustedTenantContext.newBuilder()
            .setActorUserId(user.toString())
            .setTenantId(tenant.toString())
            .setSessionId(UUID.randomUUID().toString())
            .setCredentialKind(kind)
            .addAllScopes(List.of("read", "write"))
            .build();
    var request = RequestContext.newBuilder().setContext(claims).build();
    var verified =
        new VerifiedTenantContext(
            user.toString(),
            tenant.toString(),
            "trace",
            "gatewayRequest",
            Set.of("read", "write"),
            request.toByteArray());
    when(contexts.buildContext(anyString(), any(), any()))
        .thenReturn(
            Mono.just(
                new GatewayContext("trace", "api-gateway", null, ActionChannel.UI, verified)));
    when(security.delegate(
            any(), eq("auth-service"), eq("approveTenantOAuthGrant"), eq(Set.of("write"))))
        .thenReturn(
            request.toBuilder()
                .setContext(
                    claims.toBuilder()
                        .setAction("approveTenantOAuthGrant")
                        .clearScopes()
                        .addScopes("write"))
                .build());
    when(security.sign(any(), any(), anyString(), any()))
        .thenReturn(Mono.just("fixture-assertion"));
  }

  @BeforeEach
  void setup() throws Exception {
    server =
        ServerBuilder.forPort(0)
            .addService(
                new ReactorTenantOAuthGrantServiceGrpc.TenantOAuthGrantServiceImplBase() {
                  @Override
                  public Mono<OAuthConsentResult> approveTenantOAuthGrant(
                      Mono<ApproveTenantOAuthGrantRpcRequest> input) {
                    return input.map(
                        request -> {
                          calls.incrementAndGet();
                          assertThat(request.getMutation().getIdempotencyKey())
                              .isEqualTo(key.toString());
                          assertThat(request.getPayload().getTenantId())
                              .isEqualTo(tenant.toString());
                          assertThat(request.getPayload().getAuthorizationRequestId())
                              .isEqualTo(STATE);
                          assertThat(request.getPayload().getClientId()).isEmpty();
                          assertThat(request.getPayload().getScopesList()).isEmpty();
                          assertThat(request.getPayload().getApproved()).isFalse();
                          assertThat(request.getContext().getContext().getScopesList())
                              .containsExactly("write");
                          if (mismatch)
                            throw Status.PERMISSION_DENIED.asRuntimeException(
                                mapper.GrpcErrorDetails.encode(Map.of("code", "ACCOUNT_MISMATCH")));
                          return OAuthConsentResult.newBuilder()
                              .setGrantId(grant.toString())
                              .setTenantId(tenant.toString())
                              .setRedirectPath(
                                  corrupt
                                      ? "https://evil.example/consent"
                                      : "/consent?state=pending_A.%7E%3D-1&tenant_grant=" + grant)
                              .build();
                        });
                  }
                })
            .build()
            .start();
    channel =
        ManagedChannelBuilder.forAddress("localhost", server.getPort()).usePlaintext().build();
    var beans = new DefaultListableBeanFactory();
    beans.registerSingleton("security", security);
    beans.registerSingleton("channels", (TrustedRpcChannels) (host, port, audience) -> channel);
    var props = mock(GrpcClientProperties.class, RETURNS_DEEP_STUBS);
    when(props.authService().host()).thenReturn("localhost");
    when(props.authService().port()).thenReturn(server.getPort());
    client =
        new TenantOAuthConsentClient(
            beans.getBeanProvider(RpcContextSecurity.class),
            beans.getBeanProvider(TrustedRpcChannels.class),
            props);
    var errors =
        new GatewayErrorHandler(
            tools.jackson.databind.json.JsonMapper.builder().build(), new RestErrorMapper());
    org.springframework.test.util.ReflectionTestUtils.setField(errors, "trustedEnabled", true);
    http =
        WebTestClient.bindToController(
                new TenantOAuthConsentController(
                    new GatewayRequestExecutor(new RequestIdProvider(), contexts), client))
            .webFilter(
                (exchange, chain) ->
                    chain
                        .filter(exchange)
                        .onErrorResume(error -> errors.handleError(exchange, error, "trace")))
            .build();
    actor(CredentialKind.CREDENTIAL_KIND_WEB_TENANT);
  }

  @AfterEach
  void cleanup() {
    client.close();
    server.shutdownNow();
  }

  Map<String, Object> body(UUID company) {
    return Map.of("tenantId", company.toString(), "authorizationRequestId", STATE);
  }

  WebTestClient.RequestBodySpec post() {
    return http.post()
        .uri(PATH)
        .header("Idempotency-Key", key.toString())
        .contentType(MediaType.APPLICATION_JSON);
  }

  @Test
  void minimalApprovalPreservesReceiptAndValidatesContinuation() {
    post()
        .bodyValue(body(tenant))
        .exchange()
        .expectStatus()
        .isCreated()
        .expectHeader()
        .valueEquals("Cache-Control", "private, no-store")
        .expectBody()
        .jsonPath("$.tenantId")
        .isEqualTo(tenant.toString())
        .jsonPath("$.grantId")
        .isEqualTo(grant.toString());
    corrupt = true;
    post().bodyValue(body(tenant)).exchange().expectStatus().isEqualTo(503);
  }

  @Test
  void wrongCompanyAndIntegrationCredentialDoNotReachApproval() {
    post()
        .bodyValue(body(UUID.randomUUID()))
        .exchange()
        .expectStatus()
        .isForbidden()
        .expectBody()
        .jsonPath("$.code")
        .isEqualTo("TENANT_MISMATCH");
    for (var kind :
        List.of(
            CredentialKind.CREDENTIAL_KIND_USER_PAT,
            CredentialKind.CREDENTIAL_KIND_USER_OAUTH,
            CredentialKind.CREDENTIAL_KIND_WEB_GLOBAL)) {
      actor(kind);
      post()
          .bodyValue(body(tenant))
          .exchange()
          .expectStatus()
          .isForbidden()
          .expectBody()
          .jsonPath("$.code")
          .isEqualTo("SESSION_REQUIRED");
    }
    assertThat(calls.get()).isZero();
  }

  @Test
  void rejectsClientAssertionsDuplicateJsonAndInvalidStateBeforeRpc() {
    var extra = new HashMap<>(body(tenant));
    extra.put("clientId", "injected");
    post().bodyValue(extra).exchange().expectStatus().isBadRequest();
    post()
        .bodyValue(
            "{\"tenantId\":\""
                + tenant
                + "\",\"authorizationRequestId\":\"a\",\"authorizationRequestId\":\"b\"}")
        .exchange()
        .expectStatus()
        .isBadRequest();
    post()
        .bodyValue(Map.of("tenantId", tenant.toString(), "authorizationRequestId", "bad+state"))
        .exchange()
        .expectStatus()
        .isBadRequest();
    http.post().uri(PATH).bodyValue(body(tenant)).exchange().expectStatus().isBadRequest();
    assertThat(calls.get()).isZero();
  }

  @Test
  void accountMismatchPreservesMachineReadableCode() {
    mismatch = true;
    post()
        .bodyValue(body(tenant))
        .exchange()
        .expectStatus()
        .isForbidden()
        .expectBody()
        .jsonPath("$.code")
        .isEqualTo("ACCOUNT_MISMATCH");
  }
}
