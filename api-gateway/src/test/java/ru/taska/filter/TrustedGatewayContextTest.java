package ru.taska.filter;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import java.security.*;
import java.time.*;
import java.util.*;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import org.springframework.test.util.ReflectionTestUtils;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.api.common.v1.*;
import ru.taska.domain.*;
import ru.taska.mapper.ContextMapper;
import ru.taska.security.tenant.*;
import ru.taska.transport.grpc.GrpcAuthServiceClient;

class TrustedGatewayContextTest {
  final String actor = UUID.randomUUID().toString(), tenant = UUID.randomUUID().toString();
  final Fixture fixture = new Fixture();
  GatewayContextFactory factory;
  final ReactorGatewayCredentialServiceGrpc.ReactorGatewayCredentialServiceStub stub =
      mock(
          ReactorGatewayCredentialServiceGrpc.ReactorGatewayCredentialServiceStub.class,
          RETURNS_SELF);

  static class Fixture {
    GatewayCredential reply;
    boolean allowed = true;
    GlobalRole role = GlobalRole.USER;
  }

  @BeforeEach
  void setup() throws Exception {
    fixture.reply =
        GatewayCredential.newBuilder()
            .setUser(UserContext.newBuilder().setUserId(actor).addScopes("read").addScopes("write"))
            .setBinding(
                TrustedTenantContext.newBuilder()
                    .setCredentialKind(CredentialKind.CREDENTIAL_KIND_WEB_TENANT)
                    .setActorUserId(actor)
                    .setTenantId(tenant)
                    .setSessionId(UUID.randomUUID().toString())
                    .setActorGeneration("1")
                    .setMembershipGeneration("2")
                    .addScopes("read")
                    .addScopes("write"))
            .build();
    when(stub.resolveGatewayCredential(any(ResolveGatewayCredentialRequest.class)))
        .thenAnswer(i -> Mono.just(fixture.reply));
    var mapper = mock(ContextMapper.class);
    when(mapper.mapToGatewayUserContext(any()))
        .thenAnswer(ignored ->
            new GatewayUserContext(
                actor,
                "owner@example.invalid",
                "Owner",
                GatewayUserStatus.ACTIVE,
                fixture.role,
                GatewayTokenKind.JWT,
                null,
                List.of("read", "write")));
    factory =
        new GatewayContextFactory(
            new BearerTokenExtractor(), mock(GrpcAuthServiceClient.class), mapper);
    var pair = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
    var keys =
        new RpcContextSecurity.Keys() {
          public RpcContextSecurity.SigningKey signingKey(String i) {
            return new RpcContextSecurity.SigningKey("test", pair.getPrivate());
          }

          public PublicKey verificationKey(String i, String k) {
            return pair.getPublic();
          }
        };
    var trust =
        new RpcContextSecurity(
            "api-gateway",
            Clock.systemUTC(),
            keys,
            (i, j, e) -> Mono.just(true),
            (c, r, p) -> Mono.just(fixture.allowed));
    var beans = new DefaultListableBeanFactory();
    beans.registerSingleton("trust", trust);
    beans.registerSingleton("stub", stub);
    ReflectionTestUtils.setField(
        factory, "trustedSecurity", beans.getBeanProvider(RpcContextSecurity.class));
    ReflectionTestUtils.setField(
        factory,
        "credentialStubs",
        beans.getBeanProvider(
            ReactorGatewayCredentialServiceGrpc.ReactorGatewayCredentialServiceStub.class));
    ReflectionTestUtils.setField(factory, "trustedEnabled", true);
    ReflectionTestUtils.setField(factory, "nodeId", "api-gateway");
  }

  MockServerWebExchange exchange(String path, String... company) {
    var request =
        MockServerHttpRequest.get(path).header("Authorization", "Bearer credential-fixture");
    if (company.length > 0) request.header("X-Tenant-Id", company);
    return MockServerWebExchange.from(request);
  }

  @Test
  void checkoutBindsTheExactTenantAndActionBeforeDispatch() {
    String base = "/api/v1/tenants/" + tenant + "/billing/";
    String get = base + "checkout/" + UUID.randomUUID();
    String post = base + "invoices/" + UUID.randomUUID() + "/checkout";
    var original = fixture.reply;
    var read = original.getBinding().toBuilder().clearScopes().addScopes("read").build();
    var writes = new ArrayList<String>();
    var executor = new GatewayRequestExecutor(new RequestIdProvider(), factory);
    java.util.function.BiFunction<String, String, Mono<String>> dispatch =
        (method, path) -> executor.execute(
            MockServerWebExchange.from(
                MockServerHttpRequest.method(org.springframework.http.HttpMethod.valueOf(method), path)
                    .header("Authorization", "Bearer credential-fixture")),
            EndpointSecurity.PROTECTED,
            c -> VerifiedTenantContext.current().map(bound -> {
              assertEquals(actor, bound.actorId());
              assertEquals(tenant, bound.tenantId());
              writes.add(method);
              return method;
            }));
    fixture.reply = original.toBuilder().setBinding(read).build();
    for (String method : List.of("GET", "HEAD")) {
      assertEquals(method, dispatch.apply(method, get).block());
    }
    assertRejectedBeforeDispatch(dispatch.apply("POST", post), "read only");
    fixture.reply = original;
    assertEquals("POST", dispatch.apply("POST", post).block());
    var targets = org.mockito.ArgumentCaptor.forClass(ResolveGatewayCredentialRequest.class);
    verify(stub, times(4)).resolveGatewayCredential(targets.capture());
    assertEquals(List.of("getCheckout", "getCheckout", "createCheckout", "createCheckout"),
        targets.getAllValues().stream().map(ResolveGatewayCredentialRequest::getTargetAction).toList());
    targets.getAllValues().forEach(q -> assertEquals(tenant, q.getTargetTenantId()));
    assertRejectedBeforeDispatch(dispatch.apply("GET", get.replace(tenant, UUID.randomUUID().toString())),
        "foreign company");
    var selected = original.getBinding().toBuilder().clearMembershipGeneration()
        .setCredentialId(original.getBinding().getSessionId())
        .setAdministrativeScope(AdminScope.newBuilder().setKind(AdminScope.KindValue.KIND_TENANT_SET)
            .addTenantIds(tenant))
        .setAdministrativeLevel(AdminGrant.LevelValue.LEVEL_MODIFY).build();
    assertTrue(AdministrativeAccess.selectedWeb(selected));
    fixture.reply = original.toBuilder().setBinding(selected).build();
    fixture.role = GlobalRole.GLOBAL_ADMIN;
    assertRejectedBeforeDispatch(dispatch.apply("GET", get), "administrative read");
    assertRejectedBeforeDispatch(dispatch.apply("POST", post), "administrative write");
    assertEquals(List.of("GET", "HEAD", "POST"), writes);
  }

  @Test
  void authenticatedBindingEntersReactiveRequestAndDoesNotLeak() {
    var id = UUID.randomUUID().toString();
    var ex = exchange("/api/v1/projects", tenant);
    ex.getRequest().mutate();
    var executor = new GatewayRequestExecutor(new RequestIdProvider(), factory);
    String result =
        executor
            .execute(
                ex,
                EndpointSecurity.PROTECTED,
                c ->
                    VerifiedTenantContext.current()
                        .map(
                            v -> {
                              assertEquals(actor, v.actorId());
                              assertEquals(tenant, v.tenantId());
                              assertEquals(ActionChannel.UI, c.channel());
                              assertEquals(c.requestId(), v.requestId());
                              return v.tenantId();
                            }))
            .block();
    assertEquals(tenant, result);
    assertThrows(IllegalStateException.class, () -> VerifiedTenantContext.current().block());
  }

  @Test
  void platformReadsRequireExplicitHeaderAndGlobalAdminSession() {
    var binding = fixture.reply.getBinding().toBuilder()
        .setCredentialKind(CredentialKind.CREDENTIAL_KIND_WEB_GLOBAL)
        .clearTenantId().clearMembershipGeneration().clearScopes().addScopes("account:read")
        .setCredentialId(fixture.reply.getBinding().getSessionId());
    fixture.reply = fixture.reply.toBuilder().setBinding(binding).build();
    String path = "/api/v1/readonly/catalog";
    assertThrows(io.grpc.StatusRuntimeException.class, () -> platform(path, "PLATFORM"));
    fixture.role = GlobalRole.GLOBAL_ADMIN;
    assertThrows(io.grpc.StatusRuntimeException.class, () -> platform(path));
    assertThrows(io.grpc.StatusRuntimeException.class, () -> platform(path, "PLATFORM", "PLATFORM"));
    var retry = retryAsGlobal("auth", "PLATFORM");
    assertTrue(AdminAuditAccess.retry(RpcContextBridge.details(retry.verified()).getContext(), "auth"));
    assertThrows(io.grpc.StatusRuntimeException.class, () -> retryAsGlobal("auth"));
    assertThrows(io.grpc.StatusRuntimeException.class, () -> retryAsGlobal("project", "PLATFORM"));
    var audit = platform("/api/v1/readonly/audit-entries", "PLATFORM").verified();
    assertTrue(AdminAuditAccess.platformRead(RpcContextBridge.details(audit).getContext()));
    assertThrows(io.grpc.StatusRuntimeException.class, () -> platform("/api/v1/readonly/audit-entries"));
    for (String route : List.of(path, "/api/v1/readonly/auth/users", "/api/v1/readonly/auth/users/id",
        "/api/v1/readonly/outbox/problematic-summary")) {
      var verified = platform(route, "PLATFORM").verified();
      assertTrue(AdminQueryAccess.platformWeb(RpcContextBridge.details(verified).getContext()));
    }
    fixture.reply = fixture.reply.toBuilder().setBinding(binding
        .setCredentialKind(CredentialKind.CREDENTIAL_KIND_WEB_TENANT).setTenantId(tenant)
        .clearScopes().addScopes("read")
        .setAdministrativeScope(AdminScope.newBuilder()
            .setKind(AdminScope.KindValue.KIND_TENANT_SET).addTenantIds(tenant))
        .setAdministrativeLevel(AdminGrant.LevelValue.LEVEL_READ)).build();
    assertThrows(io.grpc.StatusRuntimeException.class, () -> platform(path, "PLATFORM"));
    assertEquals(tenant, platform(path).verified().tenantId());
    assertThrows(io.grpc.StatusRuntimeException.class, () -> platform("/api/v1/readonly/audit-entries"));
  }

  GatewayContext retryAsGlobal(String owner, String... values) {
    var request = MockServerHttpRequest.post("/api/v1/admin/outbox/" + owner + "/" + UUID.randomUUID() + "/retry")
        .header("Authorization", "Bearer credential-fixture");
    if (values.length > 0) request.header("X-Admin-Scope", values);
    return factory.buildContext(UUID.randomUUID().toString(), MockServerWebExchange.from(request),
        EndpointSecurity.GLOBAL_ADMIN_REQUIRED).block();
  }

  GatewayContext platform(String path, String... values) {
    var request = MockServerHttpRequest.get(path).header("Authorization", "Bearer credential-fixture");
    if (values.length > 0) request.header("X-Admin-Scope", values);
    return factory.buildContext(UUID.randomUUID().toString(), MockServerWebExchange.from(request),
        EndpointSecurity.GLOBAL_ADMIN_REQUIRED).block();
  }

  @Test
  void headerCannotSelectDifferentTenant() {
    assertEquals(
        io.grpc.Status.Code.PERMISSION_DENIED,
        assertThrows(
                io.grpc.StatusRuntimeException.class,
                () ->
                    factory
                        .buildContext(
                            UUID.randomUUID().toString(),
                            exchange("/api/v1/projects", UUID.randomUUID().toString()),
                            EndpointSecurity.PROTECTED)
                        .block())
            .getStatus()
            .getCode());
  }

  @Test
  void conflictingTenantHeadersAreRejected() {
    assertThrows(
        io.grpc.StatusRuntimeException.class,
        () ->
            factory
                .buildContext(
                    UUID.randomUUID().toString(),
                    exchange("/api/v1/projects", tenant, UUID.randomUUID().toString()),
                    EndpointSecurity.PROTECTED)
                .block());
  }

  @Test
  void urlCannotOverrideBinding() {
    assertThrows(
        io.grpc.StatusRuntimeException.class,
        () ->
            factory
                .buildContext(
                    UUID.randomUUID().toString(),
                    exchange("/api/v1/tenants/" + UUID.randomUUID()),
                    EndpointSecurity.PROTECTED)
                .block());
  }

  @Test
  void canonicalTenantTargetsMatchWithoutTreatingNestedPathsAsTenantRoutes() {
    assertNotNull(
        factory
            .buildContext(
                UUID.randomUUID().toString(),
                exchange(
                    "/api/v1/tenants/" + tenant.toUpperCase(Locale.ROOT),
                    tenant.toUpperCase(Locale.ROOT)),
                EndpointSecurity.PROTECTED)
            .block());
    assertNotNull(
        factory
            .buildContext(
                UUID.randomUUID().toString(),
                exchange("/api/v1/projects/example/companies/" + UUID.randomUUID()),
                EndpointSecurity.PROTECTED)
            .block());
    fixture.reply =
        fixture.reply.toBuilder()
            .setBinding(
                fixture.reply.getBinding().toBuilder()
                    .clearTenantId()
                    .setCredentialKind(CredentialKind.CREDENTIAL_KIND_WEB_GLOBAL))
            .build();
    var global =
        factory
            .buildContext(
                UUID.randomUUID().toString(),
                exchange("/api/v1/tenants/" + tenant + "/sessions"),
                EndpointSecurity.PROTECTED)
            .block();
    assertNull(global.verified().tenantId());
  }

  @Test
  void globalSessionCannotBecomeTenantFromHeader() {
    fixture.reply =
        fixture.reply.toBuilder()
            .setBinding(
                fixture.reply.getBinding().toBuilder()
                    .clearTenantId()
                    .setCredentialKind(CredentialKind.CREDENTIAL_KIND_WEB_GLOBAL))
            .build();
    assertThrows(
        io.grpc.StatusRuntimeException.class,
        () ->
            factory
                .buildContext(
                    UUID.randomUUID().toString(),
                    exchange("/api/v1/projects", tenant),
                    EndpointSecurity.PROTECTED)
                .block());
  }

  @Test
  void unavailableOrDeniedAuthorityDoesNotInstallAnyContext() {
    fixture.allowed = false;
    assertEquals(
        io.grpc.Status.Code.PERMISSION_DENIED,
        assertThrows(
                io.grpc.StatusRuntimeException.class,
                () ->
                    factory
                        .buildContext(
                            UUID.randomUUID().toString(),
                            exchange("/api/v1/projects"),
                            EndpointSecurity.PROTECTED)
                        .block())
            .getStatus()
            .getCode());
    assertThrows(IllegalStateException.class, () -> VerifiedTenantContext.current().block());
  }

  @Test
  void publicAuthHasSeparatePolicyAndNeverRequiresCredentialResolution() {
    factory
        .buildContext(
            UUID.randomUUID().toString(),
            MockServerWebExchange.from(MockServerHttpRequest.get("/api/v1/auth/methods")),
            EndpointSecurity.PUBLIC)
        .block();
    verify(stub, never()).resolveGatewayCredential(any(ResolveGatewayCredentialRequest.class));
  }

  @Test
  void everyProtectedRouteChecksItsBindingAndRevocationBeforeDispatch() throws Exception {
    Map<String, Object> contract;
    try (var source = getClass().getResourceAsStream("/static/openapi.yml")) {
      assertNotNull(source, "Protected route inventory requires /static/openapi.yml");
      contract =
          new org.yaml.snakeyaml.Yaml(
                  new org.yaml.snakeyaml.constructor.SafeConstructor(
                      new org.yaml.snakeyaml.LoaderOptions()))
              .load(source);
    }
    var operations = new HashSet<String>();
    var original = fixture.reply;
    var executor = new GatewayRequestExecutor(new RequestIdProvider(), factory);
    var routes = new EndpointAccessPolicy(contract);
    for (var entry : ((Map<?, ?>) contract.get("paths")).entrySet()) {
      String path =
          entry
              .getKey()
              .toString()
              .replace("{tenantId}", tenant)
              .replace("{service}", "auth")
              .replace("{table}", "users")
              .replaceAll("\\{[^}]+}", UUID.randomUUID().toString());
      for (var verb : ((Map<?, ?>) entry.getValue()).entrySet()) {
        if (!(verb.getValue() instanceof Map<?, ?> spec)
            || !(spec.get("security") instanceof List<?> required)
            || required.isEmpty()) continue;
        var id = (String) spec.get("operationId");
        assertNotNull(id, path);
        assertTrue(operations.add(id), id);
        var method =
            org.springframework.http.HttpMethod.valueOf(
                verb.getKey().toString().toUpperCase(Locale.ROOT));
        boolean list = method.name().equals("GET") && path.equals("/api/v1/tenants");
        boolean platform =
            path.startsWith("/api/v1/readonly/") || path.startsWith("/api/v1/admin/outbox/");
        boolean global = list || platform;
        fixture.role = platform ? GlobalRole.GLOBAL_ADMIN : GlobalRole.USER;
        fixture.reply =
            global
                ? original.toBuilder()
                    .setBinding(
                        original.getBinding().toBuilder()
                            .clearTenantId()
                            .clearMembershipGeneration()
                            .clearScopes()
                            .addScopes(list ? "tenants:select" : "account:read")
                            .setCredentialId(original.getBinding().getSessionId())
                            .setCredentialKind(CredentialKind.CREDENTIAL_KIND_WEB_GLOBAL))
                    .build()
                : original;
        var writes = new ArrayList<String>();
        java.util.function.Function<String, Mono<String>> dispatch =
            header -> {
              var builder =
                  MockServerHttpRequest.method(method, path)
                      .header("Authorization", "Bearer credential-fixture");
              if (platform) builder.header("X-Admin-Scope", "PLATFORM");
              if (header != null) builder.header("X-Tenant-Id", header);
              var exchange = MockServerWebExchange.from(builder);
              assertEquals(spec.get("x-pat-scope"), routes.scope(exchange.getRequest()), id);
              return executor.execute(
                  exchange,
                  platform ? EndpointSecurity.GLOBAL_ADMIN_REQUIRED : EndpointSecurity.PROTECTED,
                  c ->
                      VerifiedTenantContext.current()
                          .map(
                              bound -> {
                                assertEquals(actor, bound.actorId(), id);
                                assertEquals(global ? null : tenant, bound.tenantId(), id);
                                writes.add(id);
                                return id;
                              }));
            };
        fixture.allowed = true;
        String valid = global ? null : tenant;
        assertEquals(id, dispatch.apply(valid).block(), id);
        assertRejectedBeforeDispatch(dispatch.apply(UUID.randomUUID().toString()), id);
        if (platform) {
          fixture.role = GlobalRole.USER;
          assertRejectedBeforeDispatch(dispatch.apply(valid), id);
          fixture.role = GlobalRole.GLOBAL_ADMIN;
        }
        fixture.allowed = false;
        assertRejectedBeforeDispatch(dispatch.apply(valid), id);
        assertEquals(List.of(id), writes, id);
        assertThrows(
            IllegalStateException.class, () -> VerifiedTenantContext.current().block(), id);
      }
    }
    assertTrue(
        operations.containsAll(Set.of("getTenant", "getSubscription", "getProject", "getIssue")));
  }

  private static void assertRejectedBeforeDispatch(Mono<String> request, String id) {
    var failure = assertThrows(io.grpc.StatusRuntimeException.class, request::block, id);
    assertEquals(io.grpc.Status.Code.PERMISSION_DENIED, failure.getStatus().getCode(), id);
  }
}
