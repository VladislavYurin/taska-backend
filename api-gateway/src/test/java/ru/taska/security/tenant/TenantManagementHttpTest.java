package ru.taska.security.tenant;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import io.grpc.Status;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.controller.TenantManagementController;
import ru.taska.controller.TenantOperationController;
import ru.taska.domain.*;
import ru.taska.error.*;
import ru.taska.filter.*;
import ru.taska.service.*;

class TenantManagementHttpTest {
  UUID tenant = UUID.randomUUID(), user = UUID.randomUUID(), operation = UUID.randomUUID();
  TenantManagementClient client;
  ProjectDeletionClient projects;
  GatewayContextFactory contexts;
  GatewayContext context;
  WebTestClient http;

  String operations() {
    return "/api/v1/tenants/" + tenant + "/operations/" + operation;
  }

  Operation result(String type) {
    return Operation.newBuilder()
        .setId(operation.toString())
        .setType(type)
        .setState(Operation.StateValue.STATE_SUCCEEDED)
        .setTenantId(tenant.toString())
        .build();
  }

  GatewayContext context(boolean global) {
    return context(
        global
            ? CredentialKind.CREDENTIAL_KIND_WEB_GLOBAL
            : CredentialKind.CREDENTIAL_KIND_WEB_TENANT);
  }

  GatewayContext context(CredentialKind kind) {
    boolean global = kind == CredentialKind.CREDENTIAL_KIND_WEB_GLOBAL;
    var claims =
        TrustedTenantContext.newBuilder()
            .setActorUserId(user.toString())
            .setCredentialKind(kind)
            .setSessionId(UUID.randomUUID().toString())
            .addScopes(global ? "tenants:select" : "read");
    if (!global) claims.setTenantId(tenant.toString());
    return new GatewayContext(
        UUID.randomUUID().toString(),
        "api-gateway",
        null,
        ActionChannel.UI,
        new VerifiedTenantContext(
            user.toString(),
            global ? null : tenant.toString(),
            UUID.randomUUID().toString(),
            "gatewayRequest",
            Set.copyOf(claims.getScopesList()),
            RequestContext.newBuilder().setContext(claims).build().toByteArray()));
  }

  @BeforeEach
  void setup() {
    client = mock(TenantManagementClient.class);
    projects = mock(ProjectDeletionClient.class);
    contexts = mock(GatewayContextFactory.class);
    context = context(false);
    when(contexts.buildContext(anyString(), any(), any())).thenAnswer(i -> Mono.just(context));
    var executor = new GatewayRequestExecutor(new RequestIdProvider(), contexts);
    var errors =
        new GatewayErrorHandler(
            tools.jackson.databind.json.JsonMapper.builder().build(), new RestErrorMapper());
    org.springframework.test.util.ReflectionTestUtils.setField(errors, "trustedEnabled", true);
    http =
        WebTestClient.bindToController(
                new TenantManagementController(executor, client),
                new TenantOperationController(executor, contexts, client, projects))
            .webFilter(
                (exchange, chain) ->
                    chain
                        .filter(exchange)
                        .onErrorResume(error -> errors.handleError(exchange, error, "trace")))
            .build();
  }

  @Test
  void tenantIntegrationsKeepProjectOperationRouting() {
    for (var kind :
        new CredentialKind[] {
          CredentialKind.CREDENTIAL_KIND_USER_PAT, CredentialKind.CREDENTIAL_KIND_USER_OAUTH
        }) {
      context = context(kind);
      when(projects.get(tenant, operation, context))
          .thenReturn(Mono.just(result("PROJECT_DELETE")));
      http.get()
          .uri(operations())
          .exchange()
          .expectStatus()
          .isOk()
          .expectBody()
          .jsonPath("$.type")
          .isEqualTo("PROJECT_DELETE");
      verify(projects).get(tenant, operation, context);
    }
    verifyNoInteractions(client);
  }

  @Test
  void ownerLookupOnlyFallsBackOnNotFound() {
    when(client.operation(eq(tenant), eq(operation), any()))
        .thenReturn(Mono.just(result("TENANT_CREATE")));
    http.get()
        .uri(operations())
        .exchange()
        .expectStatus()
        .isOk()
        .expectBody()
        .jsonPath("$.type")
        .isEqualTo("TENANT_CREATE");
    verifyNoInteractions(projects);
    when(client.operation(eq(tenant), eq(operation), any()))
        .thenReturn(Mono.error(Status.UNAVAILABLE.asRuntimeException()));
    http.get().uri(operations()).exchange().expectStatus().isEqualTo(503);
    verifyNoInteractions(projects);
    when(client.operation(eq(tenant), eq(operation), any()))
        .thenReturn(Mono.error(Status.PERMISSION_DENIED.asRuntimeException()));
    http.get().uri(operations()).exchange().expectStatus().isForbidden();
    verifyNoInteractions(projects);
    when(client.operation(eq(tenant), eq(operation), any()))
        .thenReturn(Mono.error(Status.NOT_FOUND.asRuntimeException()));
    when(projects.get(eq(tenant), eq(operation), any()))
        .thenReturn(Mono.just(result("PROJECT_DELETE")));
    http.get()
        .uri(operations())
        .exchange()
        .expectStatus()
        .isOk()
        .expectBody()
        .jsonPath("$.type")
        .isEqualTo("PROJECT_DELETE");
    verify(projects).get(eq(tenant), eq(operation), same(context));
  }

  @Test
  void globalFallbackRequiresFreshPrimaryAdminBinding() {
    context = context(true);
    when(client.operation(any(), any(), any()))
        .thenReturn(Mono.error(Status.NOT_FOUND.asRuntimeException()));
    when(contexts.projectOperationContext(any(), eq(tenant), anyString()))
        .thenReturn(Mono.error(Status.PERMISSION_DENIED.asRuntimeException()));
    http.get().uri(operations()).exchange().expectStatus().isNotFound();
    verifyNoInteractions(projects);
    var admin = context(false);
    when(contexts.projectOperationContext(any(), eq(tenant), anyString()))
        .thenReturn(Mono.just(admin));
    when(projects.get(any(), any(), same(admin))).thenReturn(Mono.just(result("PROJECT_DELETE")));
    http.get().uri(operations()).exchange().expectStatus().isOk();
    verify(projects).get(tenant, operation, admin);
  }

  @Test
  void leaveUsesOriginalKeyWithoutIfMatchAndRejectsUnknownOrDuplicateFields() {
    String path = "/api/v1/tenants/" + tenant + "/leave", key = UUID.randomUUID().toString();
    when(client.leave(eq(tenant), eq(true), any(), any()))
        .thenAnswer(
            i -> {
              MutationOptions mutation = i.getArgument(2);
              assertThat(mutation.getIdempotencyKey()).isEqualTo(key);
              assertThat(mutation.hasExpectedVersion()).isFalse();
              return Mono.just(result("leaveTenant"));
            });
    http.post()
        .uri(path)
        .header("Idempotency-Key", key)
        .contentType(MediaType.APPLICATION_JSON)
        .bodyValue(Map.of("confirmed", true))
        .exchange()
        .expectStatus()
        .isAccepted();
    for (String invalid :
        new String[] {
          "{\"confirmed\":true,\"actorId\":\"injected\"}",
          "{\"confirmed\":true,\"confirmed\":false}",
          "{\"confirmed\":\"true\"}"
        })
      http.post()
          .uri(path)
          .header("Idempotency-Key", key)
          .contentType(MediaType.APPLICATION_JSON)
          .bodyValue(invalid)
          .exchange()
          .expectStatus()
          .isBadRequest();
    verify(client, times(1)).leave(any(), anyBoolean(), any(), any());
  }

  @Test
  void memberCommandRequiresVersionAndCarriesUnquotedVersion() {
    String path = "/api/v1/tenants/" + tenant + "/members/" + user + "/role",
        key = UUID.randomUUID().toString();
    http.patch()
        .uri(path)
        .header("Idempotency-Key", key)
        .contentType(MediaType.APPLICATION_JSON)
        .bodyValue(Map.of("role", "TENANT_ADMIN"))
        .exchange()
        .expectStatus()
        .isEqualTo(428);
    verifyNoInteractions(client);
    when(client.role(
            eq(tenant),
            eq(user),
            eq(ChangeMemberRoleRequest.RoleValue.ROLE_TENANT_ADMIN),
            any(),
            any()))
        .thenAnswer(
            i -> {
              MutationOptions mutation = i.getArgument(3);
              assertThat(mutation.getExpectedVersion()).isEqualTo("12");
              assertThat(mutation.getIdempotencyKey()).isEqualTo(key);
              return Mono.just(
                  Membership.newBuilder()
                      .setRole(Membership.RoleValue.ROLE_TENANT_ADMIN)
                      .setState(Membership.StateValue.STATE_ACTIVE)
                      .build());
            });
    http.patch()
        .uri(path)
        .header("Idempotency-Key", key)
        .header("If-Match", "\"12\"")
        .contentType(MediaType.APPLICATION_JSON)
        .bodyValue(Map.of("role", "TENANT_ADMIN"))
        .exchange()
        .expectStatus()
        .isOk()
        .expectBody()
        .jsonPath("$.role")
        .isEqualTo("TENANT_ADMIN");
  }
}
