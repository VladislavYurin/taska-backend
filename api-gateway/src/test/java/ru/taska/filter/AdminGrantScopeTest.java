package ru.taska.filter;

import static org.junit.jupiter.api.Assertions.*;
import static ru.taska.filter.GatewayContextFactory.*;

import io.grpc.StatusRuntimeException;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import ru.taska.api.b2b.v1.*;

class AdminGrantScopeTest {
  @Test
  void presentEmptyListIsNotPlatform() {
    var codec = tools.jackson.databind.json.JsonMapper.builder().build();
    var type = ru.taska.domain.dto.AdminScopeDto.class;
    assertEquals(
        ru.taska.domain.dto.AdminScopeDto.KindEnum.PLATFORM,
        codec.readValue("{\"kind\":\"PLATFORM\"}", type).getKind());
    for (String value : java.util.List.of("[]", "null"))
      assertThrows(
          Exception.class,
          () -> codec.readValue("{\"kind\":\"PLATFORM\",\"tenantIds\":" + value + "}", type));
    assertEquals(
        1,
        codec
            .readValue("{\"kind\":\"TENANT_SET\",\"tenantIds\":[\"" + id + "\"]}", type)
            .getTenantIds()
            .size());
  }

  String id = UUID.randomUUID().toString();

  TrustedTenantContext.Builder maximum() {
    return TrustedTenantContext.newBuilder()
        .setCredentialKind(CredentialKind.CREDENTIAL_KIND_ADMIN_PAT)
        .setCredentialId(id)
        .setGrantId(id)
        .setGrantGeneration("1")
        .setActorUserId(id)
        .setAdministrativeScope(AdminScope.newBuilder().setKind(AdminScope.KindValue.KIND_PLATFORM))
        .setAdministrativeLevel(AdminGrant.LevelValue.LEVEL_MODIFY)
        .addScopes("read")
        .addScopes("write")
        .addScopes("accounts:manage")
        .setManageGlobalAccounts(true);
  }

  @Test
  void quotaExceptionOnlyAcceptsTheSelectedTenantAndReadGrant() {
    String path = "/api/v1/tenants/" + id + "/quotas";
    for (var kind : java.util.List.of(
        CredentialKind.CREDENTIAL_KIND_ADMIN_PAT, CredentialKind.CREDENTIAL_KIND_ADMIN_OAUTH)) {
      var selected = ru.taska.security.tenant.AdminIntegrationAccess.select(
          maximum().setCredentialKind(kind).build(), id);
      var read = selected.toBuilder().clearScopes().addScopes("read")
          .setAdministrativeLevel(AdminGrant.LevelValue.LEVEL_READ).build();
      assertTrue(integrationEndpoint(read, path, "GET"));
      assertTrue(integrationEndpoint(selected, path, "GET"));
      assertFalse(integrationEndpoint(maximum().build(), path, "GET"));
      assertFalse(integrationEndpoint(read, path.replace(id, UUID.randomUUID().toString()), "GET"));
      assertFalse(integrationEndpoint(read, path, "POST"));
      assertFalse(integrationEndpoint(read, path + "/anything", "GET"));
      assertFalse(integrationEndpoint(read, "/api/v1/tenants/" + id + "/projects/" + id + "/task-quota", "GET"));
      assertFalse(integrationEndpoint(selected.toBuilder().clearScopes().addScopes("write").build(), path, "GET"));
      assertFalse(integrationEndpoint(read.toBuilder().setCredentialKind(
          CredentialKind.CREDENTIAL_KIND_USER_PAT).build(), path, "GET"));
      assertFalse(integrationEndpoint(read.toBuilder().setCredentialKind(
          CredentialKind.CREDENTIAL_KIND_USER_OAUTH).build(), path, "GET"));
    }
  }

  @Test
  void preciseAccountRoutesAndNoSelfAuthorization() {
    String account = "/api/v1/admin/accounts/" + id;
    for (var kind :
        java.util.List.of(
            CredentialKind.CREDENTIAL_KIND_ADMIN_PAT, CredentialKind.CREDENTIAL_KIND_ADMIN_OAUTH)) {
      var admin = maximum().setCredentialKind(kind).build();
      assertTrue(integrationEndpoint(admin, account, "GET"));
      assertTrue(integrationEndpoint(admin, account + "/actions", "POST"));
      assertTrue(integrationEndpoint(admin, account + "/deletion", "POST"));
      assertFalse(integrationEndpoint(admin, account, "DELETE"));
      assertFalse(integrationEndpoint(admin, "/api/v1/admin/integration-grants", "POST"));
      assertFalse(integrationEndpoint(admin, "/api/v1/admin/integration-grants/" + id, "PUT"));
      assertFalse(integrationEndpoint(admin, "/api/v1/admin/users", "GET"));
      assertFalse(
          integrationEndpoint(maximum().setManageGlobalAccounts(false).build(), account, "GET"));
      assertFalse(
          integrationEndpoint(
              maximum().setAdministrativeLevel(AdminGrant.LevelValue.LEVEL_READ).build(),
              account,
              "GET"));
    }
  }

  @Test
  void selectionAlwaysDropsGlobalPowerAndInvalidSelectionsFailClosed() {
    var selected =
        MockServerWebExchange.from(MockServerHttpRequest.get("/").header("X-Tenant-Id", id));
    var tenant = selectIntegrationTarget(selected, maximum().build());
    assertEquals(id, tenant.getTenantId());
    assertFalse(tenant.getManageGlobalAccounts());
    assertFalse(tenant.getScopesList().contains("accounts:manage"));
    var query = MockServerWebExchange.from(MockServerHttpRequest.get("/"));
    var scope = AdminScope.newBuilder().setKind(AdminScope.KindValue.KIND_TENANT_SET);
    assertThrows(
        StatusRuntimeException.class,
        () -> selectIntegrationTarget(query, maximum().setAdministrativeScope(scope).build()));
    scope.addTenantIds(UUID.randomUUID().toString()).addTenantIds(UUID.randomUUID().toString());
    assertThrows(
        StatusRuntimeException.class,
        () -> selectIntegrationTarget(query, maximum().setAdministrativeScope(scope).build()));
    assertThrows(
        StatusRuntimeException.class,
        () -> selectIntegrationTarget(selected, maximum().setAdministrativeScope(scope).build()));
  }
}
