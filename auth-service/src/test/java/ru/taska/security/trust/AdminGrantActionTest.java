package ru.taska.security.trust;

import static org.junit.jupiter.api.Assertions.*;

import java.util.UUID;
import org.junit.jupiter.api.Test;
import ru.taska.api.b2b.v1.*;
import ru.taska.security.tenant.RpcContextSecurity;

class AdminGrantActionTest {
  String id = UUID.randomUUID().toString();

  TrustedTenantContext.Builder admin() {
    return TrustedTenantContext.newBuilder()
        .setCredentialKind(CredentialKind.CREDENTIAL_KIND_ADMIN_OAUTH)
        .setCredentialId(id)
        .setGrantId(id)
        .setGrantGeneration("1")
        .setActorUserId(id)
        .setIssuerService("api-gateway")
        .setAudienceService("auth-service")
        .setAdministrativeScope(AdminScope.newBuilder().setKind(AdminScope.KindValue.KIND_PLATFORM))
        .setAdministrativeLevel(AdminGrant.LevelValue.LEVEL_MODIFY)
        .addScopes("accounts:manage")
        .setManageGlobalAccounts(true);
  }

  boolean allow(TrustedTenantContext.Builder c, String method, boolean write) {
    return AuthRpcTrustBackend.integrationAction(
        RequestContext.newBuilder().setContext(c).build(),
        "ru.taska.b2b.v1." + method,
        new RpcContextSecurity.Policy(c.hasTenantId(), write));
  }

  @Test
  void globalAccountAuthorityRequiresTheExactRouteAndClaims() {
    assertTrue(
        allow(
            admin().setAction("getGlobalAccount"),
            "AdminUserManagementService/GetGlobalAccount",
            false));
    assertTrue(
        allow(
            admin().setAction("changeGlobalAccount"),
            "AdminUserManagementService/ChangeGlobalAccount",
            true));
    assertFalse(
        allow(
            admin().setAction("changeGlobalAccount"),
            "AdminUserManagementService/ChangeGlobalAccount",
            false));
    assertFalse(
        allow(
            admin().setAction("changeGlobalAccount").setManageGlobalAccounts(false),
            "AdminUserManagementService/ChangeGlobalAccount",
            true));
    assertFalse(
        allow(
            admin()
                .setAction("changeGlobalAccount")
                .setAdministrativeScope(
                    AdminScope.newBuilder()
                        .setKind(AdminScope.KindValue.KIND_TENANT_SET)
                        .addTenantIds(id)),
            "AdminUserManagementService/ChangeGlobalAccount",
            true));
    assertFalse(
        allow(
            admin().setAction("createAdminIntegrationGrant"),
            "AdminIntegrationGrantService/CreateAdminIntegrationGrant",
            true));
  }

  @Test
  void tenantQuotasRequireAnExactReadFromTheGateway() {
    String rpc = "TenantService/GetTenantQuotas";
    for (var kind : java.util.List.of(
        CredentialKind.CREDENTIAL_KIND_ADMIN_PAT, CredentialKind.CREDENTIAL_KIND_ADMIN_OAUTH)) {
      var read = admin().setCredentialKind(kind).setTenantId(id)
          .setAudienceService("tenant-service").setAction("getTenantQuotas")
          .clearScopes().addScopes("read").setManageGlobalAccounts(false)
          .setAdministrativeLevel(AdminGrant.LevelValue.LEVEL_READ)
          .setAdministrativeScope(AdminScope.newBuilder()
              .setKind(AdminScope.KindValue.KIND_TENANT_SET).addTenantIds(id));
      assertTrue(allow(read, rpc, false));
      assertFalse(allow(read, rpc, true));
      assertFalse(allow(read.clone().setIssuerService("issue-service"), rpc, false));
      assertFalse(allow(read.clone().setAudienceService("auth-service"), rpc, false));
      assertFalse(allow(read.clone().setTenantId(UUID.randomUUID().toString()), rpc, false));
      assertFalse(allow(read.clone().setAction("getTenant"), rpc, false));
      assertFalse(allow(read.clone().clearScopes().addScopes("write"), rpc, false));
      assertFalse(allow(read.clone().clearGrantGeneration(), rpc, false));
      var inventory = read.clone().setIssuerService("tenant-service")
          .setAudienceService("project-service").setAction("projectQuotaInventory");
      String internal = "ProjectQuotaOwnerService/Inventory";
      assertTrue(allow(inventory, internal, false));
      assertFalse(allow(inventory.clone().setIssuerService("api-gateway"), internal, false));
      assertFalse(allow(inventory.clone().setAudienceService("tenant-service"), internal, false));
      assertFalse(allow(inventory.clone().setAction("getTenantQuotas"), internal, false));
      assertFalse(allow(inventory, internal, true));
      assertFalse(allow(inventory.clone().clearGrantGeneration(), internal, false));
    }
  }

  @Test
  void readShapedMutationNeedsWriteAndModify() {
    var read =
        admin()
            .clearScopes()
            .addScopes("read")
            .setAction("reserveQuota")
            .setTenantId(id)
            .setManageGlobalAccounts(false)
            .setAdministrativeLevel(AdminGrant.LevelValue.LEVEL_READ)
            .setAdministrativeScope(
                AdminScope.newBuilder()
                    .setKind(AdminScope.KindValue.KIND_TENANT_SET)
                    .addTenantIds(id));
    assertFalse(allow(read, "QuotaAuthorityService/ReserveQuota", false));
    assertFalse(
        allow(
            read.setAdministrativeLevel(AdminGrant.LevelValue.LEVEL_MODIFY),
            "QuotaAuthorityService/ReserveQuota",
            false));
    assertTrue(allow(read.addScopes("write"), "QuotaAuthorityService/ReserveQuota", false));
  }
}
