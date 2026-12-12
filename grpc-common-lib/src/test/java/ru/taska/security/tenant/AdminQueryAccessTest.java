package ru.taska.security.tenant;

import static org.junit.jupiter.api.Assertions.*;

import java.util.UUID;
import org.junit.jupiter.api.Test;
import ru.taska.api.b2b.v1.*;

class AdminQueryAccessTest {
  @Test
  void onlyTheFourAdministrativeReadsAcceptThisScope() {
    var reads = RpcRoutePolicies.all().entrySet().stream()
        .filter(e -> AdminQueryAccess.registered(e.getKey(), e.getValue().action()))
        .map(e -> e.getValue().action()).sorted().toList();
    assertEquals(java.util.List.of("getCatalog", "getProblematicOutboxEventsSummary",
        "getTableRowById", "listTableRows"), reads);
    assertFalse(AdminQueryAccess.registered("ru.taska.admin.v1.AdminService/GetCatalog", "listTableRows"));
  }

  @Test
  void noImplicitPlatformOrCrossTenantDelegation() {
    String target = UUID.randomUUID().toString();
    var scope = AdminScope.newBuilder().setKind(AdminScope.KindValue.KIND_TENANT_SET);
    var c = TrustedTenantContext.newBuilder()
        .setActorUserId(UUID.randomUUID().toString())
        .setCredentialId(UUID.randomUUID().toString())
        .setGrantId(UUID.randomUUID().toString()).setGrantGeneration("1").addScopes("read")
        .setAdministrativeLevel(AdminGrant.LevelValue.LEVEL_READ);
    for (var kind : java.util.List.of(CredentialKind.CREDENTIAL_KIND_ADMIN_PAT,
        CredentialKind.CREDENTIAL_KIND_ADMIN_OAUTH)) {
      c.setCredentialKind(kind).setTenantId(target).setAdministrativeScope(scope);
      assertFalse(AdminQueryAccess.permits(c.build()));
      assertTrue(AdminQueryAccess.permits(c.setAdministrativeScope(
          scope.clone().addTenantIds(target)).build()));
      assertFalse(AdminQueryAccess.permits(c.setTenantId(UUID.randomUUID().toString()).build()));
      c.setAdministrativeScope(AdminScope.newBuilder().setKind(AdminScope.KindValue.KIND_PLATFORM));
      assertFalse(AdminQueryAccess.permits(c.build()));
      assertTrue(AdminQueryAccess.permits(c.clearTenantId().build()));
      assertFalse(AdminQueryAccess.permits(c.setCredentialKind(CredentialKind.CREDENTIAL_KIND_USER_PAT).build()));
    }
    assertFalse(AdminQueryAccess.permits(c.clearGrantId().clearGrantGeneration()
        .setCredentialKind(CredentialKind.CREDENTIAL_KIND_WEB_GLOBAL).build()));
  }
}
