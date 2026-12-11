package ru.taska.security.tenant;

import static org.junit.jupiter.api.Assertions.*;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import ru.taska.api.b2b.v1.*;

class AdministrativeAccessTest {
  @Test
  void selectedScopeMustMatchTheOnlyTenantAndCannotMixMembershipOrGrant() {
    String tenant = UUID.randomUUID().toString(), session = UUID.randomUUID().toString();
    var claims = TrustedTenantContext.newBuilder().setActorUserId(UUID.randomUUID().toString())
        .setTenantId(tenant).setSessionId(session).setCredentialId(session)
        .setCredentialKind(CredentialKind.CREDENTIAL_KIND_WEB_TENANT).addScopes("read")
        .setAdministrativeLevel(AdminGrant.LevelValue.LEVEL_MODIFY)
        .setAdministrativeScope(AdminScope.newBuilder().setKind(AdminScope.KindValue.KIND_TENANT_SET)
            .addTenantIds(tenant)).build();
    assertTrue(AdministrativeAccess.selectedWeb(claims)); // Delegation may narrow to read.
    assertFalse(AdministrativeAccess.selectedWeb(claims.toBuilder()
        .setTenantId(UUID.randomUUID().toString()).build()));
    assertFalse(AdministrativeAccess.selectedWeb(claims.toBuilder()
        .setAdministrativeScope(claims.getAdministrativeScope().toBuilder()
            .addTenantIds(UUID.randomUUID().toString())).build()));
    assertFalse(AdministrativeAccess.selectedWeb(claims.toBuilder().setMembershipGeneration("1").build()));
    assertFalse(AdministrativeAccess.selectedWeb(claims.toBuilder().setGrantId(UUID.randomUUID().toString()).build()));
    assertFalse(AdministrativeAccess.selectedWeb(claims.toBuilder()
        .setAdministrativeLevel(AdminGrant.LevelValue.LEVEL_READ).addScopes("write").build()));
  }
}
