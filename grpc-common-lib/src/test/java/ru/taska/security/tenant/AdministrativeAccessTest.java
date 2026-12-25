package ru.taska.security.tenant;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import ru.taska.api.b2b.v1.AdminGrant;
import ru.taska.api.b2b.v1.AdminScope;
import ru.taska.api.b2b.v1.CredentialKind;
import ru.taska.api.b2b.v1.TrustedTenantContext;

class AdministrativeAccessTest {
  @Test
  void billingActionsResolveToTheExactReadOrMutation() {
    for (String action : java.util.List.of("listSubscriptionPeriods", "changeSubscriptionPlan",
        "cancelSubscriptionRenewal", "resumeSubscriptionRenewal", "setAutopayConsent",
        "getInvoice", "listInvoices", "createInvoice", "getEntitlement")) {
      boolean write = !(action.startsWith("get") || action.startsWith("list"));
      String rpc = "ru.taska.b2b.v1.BillingService/" + Character.toUpperCase(action.charAt(0))
          + action.substring(1);
      assertTrue(AdministrativeAccess.nativeResource(rpc, action, write));
      assertEquals(write, AdministrativeAccess.nativeWrite(rpc));
      assertEquals(!write, AdministrativeAccess.readOnlyTarget(action));
      assertFalse(AdministrativeAccess.nativeResource(rpc, "otherAction", write));
    }
  }

  @Test
  void exportAndQuotaReadsRemainReadOnlyAlongsideBillingHistory() {
    for (String action : java.util.List.of("getTenantQuotas", "getTenantExport", "downloadTenantExport",
        "listSubscriptionPeriods", "listInvoices", "getInvoice", "downloadInvoiceDocument")) {
      assertTrue(AdministrativeAccess.readOnlyTarget(action), action);
    }
    assertFalse(AdministrativeAccess.readOnlyTarget("createTenantExport"));
    assertFalse(AdministrativeAccess.readOnlyTarget("createInvoice"));
  }

  @Test
  void selfLeaveRequiresTheExactWriteRoute() {
    String rpc = "ru.taska.b2b.v1.TenantService/LeaveTenant";
    assertTrue(AdministrativeAccess.nativeResource(rpc, "leaveTenant", true));
    assertTrue(AdministrativeAccess.nativeWrite(rpc));
    assertFalse(AdministrativeAccess.readOnlyTarget("leaveTenant"));
    assertFalse(AdministrativeAccess.nativeResource(rpc, "removeTenantMember", true));
  }

  @Test
  void checkoutReadAndWriteAreNeverAdministrativeResources() {
    var member = TrustedTenantContext.newBuilder()
        .setCredentialKind(CredentialKind.CREDENTIAL_KIND_WEB_TENANT)
        .setSessionId(UUID.randomUUID().toString()).setMembershipGeneration("2").build();
    for (var action : java.util.List.of("getCheckout", "createCheckout")) {
      boolean write = "createCheckout".equals(action);
      assertEquals(!write, AdministrativeAccess.readOnlyTarget(action));
      assertFalse(AdministrativeAccess.nativeResource("ru.taska.b2b.v1.BillingService/"
          + (write ? "CreateCheckout" : "GetCheckout"), action, write));
      assertFalse(AdministrativeAccess.rejectsCheckoutTarget(action, member));
      for (var kind : CredentialKind.values()) {
        if (kind == CredentialKind.UNRECOGNIZED
            || kind == CredentialKind.CREDENTIAL_KIND_WEB_TENANT) continue;
        assertTrue(AdministrativeAccess.rejectsCheckoutTarget(
            action, member.toBuilder().setCredentialKind(kind).build()), kind.name());
      }
      assertTrue(AdministrativeAccess.rejectsCheckoutTarget(action,
          member.toBuilder().setAdministrativeLevel(AdminGrant.LevelValue.LEVEL_MODIFY).build()));
    }
  }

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
