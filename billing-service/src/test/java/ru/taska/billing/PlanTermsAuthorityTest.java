package ru.taska.billing;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Instant;
import java.util.*;
import org.junit.jupiter.api.Test;
import ru.taska.api.b2b.v1.*;
import ru.taska.security.tenant.*;

class PlanTermsAuthorityTest {
  @Test
  void exactPurposeScopeIssuerAndTenantAreRequiredAfterVerification() {
    UUID tenant = UUID.randomUUID();
    var valid =
        TrustedTenantContext.newBuilder()
            .setCredentialKind(CredentialKind.CREDENTIAL_KIND_SERVICE)
            .setIssuerService("billing-service")
            .setServiceIdentity("billing-service")
            .setServicePurpose("BILLING_PLAN_TERMS")
            .setAction("runTenantPlanTerms")
            .setTenantId(tenant.toString())
            .addScopes("billing:terms")
            .setExpiresAt(Instant.now().plusSeconds(30).toString());
    assertNotNull(
        RegistryTestContext.withClaims(
                valid.build(),
                PlanTermsAuthority.require(
                    "billing-service", "runTenantPlanTerms", "billing:terms", tenant))
            .block());
    for (var bad :
        List.of(
            valid.clone().setIssuerService("api-gateway"),
            valid.clone().setServiceIdentity("notification-service"),
            valid.clone().setServicePurpose("billing"),
            valid.clone().addScopes("write"),
            valid.clone().setTenantId(UUID.randomUUID().toString()),
            valid.clone().setActorUserId(UUID.randomUUID().toString()),
            valid.clone().setExpiresAt(Instant.now().minusSeconds(1).toString()),
            valid.clone().setCredentialKind(CredentialKind.CREDENTIAL_KIND_USER_PAT))) {
      assertThrows(
          Exception.class,
          () ->
              RegistryTestContext.withClaims(
                      bad.build(),
                      PlanTermsAuthority.require(
                          "billing-service", "runTenantPlanTerms", "billing:terms", tenant))
                  .block());
    }
  }
}
