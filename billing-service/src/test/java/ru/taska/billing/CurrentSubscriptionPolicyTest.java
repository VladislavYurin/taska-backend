package ru.taska.billing;

import static org.junit.jupiter.api.Assertions.*;

import java.util.UUID;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.billing.PlanChangeDependencies.Command;
import ru.taska.exception.DomainException;
import ru.taska.security.tenant.RegistryTestContext;
import ru.taska.security.tenant.VerifiedTenantContext;

class CurrentSubscriptionPolicyTest {
  final String tenant = UUID.randomUUID().toString();
  final String owner = UUID.randomUUID().toString();

  TrustedTenantContext actor(String action) {
    return TrustedTenantContext.newBuilder()
        .setCredentialKind(CredentialKind.CREDENTIAL_KIND_WEB_TENANT)
        .setTenantId(tenant)
        .setActorUserId(owner)
        .setActorGeneration("2")
        .setSessionId(UUID.randomUUID().toString())
        .setMembershipGeneration("7")
        .setAction(action)
        .addScopes("read")
        .addScopes("write")
        .build();
  }

  TenantPaymentState.Builder state() {
    return TenantPaymentState.newBuilder()
        .setTenantId(tenant)
        .setOwnerId(owner)
        .setOwnerVersion("3")
        .setOwnershipTransferPending(false)
        .setRestrictionVersion("1")
        .setLifecycle(Tenant.LifecycleValue.LIFECYCLE_ACTIVE)
        .addIndependentRestrictions(RestrictionCode.RESTRICTION_CODE_PAYMENT_EXPIRED);
  }

  PlanChangeDependencies.Grant read(
      TrustedTenantContext c, Command command, Mono<TenantPaymentState> snapshot) {
    var policy = new BillingConfiguration().subscriptionPlanPolicy(t -> snapshot);
    return RegistryTestContext.withClaims(
            c, VerifiedTenantContext.current().flatMap(v -> policy.require(v, command)))
        .block();
  }

  @Test
  void recoveryKeepsTheExistingOwnerAndVersion() {
    var expected = new PlanChangeDependencies.Grant(UUID.fromString(owner), 3);
    var root = Mono.just(state().build());
    assertEquals(expected, read(actor("changeSubscriptionPlan"), Command.CHANGE, root));
    assertEquals(expected, read(actor("changeSubscriptionPlan"), Command.REPLAY, root));
    assertEquals(expected, read(actor("createInvoice"), Command.ISSUE_PLAN_INVOICE, root));
    assertEquals(expected, read(actor("cancelSubscriptionRenewal"), Command.CANCEL_RENEWAL, root));
    assertEquals(expected, read(actor("resumeSubscriptionRenewal"), Command.RESUME_RENEWAL, root));
    assertThrows(
        DomainException.class,
        () -> read(actor("cancelSubscriptionRenewal"), Command.CHANGE, root));
    assertThrows(
        DomainException.class,
        () -> read(actor("recoverFreePlanChange"), Command.RECOVER_FREE, root));
  }

  @Test
  void aStaleUserCannotWriteAfterTransferAndAnOlderRootNeverGrantsAuthority() {
    var c = actor("changeSubscriptionPlan");
    for (var snapshot :
        java.util.List.of(
            state().setOwnerId(UUID.randomUUID().toString()),
            state().clearOwnerVersion(),
            state().clearOwnershipTransferPending(),
            state().setOwnershipTransferPending(true),
            state().setTenantId(UUID.randomUUID().toString()),
            state().setLifecycle(Tenant.LifecycleValue.LIFECYCLE_DELETING),
            state().setOwnerVersion("03"),
            state()
                .addIndependentRestrictions(
                    RestrictionCode.RESTRICTION_CODE_PENDING_FIRST_PAYMENT))) {
      assertThrows(
          DomainException.class, () -> read(c, Command.CHANGE, Mono.just(snapshot.build())));
    }
    assertThrows(DomainException.class, () -> read(c, Command.CHANGE, Mono.empty()));
    assertThrows(
        DomainException.class,
        () -> read(c, Command.CHANGE, Mono.error(new IllegalStateException())));
  }

  @Test
  void aScopedAdminNeedsAnExactModifyGrantAndCannotCreateConsent() {
    String session = UUID.randomUUID().toString();
    var c =
        actor("changeSubscriptionPlan").toBuilder()
            .setActorUserId(UUID.randomUUID().toString())
            .setCredentialId(session)
            .setSessionId(session)
            .clearMembershipGeneration()
            .setAdministrativeScope(
                AdminScope.newBuilder()
                    .setKind(AdminScope.KindValue.KIND_TENANT_SET)
                    .addTenantIds(tenant))
            .setAdministrativeLevel(AdminGrant.LevelValue.LEVEL_MODIFY);
    assertEquals(
        owner, read(c.build(), Command.CHANGE, Mono.just(state().build())).owner().toString());
    assertThrows(
        DomainException.class,
        () ->
            read(
                c.setAdministrativeLevel(AdminGrant.LevelValue.LEVEL_READ).build(),
                Command.CHANGE,
                Mono.just(state().build())));
  }

  @Test
  void closedAutopayNeverConfusesWithdrawalWithNewConsent() {
    var policy = new AutopayConfiguration.ClosedPolicy(t -> Mono.just(state().build()));
    for (var use : AutopayDependencies.Use.values()) {
      var result =
          RegistryTestContext.withClaims(
              actor("setAutopayConsent"),
              VerifiedTenantContext.current().flatMap(v -> policy.require(v, use, null)));
      if (use == AutopayDependencies.Use.REVOKE || use == AutopayDependencies.Use.REPLAY) {
        var grant = result.block();
        assertFalse(grant.admissionAllowed());
        assertNull(grant.method());
        assertNull(grant.termsVersion());
      } else assertThrows(DomainException.class, result::block);
    }
  }
}
