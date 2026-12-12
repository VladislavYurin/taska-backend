package ru.taska.billing;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.capability.ManagedDomainReads;
import ru.taska.security.tenant.*;

class PlanTermsSubscriptionReadAuthorityTest {
  final RpcContextSecurity guard = mock(RpcContextSecurity.class);
  final ManagedDomainReads reads = mock(ManagedDomainReads.class);
  final SubscriptionDependencies.FinancialReadAuthority authority;

  PlanTermsSubscriptionReadAuthorityTest() {
    var beans = new DefaultListableBeanFactory();
    beans.registerSingleton("security", guard);
    beans.registerSingleton("trust", mock(ManagedRpcTrust.class));
    beans.registerSingleton("reads", reads);
    authority =
        new BillingConfiguration()
            .subscriptionReadAuthority(
                beans.getBeanProvider(RpcContextSecurity.class),
                beans.getBeanProvider(ManagedRpcTrust.class),
                beans.getBeanProvider(ManagedDomainReads.class));
    when(guard.authorize(any(), any(), any())).thenAnswer(i -> VerifiedTenantContext.current());
  }

  TrustedTenantContext.Builder claims() {
    return TrustedTenantContext.newBuilder()
        .setCredentialKind(CredentialKind.CREDENTIAL_KIND_WEB_TENANT)
        .setActorUserId(UUID.randomUUID().toString())
        .setTenantId(UUID.randomUUID().toString())
        .setAction("getSubscription")
        .addScopes("read");
  }

  boolean allowed(TrustedTenantContext.Builder c) {
    return RegistryTestContext.withClaims(
            c.build(), VerifiedTenantContext.current().flatMap(authority::allowed))
        .block();
  }

  @Test
  void ownerReadRequiresPrimaryOwnerAndDoesNotEnableOtherFinancialActions() {
    when(reads.actorMembership(any()))
        .thenReturn(
            Mono.just(
                MembershipValidationBatch.newBuilder()
                    .addItems(
                        MembershipValidation.newBuilder()
                            .setFound(true)
                            .setMembership(MembershipSnapshot.newBuilder().setIsOwner(false)))
                    .build()));
    assertFalse(allowed(claims()));
    when(reads.actorMembership(any()))
        .thenReturn(
            Mono.just(
                MembershipValidationBatch.newBuilder()
                    .addItems(
                        MembershipValidation.newBuilder()
                            .setFound(true)
                            .setMembership(MembershipSnapshot.newBuilder().setIsOwner(true)))
                    .build()));
    assertTrue(allowed(claims()));
    for (String action :
        java.util.List.of(
            "listSubscriptionPeriods",
            "changeSubscriptionPlan",
            "cancelSubscriptionRenewal",
            "resumeSubscriptionRenewal",
            "setAutopayConsent",
            "getBillingProfile",
            "putBillingProfile",
            "createCheckout",
            "getCheckout",
            "getInvoice",
            "listInvoices",
            "createInvoice")) {
      boolean mutation = !(action.startsWith("get") || action.startsWith("list"));
      assertTrue(allowed(claims().addScopes("write").setAction(action)));
      var suffix = Character.toUpperCase(action.charAt(0)) + action.substring(1);
      verify(guard).authorize(
          any(),
          eq("ru.taska.b2b.v1.BillingService/" + suffix),
          eq(new RpcContextSecurity.Policy(true, mutation)));
    }
    clearInvocations(guard, reads);
    assertThrows(Exception.class, () -> allowed(claims().setAction("reconcilePaymentAttempt")));
    verifyNoInteractions(guard, reads);
  }

  @Test
  void primaryDenialAndOutageNeverBecomeOwnerAllow() {
    when(guard.authorize(any(), any(), any()))
        .thenReturn(Mono.error(io.grpc.Status.PERMISSION_DENIED.asRuntimeException()));
    assertThrows(Exception.class, () -> allowed(claims()));
    verifyNoInteractions(reads);
  }
}
