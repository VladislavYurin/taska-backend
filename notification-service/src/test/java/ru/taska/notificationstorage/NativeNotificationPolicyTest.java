package ru.taska.notificationstorage;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import io.grpc.Status;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.CredentialKind;
import ru.taska.api.b2b.v1.Membership;
import ru.taska.api.b2b.v1.MembershipSnapshot;
import ru.taska.api.b2b.v1.MembershipValidation;
import ru.taska.api.b2b.v1.MembershipValidationBatch;
import ru.taska.api.b2b.v1.RpcActorFacts;
import ru.taska.api.b2b.v1.Tenant;
import ru.taska.capability.ManagedDomainReads;
import ru.taska.capability.TenantDecisionFacts;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.security.tenant.NotificationTestContext;

class NativeNotificationPolicyTest {
  private final TenantDecisionFacts facts = mock(TenantDecisionFacts.class);
  private final ManagedDomainReads reads = mock(ManagedDomainReads.class);
  private final NativeNotificationPolicy policy = new NativeNotificationPolicy(facts, reads);
  private final UUID user = UUID.randomUUID(), tenant = UUID.randomUUID();

  @Test
  void globalBindingAcceptsBothCurrentFullWebSessionKindsWithoutSelectingCompanyPreferences() {
    when(facts.actor(any()))
        .thenReturn(
            Mono.just(
                RpcActorFacts.newBuilder()
                    .setExpiresAt(Instant.now().plusSeconds(30).toString())
                    .build()));
    var global =
        NotificationTestContext.web(
                null,
                user,
                CredentialKind.CREDENTIAL_KIND_WEB_GLOBAL,
                Set.of("account:write"),
                policy.self(user, "write", false))
            .block();
    var selected =
        NotificationTestContext.web(
                tenant,
                user,
                CredentialKind.CREDENTIAL_KIND_WEB_TENANT,
                Set.of("write"),
                policy.self(user, "write", false))
            .block();
    assertEquals(user, global.user());
    assertEquals(user, selected.user());
    assertNull(global.tenant());
    assertNull(selected.tenant());
    verifyNoInteractions(reads);
  }

  @Test
  void globalBindingRejectsNonWebCredentialsAndWrongScopeFamilyBeforePrimaryReads() {
    assertThrows(
        DomainException.class,
        () ->
            NotificationTestContext.web(
                    tenant,
                    user,
                    CredentialKind.CREDENTIAL_KIND_USER_PAT,
                    Set.of("write"),
                    policy.self(user, "write", false))
                .block());
    assertThrows(
        DomainException.class,
        () ->
            NotificationTestContext.web(
                    null,
                    user,
                    CredentialKind.CREDENTIAL_KIND_WEB_GLOBAL,
                    Set.of("write"),
                    policy.self(user, "write", false))
                .block());
    assertThrows(
        DomainException.class,
        () ->
            NotificationTestContext.web(
                    tenant,
                    user,
                    CredentialKind.CREDENTIAL_KIND_WEB_TENANT,
                    Set.of("account:write"),
                    policy.self(user, "write", false))
                .block());
    verifyNoInteractions(facts, reads);
  }

  @Test
  void personalNotificationReadsAndWritesExposeOnlyTheConfirmedMembershipReason() {
    when(facts.actor(any())).thenReturn(Mono.just(RpcActorFacts.newBuilder()
        .setExpiresAt(Instant.now().plusSeconds(30).toString()).build()));
    when(reads.actorMembershipForSelectedWebOperation(any(), any()))
        .thenReturn(Mono.error(new ManagedDomainReads.MembershipRequiredException()));
    for (String scope : List.of("read", "write")) {
      var error = assertThrows(DomainException.class, () -> NotificationTestContext.web(
          tenant, user, CredentialKind.CREDENTIAL_KIND_WEB_TENANT, Set.of(scope),
          policy.self(user, scope, true)).block());
      assertEquals(DomainStatus.PERMISSION_DENIED, error.getStatus());
      assertEquals(Map.of("code", "MEMBERSHIP_INACTIVE"), error.getDetails());
    }
  }

  @Test
  void primaryOutageAndOtherDenialsAreNotReportedAsMissingMembership() {
    when(facts.actor(any())).thenReturn(Mono.just(RpcActorFacts.newBuilder()
        .setExpiresAt(Instant.now().plusSeconds(30).toString()).build()));
    for (var failure : List.of(new DomainException(DomainStatus.UNAVAILABLE, "Primary unavailable"),
        new DomainException(DomainStatus.PERMISSION_DENIED, "RPC authority denied"))) {
      when(reads.actorMembershipForSelectedWebOperation(any(), any())).thenReturn(Mono.error(failure));
      var error = assertThrows(DomainException.class, () -> NotificationTestContext.web(
          tenant, user, CredentialKind.CREDENTIAL_KIND_WEB_TENANT, Set.of("read"),
          policy.self(user, "read", true)).block());
      assertSame(failure, error);
    }
  }

  @Test
  void projectCompanyFallbackIsDistinctFromConfirmedRevocation() {
    var active = ownerMembership();
    var removed = active.toBuilder()
        .setItems(0, active.getItems(0).toBuilder().setFound(false).clearMembership())
        .build();
    when(reads.memberships(tenant, List.of(user))).thenReturn(
        Mono.just(active),
        Mono.just(active.toBuilder().setTenantName("Example Company").build()),
        Mono.error(Status.UNAVAILABLE.asRuntimeException()),
        Mono.error(Status.DEADLINE_EXCEEDED.asRuntimeException()),
        Mono.empty(),
        Mono.error(Status.NOT_FOUND.asRuntimeException()),
        Mono.just(removed));
    assertEquals("", policy.projectMailCompany(tenant, user).block());
    assertEquals("Example Company", policy.projectMailCompany(tenant, user).block());
    assertEquals("", policy.projectMailCompany(tenant, user).block());
    assertEquals("", policy.projectMailCompany(tenant, user).block());
    assertEquals("", policy.projectMailCompany(tenant, user).block());
    assertNull(policy.projectMailCompany(tenant, user).block());
    assertNull(policy.projectMailCompany(tenant, user).block());
  }

  @Test
  void billingOwnerCheckPreservesOldResponsesAndTemporaryErrors() {
    when(reads.memberships(tenant, List.of(user))).thenReturn(Mono.just(ownerMembership()),
        Mono.error(Status.UNAVAILABLE.asRuntimeException()));
    assertEquals("", policy.ownerCompany(tenant, user).block());
    assertThrows(DomainException.class, () -> policy.ownerCompany(tenant, user).block());
  }

  private MembershipValidationBatch ownerMembership() {
    return MembershipValidationBatch.newBuilder()
        .setTenantId(tenant.toString())
        .setTenantLifecycle(Tenant.LifecycleValue.LIFECYCLE_ACTIVE)
        .addItems(MembershipValidation.newBuilder().setUserId(user.toString()).setFound(true)
            .setMembership(MembershipSnapshot.newBuilder().setIsOwner(true)
                .setState(Membership.StateValue.STATE_ACTIVE)))
        .build();
  }
}
