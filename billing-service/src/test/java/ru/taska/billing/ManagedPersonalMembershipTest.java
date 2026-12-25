package ru.taska.billing;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.spy;

import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.AdminGrant;
import ru.taska.api.b2b.v1.AdminScope;
import ru.taska.api.b2b.v1.CredentialKind;
import ru.taska.api.b2b.v1.Membership;
import ru.taska.api.b2b.v1.MembershipSnapshot;
import ru.taska.api.b2b.v1.MembershipValidation;
import ru.taska.api.b2b.v1.MembershipValidationBatch;
import ru.taska.api.b2b.v1.TrustedTenantContext;
import ru.taska.capability.ManagedDomainReads;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.security.tenant.RegistryTestContext;
import ru.taska.security.tenant.VerifiedTenantContext;

class ManagedPersonalMembershipTest {
  final String tenant = UUID.randomUUID().toString(), actor = UUID.randomUUID().toString();
  final ManagedDomainReads reads = spy(new ManagedDomainReads(null, null, Map.of()));

  TrustedTenantContext selected() {
    String session = UUID.randomUUID().toString();
    return TrustedTenantContext.newBuilder().setTenantId(tenant).setActorUserId(actor)
        .setCredentialKind(CredentialKind.CREDENTIAL_KIND_WEB_TENANT)
        .setSessionId(session).setCredentialId(session).addScopes("read")
        .setAdministrativeScope(AdminScope.newBuilder().setKind(AdminScope.KindValue.KIND_TENANT_SET)
            .addTenantIds(tenant))
        .setAdministrativeLevel(AdminGrant.LevelValue.LEVEL_READ).build();
  }

  MembershipValidationBatch row(Membership.StateValue state) {
    return MembershipValidationBatch.newBuilder().setTenantId(tenant)
        .addItems(MembershipValidation.newBuilder().setUserId(actor).setFound(true)
            .setMembership(MembershipSnapshot.newBuilder().setTenantId(tenant).setUserId(actor)
                .setVersion("7").setState(state))).build();
  }

  MembershipValidationBatch get(TrustedTenantContext c) {
    return RegistryTestContext.withClaims(c, VerifiedTenantContext.current()
        .flatMap(reads::actorMembershipForSelectedWebRead)).block();
  }

  @Test
  void selectedWebUsesCurrentMembershipWithoutInventingItsGeneration() {
    var active = row(Membership.StateValue.STATE_ACTIVE);
    doReturn(Mono.just(active)).when(reads).memberships(any(), any());
    assertEquals(active, get(selected()));
    var ordinary = selected().toBuilder().clearAdministrativeScope().clearAdministrativeLevel()
        .setMembershipGeneration("6").build();
    var error = assertThrows(DomainException.class, () -> get(ordinary));
    assertInstanceOf(ManagedDomainReads.MembershipRequiredException.class, error);
    assertEquals(Map.of(), error.getDetails());
  }

  @Test
  void missingSuspendedAndRemovedMembershipHaveTypedFailureWithoutChangingLegacyDetails() {
    for (var value : new MembershipValidationBatch[] {
        row(Membership.StateValue.STATE_SUSPENDED), row(Membership.StateValue.STATE_REMOVED),
        MembershipValidationBatch.newBuilder().setTenantId(tenant)
            .addItems(MembershipValidation.newBuilder().setUserId(actor).setFound(false)).build()}) {
      doReturn(Mono.just(value)).when(reads).memberships(any(), any());
      var error = assertThrows(DomainException.class, () -> get(selected()));
      assertEquals(DomainStatus.PERMISSION_DENIED, error.getStatus());
      assertInstanceOf(ManagedDomainReads.MembershipRequiredException.class, error);
      assertEquals(Map.of(), error.getDetails());
    }
  }

  @Test
  void primaryOutageDoesNotBecomeMembershipDenial() {
    doReturn(Mono.error(new DomainException(DomainStatus.UNAVAILABLE, "Primary unavailable")))
        .when(reads).memberships(any(), any());
    assertEquals(DomainStatus.UNAVAILABLE,
        assertThrows(DomainException.class, () -> get(selected())).getStatus());
  }
}
