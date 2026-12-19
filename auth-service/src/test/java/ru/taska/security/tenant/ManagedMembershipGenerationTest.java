package ru.taska.security.tenant;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.spy;

import java.util.List;
import java.util.Map;
import java.util.Set;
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
import ru.taska.api.b2b.v1.RequestContext;
import ru.taska.api.b2b.v1.TrustedTenantContext;
import ru.taska.capability.ManagedDomainReads;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;

class ManagedMembershipGenerationTest {
  @Test
  void selectedWebUsesCurrentMembershipAndOrdinaryWebRequiresMatchingGeneration() {
    var actor = UUID.randomUUID();
    var tenant = UUID.randomUUID();
    var session = UUID.randomUUID().toString();
    var membership = MembershipSnapshot.newBuilder()
        .setTenantId(tenant.toString())
        .setUserId(actor.toString())
        .setVersion("3")
        .setState(Membership.StateValue.STATE_ACTIVE);
    var batch = MembershipValidationBatch.newBuilder()
        .addItems(MembershipValidation.newBuilder().setFound(true).setMembership(membership))
        .build();
    var reads = spy(new ManagedDomainReads(null, null, Map.of()));
    doReturn(Mono.just(batch)).when(reads).memberships(tenant, List.of(actor));
    var ordinary = TrustedTenantContext.newBuilder()
        .setCredentialKind(CredentialKind.CREDENTIAL_KIND_WEB_TENANT)
        .setActorUserId(actor.toString())
        .setTenantId(tenant.toString())
        .setCredentialId(session)
        .setSessionId(session)
        .addScopes("write")
        .setMembershipGeneration("2");
    var stale = context(ordinary.build());
    assertEquals(DomainStatus.PERMISSION_DENIED,
        assertThrows(DomainException.class,
            () -> reads.actorMembershipForSelectedWebOperation(stale, "write").block())
            .getStatus());
    assertSame(batch, reads.actorMembershipForSelectedWebOperation(
        context(ordinary.setMembershipGeneration("3").build()), "write").block());

    var selected = ordinary.clearMembershipGeneration()
        .setAdministrativeScope(AdminScope.newBuilder().setKind(AdminScope.KindValue.KIND_TENANT_SET)
            .addTenantIds(tenant.toString()))
        .setAdministrativeLevel(AdminGrant.LevelValue.LEVEL_MODIFY)
        .build();
    assertSame(batch, reads.actorMembershipForSelectedWebOperation(context(selected), "write").block());
    assertThrows(DomainException.class,
        () -> reads.actorMembershipForSelectedWebOperation(context(selected), "read").block());
    assertThrows(DomainException.class, () -> reads.actorMembershipForSelectedWebOperation(
        context(selected.toBuilder().setMembershipGeneration("2").build()), "write").block());
  }

  private static VerifiedTenantContext context(TrustedTenantContext claims) {
    var request = RequestContext.newBuilder().setContext(claims).build();
    return new VerifiedTenantContext(claims.getActorUserId(), claims.getTenantId(),
        "owned-test", "owned-test", Set.copyOf(claims.getScopesList()), request.toByteArray());
  }
}
