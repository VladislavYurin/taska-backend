package ru.taska.security.tenant;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.capability.ManagedDomainReads;
import ru.taska.capability.TenantDecisionFacts;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.projectstorage.ProjectOwnerPolicy;
import ru.taska.projectstorage.ProjectQuotaOwner;
import ru.taska.projectstorage.TenantProjectStore;

class ProjectAggregateReadPolicyTest {
  final TenantDecisionFacts facts = mock(TenantDecisionFacts.class);
  final ManagedDomainReads reads = mock(ManagedDomainReads.class);
  final TenantProjectStore store = mock(TenantProjectStore.class);
  final ProjectOwnerPolicy policy =
      new ProjectOwnerPolicy(facts, reads, mock(RpcContextSecurity.class), store);

  VerifiedTenantContext context(String issuer, String action, Set<String> scopes) {
    var c =
        TrustedTenantContext.newBuilder()
            .setCredentialKind(CredentialKind.CREDENTIAL_KIND_WEB_TENANT)
            .setIssuerService(issuer)
            .setAudienceService("project-service")
            .setActorUserId(UUID.randomUUID().toString())
            .setTenantId(UUID.randomUUID().toString())
            .setAction(action)
            .addAllScopes(scopes)
            .build();
    return new VerifiedTenantContext(
        c.getActorUserId(),
        c.getTenantId(),
        UUID.randomUUID().toString(),
        action,
        scopes,
        RequestContext.newBuilder().setContext(c).build().toByteArray());
  }

  @Test
  void regularMemberCanReadOnlyRootAggregateAndRevocationIsRechecked() {
    when(facts.actor(any())).thenReturn(Mono.just(RpcActorFacts.newBuilder().build()));
    when(reads.actorMembership(any()))
        .thenReturn(
            Mono.just(
                MembershipValidationBatch.newBuilder()
                    .addItems(
                        MembershipValidation.newBuilder()
                            .setFound(true)
                            .setMembership(
                                MembershipSnapshot.newBuilder()
                                    .setRole(Membership.RoleValue.ROLE_MEMBER)
                                    .setState(Membership.StateValue.STATE_ACTIVE)))
                    .build()));
    var permitted = context("tenant-service", "projectQuotaInventory", Set.of("read"));
    policy.require(permitted, ProjectQuotaOwner.Use.INVENTORY, null, null).block();
    for (var c :
        new VerifiedTenantContext[] {
          context("api-gateway", "projectQuotaInventory", Set.of("read")),
          context("tenant-service", "projectQuotaOpen", Set.of("read")),
          context("tenant-service", "projectQuotaInventory", Set.of("read", "write"))
        })
      assertThatThrownBy(
              () -> policy.require(c, ProjectQuotaOwner.Use.INVENTORY, null, null).block())
          .isInstanceOf(DomainException.class);
    assertThatThrownBy(
            () -> policy.require(permitted, ProjectQuotaOwner.Use.OPEN, null, null).block())
        .isInstanceOf(DomainException.class);
    when(reads.actorMembership(any()))
        .thenReturn(
            Mono.error(new DomainException(DomainStatus.PERMISSION_DENIED, "MEMBERSHIP_INACTIVE")));
    assertThatThrownBy(
            () -> policy.require(permitted, ProjectQuotaOwner.Use.INVENTORY, null, null).block())
        .isInstanceOf(DomainException.class)
        .hasMessageContaining("MEMBERSHIP_INACTIVE");
    verifyNoInteractions(store);
  }
}
