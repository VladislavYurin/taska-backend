package ru.taska.billing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.AdminGrant;
import ru.taska.api.b2b.v1.AdminScope;
import ru.taska.api.b2b.v1.CredentialKind;
import ru.taska.api.b2b.v1.MembershipValidationBatch;
import ru.taska.api.b2b.v1.TrustedTenantContext;
import ru.taska.capability.ManagedDomainReads;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.security.tenant.ManagedRpcTrust;
import ru.taska.security.tenant.RegistryTestContext;
import ru.taska.security.tenant.RpcContextSecurity;
import ru.taska.security.tenant.VerifiedTenantContext;

class EntitlementReadAuthorityTest {
  final RpcContextSecurity security = mock(RpcContextSecurity.class);
  final ManagedDomainReads reads = mock(ManagedDomainReads.class);
  final EntitlementStore.ReadAuthority authority;

  EntitlementReadAuthorityTest() {
    var beans = new DefaultListableBeanFactory();
    beans.registerSingleton("security", security);
    beans.registerSingleton("trust", mock(ManagedRpcTrust.class));
    beans.registerSingleton("reads", reads);
    authority =
        new BillingConfiguration()
            .entitlementReadAuthority(
                beans.getBeanProvider(RpcContextSecurity.class),
                beans.getBeanProvider(ManagedRpcTrust.class),
                beans.getBeanProvider(ManagedDomainReads.class));
    when(security.authorize(any(), any(), any())).thenAnswer(i -> VerifiedTenantContext.current());
    when(reads.actorMembershipForSelectedWebRead(any()))
        .thenReturn(Mono.just(MembershipValidationBatch.getDefaultInstance()));
  }

  TrustedTenantContext.Builder claims() {
    return TrustedTenantContext.newBuilder()
        .setCredentialKind(CredentialKind.CREDENTIAL_KIND_WEB_TENANT)
        .setActorUserId(UUID.randomUUID().toString())
        .setTenantId(UUID.randomUUID().toString())
        .setAction("getEntitlement")
        .addScopes("read");
  }

  boolean allowed(TrustedTenantContext.Builder c) {
    return RegistryTestContext.withClaims(
            c.build(), VerifiedTenantContext.current().flatMap(authority::allowed))
        .block();
  }

  @Test
  void memberReadRequiresCurrentMembershipAndDoesNotGrantOtherActions() {
    assertThat(allowed(claims())).isTrue();
    assertThat(allowed(claims().setAction("getEntitlementSnapshot"))).isFalse();
    assertThat(allowed(claims().clearScopes().addScopes("write"))).isFalse();
    assertThat(allowed(claims().setCredentialKind(CredentialKind.CREDENTIAL_KIND_WEB_GLOBAL)))
        .isFalse();
    when(reads.actorMembershipForSelectedWebRead(any()))
        .thenReturn(
            Mono.error(new DomainException(DomainStatus.PERMISSION_DENIED, "MEMBERSHIP_INACTIVE")));
    assertThatThrownBy(() -> allowed(claims()))
        .isInstanceOf(DomainException.class)
        .hasMessageContaining("MEMBERSHIP_INACTIVE");
  }

  @Test
  void selectedAdministratorReadsEntitlementWithoutMembershipButNotOtherActions() {
    var session = UUID.randomUUID().toString();
    var c = claims().setSessionId(session).setCredentialId(session)
        .setAdministrativeLevel(AdminGrant.LevelValue.LEVEL_READ);
    c.setAdministrativeScope(AdminScope.newBuilder().setKind(AdminScope.KindValue.KIND_TENANT_SET)
        .addTenantIds(c.getTenantId()));
    assertThat(allowed(c)).isTrue();
    assertThat(allowed(c.clone().setAction("listInvoices"))).isFalse();
    assertThat(allowed(c.clone().clearScopes().addScopes("write"))).isFalse();
    verifyNoInteractions(reads);
  }

  @Test
  void selectedAdministratorStillRequiresPrimaryRpcAuthority() {
    var session = UUID.randomUUID().toString();
    var c = claims().setSessionId(session).setCredentialId(session)
        .setAdministrativeLevel(AdminGrant.LevelValue.LEVEL_READ);
    c.setAdministrativeScope(AdminScope.newBuilder().setKind(AdminScope.KindValue.KIND_TENANT_SET)
        .addTenantIds(c.getTenantId()));
    when(security.authorize(any(), any(), any()))
        .thenReturn(Mono.error(new DomainException(DomainStatus.PERMISSION_DENIED, "RPC_DENIED")));
    assertThatThrownBy(() -> allowed(c)).isInstanceOf(DomainException.class)
        .hasMessageContaining("RPC_DENIED");
    verifyNoInteractions(reads);
  }

  @Test
  void deniedRpcDoesNotReadMembership() {
    when(security.authorize(any(), any(), any()))
        .thenReturn(Mono.error(new DomainException(DomainStatus.PERMISSION_DENIED, "RPC_DENIED")));
    assertThatThrownBy(() -> allowed(claims()))
        .isInstanceOf(DomainException.class)
        .hasMessageContaining("RPC_DENIED");
    verifyNoInteractions(reads);
  }
}
