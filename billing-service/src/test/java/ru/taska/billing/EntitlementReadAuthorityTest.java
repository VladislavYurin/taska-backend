package ru.taska.billing;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.capability.ManagedDomainReads;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.security.tenant.*;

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
  void deniedRpcDoesNotReadMembership() {
    when(security.authorize(any(), any(), any()))
        .thenReturn(Mono.error(new DomainException(DomainStatus.PERMISSION_DENIED, "RPC_DENIED")));
    assertThatThrownBy(() -> allowed(claims()))
        .isInstanceOf(DomainException.class)
        .hasMessageContaining("RPC_DENIED");
    verifyNoInteractions(reads);
  }
}
