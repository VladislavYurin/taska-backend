package ru.taska.issuebootstrap;

import static org.assertj.core.api.Assertions.*;

import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;
import ru.taska.api.b2b.v1.*;
import ru.taska.exception.DomainException;
import ru.taska.issuestorage.*;
import ru.taska.security.tenant.VerifiedTenantContext;

class TenantTaskQuotaAuthorityTest {
  final DefaultListableBeanFactory beans = new DefaultListableBeanFactory();
  final LifetimeTaskQuota.Authority authority =
      new TenantStorageConfiguration()
          .taskQuotaAuthority(
              beans.getBeanProvider(TenantIssueAccess.class),
              beans.getBeanProvider(IssueProjectCleanup.class));

  TrustedTenantContext.Builder claims() {
    return TrustedTenantContext.newBuilder()
        .setCredentialKind(CredentialKind.CREDENTIAL_KIND_SERVICE)
        .setTenantId(UUID.randomUUID().toString())
        .setIssuerService("tenant-service")
        .setAudienceService("issue-service")
        .setServiceIdentity("tenant-service")
        .setServicePurpose("billing")
        .setAction("getTenantTaskQuotaSummary")
        .addScopes("read");
  }

  VerifiedTenantContext verified(TrustedTenantContext.Builder b) {
    return ru.taska.security.tenant.IssueStorageTestContext.verified(b.build());
  }

  @Test
  void onlyPurposeBoundTenantServiceReadsAggregateWithoutProjectAuthority() {
    assertThat(
            authority
                .authorize(verified(claims()), LifetimeTaskQuota.Use.READ_TENANT, null)
                .block()
                .bypassBusinessRules())
        .isFalse();
    for (var c :
        new TrustedTenantContext.Builder[] {
          claims().setActorUserId(UUID.randomUUID().toString()),
          claims().setCredentialKind(CredentialKind.CREDENTIAL_KIND_WEB_TENANT),
          claims().setIssuerService("api-gateway"),
          claims().setServicePurpose("different"),
          claims().setServiceIdentity("project-service"),
          claims().setAction("getProjectTaskQuota"),
          claims().addScopes("write")
        })
      assertThatThrownBy(
              () ->
                  authority.authorize(verified(c), LifetimeTaskQuota.Use.READ_TENANT, null).block())
          .isInstanceOf(DomainException.class);
    assertThatThrownBy(
            () ->
                authority
                    .authorize(
                        verified(claims()), LifetimeTaskQuota.Use.READ_PROJECT, UUID.randomUUID())
                    .block())
        .isInstanceOf(DomainException.class);
  }
}
