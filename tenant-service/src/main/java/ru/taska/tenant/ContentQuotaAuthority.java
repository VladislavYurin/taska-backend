package ru.taska.tenant;

import java.util.Set;
import java.util.UUID;
import ru.taska.api.b2b.v1.CredentialKind;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.security.tenant.RpcContextBridge;
import ru.taska.security.tenant.VerifiedTenantContext;

/** Additional application restriction on an already verified current managed service call. */
final class ContentQuotaAuthority {
  private ContentQuotaAuthority() {}

  static void check(VerifiedTenantContext c, UUID tenant) {
    var claims = RpcContextBridge.details(c).getContext();
    if (!tenant.toString().equals(c.tenantId())
        || c.actorId() != null
        || !"getContentStorageQuota".equals(c.action())
        || !c.scopes().equals(Set.of("read"))
        || claims.getCredentialKind() != CredentialKind.CREDENTIAL_KIND_SERVICE
        || !"issue-service".equals(claims.getIssuerService())
        || !"tenant-service".equals(claims.getAudienceService())
        || !"issue-service".equals(claims.getServiceIdentity())
        || !"billing".equals(claims.getServicePurpose()))
      throw new DomainException(DomainStatus.PERMISSION_DENIED, "SCOPE_DENIED");
  }
}
