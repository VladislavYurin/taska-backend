package ru.taska.security.tenant;

import java.util.UUID;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.CredentialKind;
import ru.taska.exception.*;

/** Only a signed export read from the coordinator may cross the domain boundary. */
public final class ExportReadAuthority {
  private ExportReadAuthority() {}

  public static Mono<UUID> tenant(String action) {
    return VerifiedTenantContext.current()
        .map(
            c -> {
              var claim = RpcContextBridge.details(c).getContext();
              if (claim.getCredentialKind() != CredentialKind.CREDENTIAL_KIND_SERVICE
                  || !"EXPORT_BUILD".equals(claim.getServicePurpose())
                  || !"tenant-service".equals(claim.getIssuerService())
                  || !"tenant-service".equals(claim.getServiceIdentity())
                  || !action.equals(claim.getAction())
                  || !c.scopes().contains("export:read")
                  || c.tenantId() == null)
                throw new DomainException(DomainStatus.PERMISSION_DENIED, "SCOPE_DENIED");
              return UUID.fromString(c.tenantId());
            });
  }
}
