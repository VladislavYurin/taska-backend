package ru.taska.security.tenant;

import java.util.*;
import ru.taska.api.b2b.v1.*;

/** Projection is always narrower than the live grant checked by auth primary. */
public final class AdminIntegrationAccess {
  private AdminIntegrationAccess() {}

  public static boolean integration(TrustedTenantContext c) {
    return c.getCredentialKind() == CredentialKind.CREDENTIAL_KIND_ADMIN_PAT
        || c.getCredentialKind() == CredentialKind.CREDENTIAL_KIND_ADMIN_OAUTH;
  }

  public static boolean accounts(TrustedTenantContext c) {
    return integration(c)
        && !c.hasTenantId()
        && c.getManageGlobalAccounts()
        && c.getAdministrativeLevel() == AdminGrant.LevelValue.LEVEL_MODIFY
        && c.getAdministrativeScope().getKind() == AdminScope.KindValue.KIND_PLATFORM
        && c.getAdministrativeScope().getTenantIdsCount() == 0
        && c.getScopesList().contains("accounts:manage");
  }

  public static boolean tenant(TrustedTenantContext c) {
    return integration(c)
        && c.hasTenantId()
        && !c.hasSessionId()
        && !c.hasMembershipGeneration()
        && c.hasGrantId()
        && c.hasGrantGeneration()
        && c.hasCredentialId()
        && !c.getManageGlobalAccounts()
        && c.getAdministrativeScope().getKind() == AdminScope.KindValue.KIND_TENANT_SET
        && c.getAdministrativeScope().getTenantIdsList().equals(List.of(c.getTenantId()))
        && !c.getScopesList().isEmpty()
        && Set.of("read", "write").containsAll(c.getScopesList())
        && (c.getAdministrativeLevel() == AdminGrant.LevelValue.LEVEL_MODIFY
            || c.getAdministrativeLevel() == AdminGrant.LevelValue.LEVEL_READ
                && c.getScopesList().equals(List.of("read")));
  }

  /** The gateway narrows even a MODIFY grant to this single read on the selected tenant. */
  public static boolean quotaRead(TrustedTenantContext c) {
    return tenant(c)
        && c.hasActorUserId()
        && "api-gateway".equals(c.getIssuerService())
        && "tenant-service".equals(c.getAudienceService())
        && "getTenantQuotas".equals(c.getAction())
        && c.getScopesList().equals(List.of("read"));
  }

  /** Inventory is internal to the owner of the aggregate. Never a gateway read of project IDs. */
  public static boolean quotaInventory(TrustedTenantContext c) {
    return tenant(c)
        && c.hasActorUserId()
        && "tenant-service".equals(c.getIssuerService())
        && "project-service".equals(c.getAudienceService())
        && "projectQuotaInventory".equals(c.getAction())
        && c.getScopesList().equals(List.of("read"));
  }

  public static TrustedTenantContext select(TrustedTenantContext c, String target) {
    if (!integration(c) || c.hasTenantId() || !UUID.fromString(target).toString().equals(target))
      throw new IllegalArgumentException();
    var scope = c.getAdministrativeScope();
    if (!(scope.getKind() == AdminScope.KindValue.KIND_PLATFORM && scope.getTenantIdsCount() == 0
        || scope.getKind() == AdminScope.KindValue.KIND_TENANT_SET
            && scope.getTenantIdsList().contains(target))) throw new IllegalArgumentException();
    return c.toBuilder()
        .setTenantId(target)
        .setManageGlobalAccounts(false)
        .clearScopes()
        .addAllScopes(c.getScopesList().stream().filter(s -> !s.equals("accounts:manage")).toList())
        .setAdministrativeScope(
            AdminScope.newBuilder()
                .setKind(AdminScope.KindValue.KIND_TENANT_SET)
                .addTenantIds(target))
        .build();
  }
}
