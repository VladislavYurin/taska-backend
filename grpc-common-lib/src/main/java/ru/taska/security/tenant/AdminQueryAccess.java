package ru.taska.security.tenant;

import java.util.Set;
import java.util.UUID;
import ru.taska.api.b2b.v1.AdminGrant;
import ru.taska.api.b2b.v1.AdminScope;
import ru.taska.api.b2b.v1.CredentialKind;
import ru.taska.api.b2b.v1.TrustedTenantContext;

/** Only the four administrative reads. The primary authority still checks the live credential. */
public final class AdminQueryAccess {
  private AdminQueryAccess() {}

  private static final Set<String> READS = Set.of(
      "getCatalog", "listTableRows", "getTableRowById", "getProblematicOutboxEventsSummary");

  public static boolean registered(String rpc, String action) {
    var route = RpcRoutePolicies.all().get(rpc);
    return route != null && !route.mutation() && "admin-service".equals(route.audience())
        && "ADMIN_EXPLICIT_SCOPE".equals(route.scope()) && route.action().equals(action)
        && READS.contains(action);
  }

  public static boolean platformWeb(TrustedTenantContext c) {
    return platformWeb(c, false);
  }

  public static boolean platformWeb(TrustedTenantContext c, boolean mutation) {
    return c.getCredentialKind() == CredentialKind.CREDENTIAL_KIND_WEB_GLOBAL
        && !c.hasTenantId() && !c.hasMembershipGeneration()
        && !c.hasGrantId() && !c.hasGrantGeneration() && !c.getManageGlobalAccounts()
        && c.hasActorUserId() && c.hasSessionId() && !c.getSessionId().isBlank()
        && c.getSessionId().equals(c.getCredentialId())
        && c.getAdministrativeScope().getKind() == AdminScope.KindValue.KIND_PLATFORM
        && c.getAdministrativeScope().getTenantIdsCount() == 0
        && c.getAdministrativeLevel() == (mutation
            ? AdminGrant.LevelValue.LEVEL_MODIFY : AdminGrant.LevelValue.LEVEL_READ)
        && c.getScopesList().equals(java.util.List.of(mutation ? "write" : "read"));
  }

  public static boolean permits(TrustedTenantContext c) {
    return permits(c, false);
  }

  static boolean permits(TrustedTenantContext c, boolean mutation) {
    if (!c.getScopesList().contains(mutation ? "write" : "read")
        || !canonical(c.getActorUserId()) || !canonical(c.getCredentialId())
        || (mutation && c.getAdministrativeLevel() != AdminGrant.LevelValue.LEVEL_MODIFY))
      return false;
    if (platformWeb(c, mutation)) return true;
    if (c.getCredentialKind() == CredentialKind.CREDENTIAL_KIND_WEB_TENANT)
      return AdministrativeAccess.selectedWeb(c) && canonical(c.getTenantId());
    if (c.getCredentialKind() != CredentialKind.CREDENTIAL_KIND_ADMIN_PAT
        && c.getCredentialKind() != CredentialKind.CREDENTIAL_KIND_ADMIN_OAUTH) return false;
    if (c.hasSessionId() || !canonical(c.getCredentialId()) || !canonical(c.getGrantId())
        || !c.getGrantGeneration().matches("[1-9][0-9]*") || c.hasMembershipGeneration()
        || (c.getAdministrativeLevel() != AdminGrant.LevelValue.LEVEL_READ
            && c.getAdministrativeLevel() != AdminGrant.LevelValue.LEVEL_MODIFY)) return false;
    var scope = c.getAdministrativeScope();
    var ids = scope.getTenantIdsList();
    if (scope.getKind() == AdminScope.KindValue.KIND_PLATFORM)
      return ids.isEmpty() && !c.hasTenantId();
    return scope.getKind() == AdminScope.KindValue.KIND_TENANT_SET && c.hasTenantId()
        && !ids.isEmpty() && ids.contains(c.getTenantId()) && ids.stream().allMatch(AdminQueryAccess::canonical)
        && ids.stream().distinct().count() == ids.size();
  }

  private static boolean canonical(String value) {
    try {
      return UUID.fromString(value).toString().equals(value);
    } catch (IllegalArgumentException ex) {
      return false;
    }
  }
}
