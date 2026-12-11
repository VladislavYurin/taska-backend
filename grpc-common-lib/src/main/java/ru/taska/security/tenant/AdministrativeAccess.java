package ru.taska.security.tenant;

import java.util.Set;
import ru.taska.api.b2b.v1.*;

/** A selected target is a constraint; current role/MFA/session are always primary facts. */
public final class AdministrativeAccess {
  private AdministrativeAccess() {}

  private static final Set<String> RESOURCE_SCOPES =
      Set.of(
          "TENANT_PROJECT_ACL_CAPABILITY",
          "TENANT_RESOURCE_ACL_CAPABILITY",
          "TENANT_PROJECT_ACL_STORAGE",
          "TENANT_OWNER_OR_ADMIN",
          "TENANT_DIRECTORY",
          "TENANT_SELF",
          "TENANT_STORAGE_ADMISSION",
          "TENANT");

  public static boolean selectedWeb(TrustedTenantContext c) {
    var kind = c.getCredentialKind();
    if ((kind != CredentialKind.CREDENTIAL_KIND_WEB_GLOBAL
            && kind != CredentialKind.CREDENTIAL_KIND_WEB_TENANT)
        || !c.hasActorUserId()
        || !c.hasTenantId()
        || !c.hasSessionId()
        || !c.getSessionId().equals(c.getCredentialId())
        || c.hasGrantId()
        || c.hasGrantGeneration()
        || c.hasMembershipGeneration()
        || c.getManageGlobalAccounts()) return false;
    var scope = c.getAdministrativeScope();
    return scope.getKind() == AdminScope.KindValue.KIND_TENANT_SET
        && scope.getTenantIdsCount() == 1
        && scope.getTenantIds(0).equals(c.getTenantId())
        && ((c.getAdministrativeLevel() == AdminGrant.LevelValue.LEVEL_READ
                && Set.copyOf(c.getScopesList()).equals(Set.of("read")))
            || (c.getAdministrativeLevel() == AdminGrant.LevelValue.LEVEL_MODIFY
                && !c.getScopesList().isEmpty()
                && Set.of("read", "write").containsAll(c.getScopesList())));
  }

  public static boolean registeredResource(String rpc, String action, boolean mutation) {
    var route = RpcRoutePolicies.all().get(rpc);
    boolean directory = Set.of("ru.taska.profile.v1.ProfileService/GetUserDetailsByIds",
        "ru.taska.profile.v1.ProfileService/GetAvatarDownloadUrl").contains(rpc) && !mutation;
    return route != null
        && (directory || (route.tenantRequired() && RESOURCE_SCOPES.contains(route.scope())))
        && route.action().equals(action)
        && route.mutation() == mutation;
  }

  public static boolean nativeResource(String rpc, String action, boolean mutation) {
    var actions =
        java.util.Map.ofEntries(
            java.util.Map.entry("TenantService/GetTenantQuotas", "getTenantQuotas"),
            java.util.Map.entry("TenantService/GetTenantOperation", "getTenantOperation"),
            java.util.Map.entry("TenantService/CancelTenantCreation", "cancelTenantCreation"),
            java.util.Map.entry("BillingService/GetSubscription", "getSubscription"),
            java.util.Map.entry("BillingService/GetEntitlement", "getEntitlement"),
            java.util.Map.entry(
                "ProjectQuotaReadService/GetProjectTaskQuota", "getProjectTaskQuota"),
            java.util.Map.entry("TenantService/ListTenantMembers", "listTenantMembers"),
            java.util.Map.entry("TenantService/CreateTenantInvitation", "createTenantInvitation"),
            java.util.Map.entry("TenantService/ListTenantInvitations", "listTenantInvitations"),
            java.util.Map.entry("TenantService/SetTenantMemberRole", "setTenantMemberRole"),
            java.util.Map.entry("TenantService/SetTenantMemberState", "setTenantMemberState"),
            java.util.Map.entry("TenantService/RemoveTenantMember", "removeTenantMember"),
            java.util.Map.entry(
                "TenantCapabilitiesService/GetTenantCapabilities", "getTenantCapabilities"),
            java.util.Map.entry("QuotaAuthorityService/ReserveQuota", "reserveQuota"),
            java.util.Map.entry("QuotaAuthorityService/CommitQuota", "commitQuota"),
            java.util.Map.entry("QuotaAuthorityService/ReleaseQuota", "releaseQuota"),
            java.util.Map.entry("QuotaAuthorityService/GetQuotaReservation", "getQuotaReservation"),
            java.util.Map.entry(
                "QuotaAuthorityService/ReleaseStorageUsage", "releaseStorageUsage"));
    // These native RPC interceptors use body-bound assertions without mutation replay consumption.
    return rpc.startsWith("ru.taska.b2b.v1.")
        && action.equals(actions.get(rpc.substring("ru.taska.b2b.v1.".length())));
  }

  public static boolean nativeWrite(String rpc) {
    return Set.of(
            "ReserveQuota",
            "CommitQuota",
            "ReleaseQuota",
            "ReleaseStorageUsage",
            "CancelTenantCreation",
            "CreateTenantInvitation",
            "SetTenantMemberRole",
            "SetTenantMemberState",
            "RemoveTenantMember")
        .contains(rpc.substring(rpc.lastIndexOf('/') + 1));
  }
}
