package ru.taska.security.tenant;

import java.util.Set;
import ru.taska.api.b2b.v1.AdminGrant;
import ru.taska.api.b2b.v1.AdminScope;
import ru.taska.api.b2b.v1.CredentialKind;
import ru.taska.api.b2b.v1.TrustedTenantContext;

/** Выбранная компания ограничивает контекст; роль, MFA и сессия проверяются по первичным данным. */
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

  public static boolean readOnlyTarget(String action) {
    return Set.of("getTenant", "getTenantQuotas", "getProjectDeletion", "listSubscriptionPeriods", "listInvoices",
            "getInvoice", "getCheckout", "getBillingProfile", "getRefund", "listRefunds", "listDisputes",
            "downloadInvoiceDocument", "getAutopayOptions", "getTenantExport", "downloadTenantExport")
        .contains(action);
  }

  /** Checkout требует сессии участника. Биллинг отдельно проверяет текущего владельца. */
  public static boolean rejectsCheckoutTarget(String action, TrustedTenantContext c) {
    return ("getCheckout".equals(action) || "createCheckout".equals(action))
        && (c.getCredentialKind() != CredentialKind.CREDENTIAL_KIND_WEB_TENANT
            || c.getSessionId().isBlank()
            || c.getMembershipGeneration().isBlank()
            || c.hasAdministrativeScope()
            || c.hasAdministrativeLevel()
            || c.hasGrantId()
            || c.hasGrantGeneration()
            || c.getManageGlobalAccounts());
  }

  /** Только для проверенных операций компании; не заменяет обязательную проверку MFA web-сессии. */
  public static boolean selectedTarget(TrustedTenantContext c) {
    return selectedWeb(c) || AdminIntegrationAccess.tenant(c);
  }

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
            java.util.Map.entry("BillingService/ListDisputes", "listDisputes"),
            java.util.Map.entry("BillingService/RecordDisputeOutcome", "recordDisputeOutcome"),
            java.util.Map.entry("BillingService/ListRefunds", "listRefunds"),
            java.util.Map.entry("BillingService/GetRefund", "getRefund"),
            java.util.Map.entry("BillingService/RequestFullSubscriptionRefund", "requestFullSubscriptionRefund"),
            java.util.Map.entry("BillingService/DecideRefund", "decideRefund"),
            java.util.Map.entry("BillingService/SubmitRefund", "submitRefund"),
            java.util.Map.entry("BillingService/ConfirmRefund", "confirmRefund"),
            java.util.Map.entry("BillingService/ListSubscriptionPeriods", "listSubscriptionPeriods"),
            java.util.Map.entry("BillingService/ChangeSubscriptionPlan", "changeSubscriptionPlan"),
            java.util.Map.entry("BillingService/CancelSubscriptionRenewal", "cancelSubscriptionRenewal"),
            java.util.Map.entry("BillingService/ResumeSubscriptionRenewal", "resumeSubscriptionRenewal"),
            java.util.Map.entry("BillingService/GetAutopayOptions", "getAutopayOptions"),
            java.util.Map.entry("BillingService/CreatePaymentMethodSetup", "createPaymentMethodSetup"),
            java.util.Map.entry("BillingService/ConfirmPaymentMethodSetup", "confirmPaymentMethodSetup"),
            java.util.Map.entry("BillingService/RevokePaymentMethod", "revokePaymentMethod"),
            java.util.Map.entry("BillingService/SetAutopayConsent", "setAutopayConsent"),
            java.util.Map.entry("BillingService/GetBillingProfile", "getBillingProfile"),
            java.util.Map.entry("BillingService/PutBillingProfile", "putBillingProfile"),
            java.util.Map.entry("BillingService/GetInvoice", "getInvoice"),
            java.util.Map.entry("BillingService/DownloadInvoiceDocument", "downloadInvoiceDocument"),
            java.util.Map.entry("BillingService/ListInvoices", "listInvoices"),
            java.util.Map.entry("BillingService/CreateInvoice", "createInvoice"),
            java.util.Map.entry("WireReceiptService/AssignUnmatchedWireReceipt", "assignUnmatchedWireReceipt"),
            java.util.Map.entry("WireReceiptService/RecordWireReceipt", "recordWireReceipt"),
            java.util.Map.entry("WireReceiptService/ConfirmWireReceipt", "confirmWireReceipt"),
            java.util.Map.entry("WireReceiptService/ReturnUnallocatedReceipt", "returnUnallocatedReceipt"),
            java.util.Map.entry("WireReceiptService/AppendWireEvidenceRefinement", "appendWireEvidenceRefinement"),
            java.util.Map.entry("SettlementCasesService/ListSettlementCases", "listSettlementCases"),
            java.util.Map.entry("SettlementCasesService/ManageSettlementCase", "manageSettlementCase"),
            java.util.Map.entry("BillingService/GetEntitlement", "getEntitlement"),
            java.util.Map.entry(
                "ProjectQuotaReadService/GetProjectTaskQuota", "getProjectTaskQuota"),
            java.util.Map.entry("TenantService/ListTenantActivity", "listTenantActivity"),
            java.util.Map.entry("TenantService/ListTenantMembers", "listTenantMembers"),
            java.util.Map.entry("TenantService/CreateTenantExport", "createTenantExport"),
            java.util.Map.entry("TenantService/GetTenantExport", "getTenantExport"),
            java.util.Map.entry("TenantService/DownloadTenantExport", "downloadTenantExport"),
            java.util.Map.entry("TenantService/CreateTenantInvitation", "createTenantInvitation"),
            java.util.Map.entry("TenantService/ListTenantInvitations", "listTenantInvitations"),
            java.util.Map.entry("TenantService/SetTenantMemberRole", "setTenantMemberRole"),
            java.util.Map.entry("TenantService/SetTenantMemberState", "setTenantMemberState"),
            java.util.Map.entry("TenantService/RemoveTenantMember", "removeTenantMember"),
            java.util.Map.entry(
                "TenantCapabilitiesService/GetTenantCapabilities", "getTenantCapabilities"),
            java.util.Map.entry("ProjectQuotaOwnerService/Inspect", "projectQuotaInspect"),
            java.util.Map.entry("ProjectQuotaOwnerService/Cancel", "projectQuotaCancel"),
            java.util.Map.entry("ProjectQuotaOwnerService/Open", "projectQuotaOpen"),
            java.util.Map.entry("ProjectQuotaOwnerService/Inventory", "projectQuotaInventory"),
            java.util.Map.entry("ProjectInitializationService/Describe", "describeProjectInitialization"),
            java.util.Map.entry("ProjectWorkflowBootstrapService/Ensure", "initializeProjectWorkflow"),
            java.util.Map.entry("ProjectWorkflowBootstrapService/Cancel", "cancelProjectWorkflow"),
            java.util.Map.entry("ProjectWorkflowBootstrapService/Read", "readProjectWorkflows"),
            java.util.Map.entry("ProjectQuotaReadService/GetTenantTaskQuotaSummary", "getTenantTaskQuotaSummary"),
            java.util.Map.entry("StorageQuotaOwnerService/Inspect", "storageQuotaInspect"),
            java.util.Map.entry("StorageQuotaOwnerService/Cancel", "storageQuotaCancel"),
            java.util.Map.entry("StorageQuotaOwnerService/Activate", "storageQuotaActivate"),
            java.util.Map.entry("StorageQuotaOwnerService/Manifests", "storageQuotaManifests"),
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
            "AssignUnmatchedWireReceipt", "RecordWireReceipt", "ConfirmWireReceipt", "ReturnUnallocatedReceipt", "AppendWireEvidenceRefinement",
            "RecordDisputeOutcome", "ManageSettlementCase",
            "RequestFullSubscriptionRefund","DecideRefund","SubmitRefund","ConfirmRefund",
            "ChangeSubscriptionPlan", "CancelSubscriptionRenewal", "ResumeSubscriptionRenewal", "SetAutopayConsent",
            "PutBillingProfile", "CreateInvoice", "ReserveQuota",
            "Cancel", "Open", "Ensure", "Activate",
            "CommitQuota",
            "ReleaseQuota",
            "ReleaseStorageUsage",
            "CancelTenantCreation",
            "CreateTenantExport",
            "CreateTenantInvitation",
            "SetTenantMemberRole",
            "SetTenantMemberState",
            "RemoveTenantMember")
        .contains(rpc.substring(rpc.lastIndexOf('/') + 1));
  }
}
