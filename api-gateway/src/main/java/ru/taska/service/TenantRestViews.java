package ru.taska.service;

import com.google.protobuf.Descriptors;
import com.google.protobuf.Message;
import io.grpc.Status;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import ru.taska.api.b2b.v1.LoginResult;
import ru.taska.api.b2b.v1.Tenant;

/** Explicit public projection: adding an internal proto field never publishes it automatically. */
public final class TenantRestViews {
  private TenantRestViews() {}

  private static final Map<String, String> FIELDS =
      Map.ofEntries(
          Map.entry("AutopayOptions", "available payment_methods terms_version terms_text unavailable_reason"),
          Map.entry("AutopayPaymentMethod", "payment_method_id display_name"),
          Map.entry("PaymentMethodSetup", "setup_id state redirect_url expires_at"),
          Map.entry("PaymentMethodRevocation", "payment_method_id state"),
          Map.entry(
              "AccessSession",
              "session_id user_id tenant_id access_token refresh_token token_type expires_in"
                  + " mfa_verified administrative"),
          Map.entry("MfaChallenge", "challenge_id purpose expires_at delivery masked_destination retry_after_seconds resends_remaining"),
          Map.entry("CreateTenantResponse", "tenant operation"),
          Map.entry(
              "Operation",
              "id type state tenant_id resource_id created_at updated_at failure_code"),
          Map.entry(
              "Membership",
              "id tenant_id user_id role state is_owner display_name email avatar_path version"),
          Map.entry("Invitation", "id tenant_id email role state expires_at created_by project_grants"
              + " version issued_at last_sent_at resend_available_at"),
          Map.entry("Export", "id tenant_id state created_at expires_at size_bytes download_path"),
          Map.entry("ConfirmationChallenge", "challenge_id purpose expires_at delivery masked_destination"),
          Map.entry("InvitationPage", "items next_cursor"),
          Map.entry("ProjectGrant", "project_id role"),
          Map.entry("TenantInvitationPreview",
              "tenant_name invited_email_masked expires_at requires_account acceptance_open acceptance_blocked_reasons"),
          Map.entry("TenantInvitationAcceptance", "membership granted_projects skipped_projects"),
          Map.entry("GrantedInvitationProject", "project_id project_name role"),
          Map.entry("SkippedProjectGrant", "project_id reason"),
          Map.entry("QuotaSnapshot", "tenant_id version quotas as_of"),
          Map.entry("QuotaUsage", "kind used reserved limit unlimited project_id version"),
          Map.entry("PlanVersionPage", "items next_cursor"),
          Map.entry(
              "PlanVersion",
              "kind id code version name price period limits capabilities state published_at"),
          Map.entry(
              "Subscription",
              "tenant_id plan_version_id version current_period_id paid_through anchor_day"
                  + " renewal_cancelled scheduled_plan_version_id scheduled_effective_at"
                  + " autopay_state announced_terms current_terms"),
          Map.entry(
              "PlanTermsNotice",
              "id plan inbox_created_at effective_at state warning_seconds source"),
          Map.entry("Dispute","id tenant_id payment_id invoice_id state opened_at resolved_at version final_outcome confirmed_money_fact_id amount chargeback_amount affects_current_coverage"),
          Map.entry("DisputePage","items next_cursor"),
          Map.entry("RefundPage","items next_cursor"),
          Map.entry("Refund","id tenant_id invoice_id payment_id payment_ids kind state amount version source_method requested_at requested_by reason_code reason decided_at submitted_at confirmed_at evidence_completed_at business_calendar_id calendar_version sla_policy_version sla_snapshot decision_due_at send_due_at fee_bearer awaiting_evidence overdue"),
          Map.entry("RefundSlaSnapshot","business_days fee_bearer counting_rule timezone calendar_digest exclude_evidence_date dst_gap_rule dst_overlap_rule"),
          Map.entry("SubscriptionPeriodPage", "items next_cursor"),
          Map.entry(
              "SubscriptionPeriod",
              "id tenant_id invoice_id plan_version_id starts_at ends_at anchor_day state"
                  + " confirmed_at payment_source"),
          Map.entry("PlanChange", "subscription effect invoice_id effective_at operation_id"),
          Map.entry("InvoicePage", "items next_cursor"),
          Map.entry(
              "Invoice",
              "id tenant_id number purpose state plan_version_id buyer seller lines total allocated"
                  + " remaining issued_at due_at fx_quote payment_method wire_instructions version"
                  + " replaces_invoice_id matched_unallocated period_starts_at period_ends_at"
                  + " billing_profile_version"),
          Map.entry("SellerSnapshot", "legal_name registration_id tax_id address"),
          Map.entry("InvoiceLine", "description quantity net taxes total"),
          Map.entry("TaxLine", "label rate amount"),
          Map.entry("WireInstructions", "beneficiary_name iban bic bank_name reference"),
          Map.entry("FxQuote", "base_currency quote_currency rate source observed_at expires_at"),
          Map.entry(
              "AutopayMandate",
              "id owner_id state consented_at version owner_version consent_channel"
                  + " consent_snapshot consent_terms_version"),
          Map.entry(
              "ConsentSnapshot",
              "owner_id owner_version actor_user_id consent_terms_version consent_terms_sha256"
                  + " consent_channel credential_kind payment_method_id consented_at request_id"),
          Map.entry("Checkout", "id invoice_id state redirect_url expires_at"),
          Map.entry("BillingProfile", "tenant_id version buyer configured_options policy_unavailable"),
          Map.entry("BillingOption", "currency payment_method"),
          Map.entry("BuyerDetails", "kind name email address tax_id"),
          Map.entry("BillingAddress", "country postal_code city line1 line2"),
          Map.entry("PaymentFactPage", "items next_cursor"),
          Map.entry("UnmatchedWireReceiptPage", "items next_cursor"),
          Map.entry("PaymentFact", "id source source_reference amount observed_at confirmed_at confirmed_by state invoice_id unallocated occurred_precision occurred_at occurred_not_before occurred_before payer_ref matched_unallocated provider_account_id reconciliation_target_at"),
          Map.entry("UnmatchedWireReceipt", "id state bank_reference provider_account_id amount evidence_reference evidence_digest occurred_precision occurred_at occurred_not_before occurred_before payer_ref observed_at assigned_tenant_id payment_fact_id reconciliation_target_at"),
          Map.entry("WireReconciliationResult", "payment outcome invoice_id period_id refund_id replacement_invoice_id"),
          Map.entry("FinancialEvidenceRefinement", "evidence_id source_fact_id evidence_ref digest occurred_precision occurred_at occurred_not_before occurred_before payer_ref verified_by verified_at"),
          Map.entry("Money", "amount_minor currency exponent"),
          Map.entry("QuotaLimit", "kind limit unlimited"),
          Map.entry(
              "Entitlement",
              "tenant_id version plan_version_id coverage_period_id valid_from valid_until"
                  + " restrictions limits features paid_through issued_at"));

  public static Object rest(Message value) {
    if (value instanceof LoginResult login) {
      return switch (login.getResultCase()) {
        case ACCESS_SESSION -> rest(login.getAccessSession());
        case MFA_CHALLENGE -> rest(login.getMfaChallenge());
        case RESULT_NOT_SET -> throw invalid();
      };
    }
    if (value instanceof Tenant tenant) return TenantRegistryClient.toRestTenant(tenant);
    if (value instanceof ru.taska.api.b2b.v1.QuotaSnapshot snapshot) {
      var aggregate = snapshot.toBuilder().clearQuotas();
      for (var usage : snapshot.getQuotasList()) {
        // The root also supplies an internal lifetime maximum. Public lifetime quota needs ACL
        // on the separate project route, so the aggregate projection omits that internal value.
        if (usage.getKind() == ru.taska.api.b2b.v1.QuotaUsage.KindValue.KIND_TASK_LIFETIME)
          continue;
        if (usage.hasProjectId()) throw invalid();
        aggregate.addQuotas(usage);
      }
      value = aggregate.build();
    }
    var descriptor = value.getDescriptorForType();
    String fields = FIELDS.get(descriptor.getName());
    if (fields == null || !descriptor.getFullName().startsWith("ru.taska.b2b.v1.")) throw invalid();
    Map<String, Object> result = new LinkedHashMap<>();
    for (String name : fields.split(" ")) {
      var field = descriptor.findFieldByName(name);
      if (field == null) throw invalid();
      if (field.hasPresence() && !value.hasField(field)) continue;
      Object raw = value.getField(field);
      result.put(
          field.getJsonName(),
          field.isRepeated()
              ? ((List<?>) raw).stream().map(TenantRestViews::scalar).toList()
              : scalar(raw));
    }
    return result;
  }

  private static Object scalar(Object value) {
    if (value instanceof Message nested) return rest(nested);
    if (value instanceof Descriptors.EnumValueDescriptor enumeration) {
      var first = enumeration.getType().getValues().getFirst().getName();
      if (!first.endsWith("UNSPECIFIED") || enumeration.getNumber() <= 0) throw invalid();
      String prefix = first.substring(0, first.length() - "UNSPECIFIED".length());
      if (!enumeration.getName().startsWith(prefix)) throw invalid();
      return enumeration.getName().substring(prefix.length());
    }
    return value;
  }

  private static io.grpc.StatusRuntimeException invalid() {
    return Status.UNAVAILABLE
        .withDescription("Invalid tenant management response")
        .asRuntimeException();
  }
}
