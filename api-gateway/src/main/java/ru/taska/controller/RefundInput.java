package ru.taska.controller;

import static ru.taska.controller.TenantRestInput.*;

import java.util.Map;
import ru.taska.api.b2b.v1.*;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import tools.jackson.databind.JsonNode;

final class RefundInput {
  private RefundInput() {}

  private static boolean consent(JsonNode b) {
    if (!b.has("confirmed") || !confirmed(b))
      throw new DomainException(
          DomainStatus.FAILED_PRECONDITION,
          "CONFIRMATION_REQUIRED",
          Map.of("code", "CONFIRMATION_REQUIRED"));
    return true;
  }

  private static RefundReasonCode reason(JsonNode b) {
    return switch (text(b, "reasonCode", 30)) {
      case "MANDATORY" -> RefundReasonCode.REFUND_REASON_CODE_MANDATORY;
      case "SERVICE_FAILURE" -> RefundReasonCode.REFUND_REASON_CODE_SERVICE_FAILURE;
      case "BILLING_ERROR" -> RefundReasonCode.REFUND_REASON_CODE_BILLING_ERROR;
      default -> throw invalid("reasonCode");
    };
  }

  static DisputeOutcomeRequest outcome(JsonNode b) {
    String value = text(b, "outcome", 40);
    boolean loss = switch (value) {
      case "WON", "WITHDRAWN_CONFIRMED" -> false;
      case "LOST_FULL_REFUND", "LOST_PARTIAL_COVERAGE_REVOKED" -> true;
      default -> throw invalid("outcome");
    };
    if (loss != b.has("confirmedMoneyFactId")) throw invalid("confirmedMoneyFactId");
    var p = DisputeOutcomeRequest.newBuilder()
        .setConfirmed(consent(b))
        .setOutcome(FinalDisputeOutcome.valueOf("FINAL_DISPUTE_OUTCOME_" + value))
        .setExternalReference(text(b, "externalReference", 200))
        .setEvidenceReference(text(b, "evidenceReference", 200));
    if (loss) p.setConfirmedMoneyFactId(
        uuid(text(b, "confirmedMoneyFactId", 36), "confirmedMoneyFactId").toString());
    return p.build();
  }

  static RefundRequest request(JsonNode b) {
    if (b.has("paymentId") == b.has("invoiceId")) throw invalid("invoiceId");
    var p =
        RefundRequest.newBuilder()
            .setConfirmed(consent(b))
            .setReasonCode(reason(b))
            .setReason(text(b, "reason", 1000));
    if (b.has("paymentId")) p.setPaymentId(uuid(text(b, "paymentId", 36), "paymentId").toString());
    else p.setInvoiceId(uuid(text(b, "invoiceId", 36), "invoiceId").toString());
    return p.build();
  }

  static RefundDecisionRequest decision(JsonNode b) {
    var p =
        RefundDecisionRequest.newBuilder()
            .setConfirmed(consent(b))
            .setReason(text(b, "reason", 1000));
    p.setDecision(
        switch (text(b, "decision", 32)) {
          case "APPROVE" -> RefundDecisionRequest.DecisionValue.DECISION_APPROVE;
          case "REJECT" -> RefundDecisionRequest.DecisionValue.DECISION_REJECT;
          case "EVIDENCE_COMPLETE" ->
              RefundDecisionRequest.DecisionValue.DECISION_EVIDENCE_COMPLETE;
          default -> throw invalid("decision");
        });
    if (b.has("reasonCode")) p.setReasonCode(reason(b));
    if (b.has("evidenceReference")) p.setEvidenceReference(text(b, "evidenceReference", 200));
    return p.build();
  }

  static RefundSubmissionRequest submit(JsonNode b) {
    return RefundSubmissionRequest.newBuilder()
        .setConfirmed(consent(b))
        .setExternalReference(text(b, "externalReference", 200))
        .setEvidenceReference(text(b, "evidenceReference", 200))
        .build();
  }

  static RefundConfirmationRequest confirm(JsonNode b) {
    return RefundConfirmationRequest.newBuilder()
        .setConfirmed(consent(b))
        .setExternalReference(text(b, "externalReference", 200))
        .setConfirmedAt(text(b, "confirmedAt", 64))
        .setEvidenceReference(text(b, "evidenceReference", 200))
        .build();
  }
}
