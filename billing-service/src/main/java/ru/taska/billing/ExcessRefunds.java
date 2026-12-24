package ru.taska.billing;

import static ru.taska.api.b2b.v1.ManageSettlementCaseRequest.Action.CLAIM;
import static ru.taska.api.b2b.v1.ManageSettlementCaseRequest.Action.RECONCILE;
import static ru.taska.api.b2b.v1.ManageSettlementCaseRequest.Action.REQUEST_RETURN;
import static ru.taska.billing.SettlementCases.conflict;
import static ru.taska.billing.SettlementCases.uuid;
import static ru.taska.billing.WireBook.HEX;
import static ru.taska.billing.WireBook.at;
import static ru.taska.billing.WireBook.hash;
import static ru.taska.billing.WireBook.money;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import org.springframework.r2dbc.core.DatabaseClient;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.ManageSettlementCaseRequest;
import ru.taska.api.b2b.v1.Refund;
import ru.taska.api.b2b.v1.RefundConfirmationRequest;
import ru.taska.api.b2b.v1.RefundReasonCode;
import ru.taska.api.b2b.v1.RefundSlaSnapshot;
import ru.taska.billing.FinancialLedgerDependencies.Kind;
import ru.taska.billing.FinancialLedgerDependencies.Method;
import ru.taska.billing.FinancialLedgerDependencies.Movement;
import ru.taska.billing.FinancialLedgerDependencies.Occurrence;
import ru.taska.billing.FinancialLedgerDependencies.Precision;
import ru.taska.billing.FinancialLedgerDependencies.Source;
import ru.taska.security.tenant.VerifiedTenantContext;

/**
 * Public lifecycle of the original TAS-518 reservation. There is only one principal and one SLA.
 */
final class ExcessRefunds {
  private final SettlementCases cases;
  private final FinancialLedger ledger;

  ExcessRefunds(SettlementCases cases, FinancialLedger ledger) {
    this.cases = cases;
    this.ledger = ledger;
  }

  static boolean excess(Refund r) {
    return r.getKind() == Refund.KindValue.KIND_UNALLOCATED_RETURN;
  }

  static byte[] bytes(Object source) {
    if (source instanceof byte[] data) return data;
    var buffer = ((java.nio.ByteBuffer) source).duplicate();
    var value = new byte[buffer.remaining()];
    buffer.get(value);
    return value;
  }

  static Refund project(Map<String, Object> row) {
    var payment = row.get("payment_fact_id").toString();
    var state = (String) row.get("state");
    var time = at(row, "evidence_completed_at").toString();
    var item =
        Refund.newBuilder()
            .setId(row.get("id").toString())
            .setTenantId(row.get("tenant_id").toString())
            .setInvoiceId(row.get("invoice_id").toString())
            .setPaymentId(payment)
            .addPaymentIds(payment)
            .setRequestedBy(row.get("requested_by").toString())
            .setRequestedAt(time)
            .setVersion(row.get("version").toString())
            .setState(
                Refund.StateValue.valueOf(
                    "STATE_" + ("SUBMITTED".equals(state) ? "SUBMITTING" : state)))
            .setKind(Refund.KindValue.KIND_UNALLOCATED_RETURN)
            .setSourceMethod(Refund.SourceMethodValue.SOURCE_METHOD_WIRE)
            .setAmount(money((long) row.get("principal_minor") - (long) row.get("offset_minor")))
            .setReasonCode(RefundReasonCode.REFUND_REASON_CODE_EXCESS)
            .setReason(
                switch ((String) row.get("return_reason")) {
                  case "LATE_INITIAL" -> "Поздняя оплата первого счёта";
                  case "CLOSED_CREATION" -> "Оплата закрытого создания компании";
                  case "EXPIRED_PARTIAL" -> "Частичная оплата после истечения срока";
                  default -> "Переплата по первому счёту";
                })
            .setFeeBearer(RefundSlaSnapshot.FeeBearerValue.FEE_BEARER_TASKA)
            .setEvidenceCompletedAt(time)
            .setDecisionDueAt(at(row, "decision_due_at").toString())
            .setSendDueAt(at(row, "send_due_at").toString())
            .setBusinessCalendarId(row.get("business_calendar_id").toString())
            .setCalendarVersion(row.get("calendar_version").toString())
            .setSlaPolicyVersion(row.get("sla_policy_version").toString())
            .setSlaSnapshot(
                RefundSlaSnapshot.newBuilder()
                    .setBusinessDays(5)
                    .setTimezone("Europe/Madrid")
                    .setFeeBearer(RefundSlaSnapshot.FeeBearerValue.FEE_BEARER_TASKA)
                    .setCalendarDigest(HEX.formatHex(bytes(row.get("calendar_hash"))))
                    .setExcludeEvidenceDate(true)
                    .setCountingRule(
                        RefundSlaSnapshot.CountingRuleValue
                            .COUNTING_RULE_T_PLUS_5_BUSINESS_DATES_SAME_LOCAL_TIME)
                    .setDstGapRule(
                        RefundSlaSnapshot.DstGapRuleValue.DST_GAP_RULE_NEXT_VALID_INSTANT)
                    .setDstOverlapRule(
                        RefundSlaSnapshot.DstOverlapRuleValue.DST_OVERLAP_RULE_LATER_OFFSET));
    if (row.get("decision_at") != null) item.setDecidedAt(at(row, "decision_at").toString());
    if (row.get("submitted_at") != null) item.setSubmittedAt(at(row, "submitted_at").toString());
    if (row.get("confirmed_at") != null) item.setConfirmedAt(at(row, "confirmed_at").toString());
    return item.build();
  }

  static Mono<Refund> find(DatabaseClient db, UUID tenant, UUID id) {
    return db.sql("SELECT * FROM taska.excess_return_details WHERE tenant_id=:t AND id=:id")
        .bind("t", tenant)
        .bind("id", id)
        .fetch()
        .one()
        .map(ExcessRefunds::project);
  }

  Mono<Refund> reserve(DatabaseClient db, UUID tenant, UUID payment, VerifiedTenantContext actor) {
    return BillingProfiles.lock(db, tenant)
        .then(
            db.sql(
                    """
                    SELECT c.id,c.version,c.assigned_to,c.state,r.id AS existing,e.payer_ref,
                           coalesce(v.id,e.id) AS evidence_id,coalesce(v.digest,e.evidence_hash) AS digest
                    FROM taska.settlement_cases c
                      JOIN taska.payment_facts p ON p.tenant_id=c.tenant_id AND p.id=c.payment_fact_id
                      JOIN taska.wire_receipt_entries e ON e.id=p.id AND e.payer_ref=p.payer_ref
                      JOIN taska.wire_confirmations f ON f.payment_id=p.id AND f.invoice_id=c.invoice_id
                      LEFT JOIN taska.wire_evidence_refinements v ON v.id=f.evidence_id AND v.payment_id=p.id
                      JOIN taska.wire_assessments w ON w.payment_id=p.id
                      JOIN taska.payment_settlements s ON s.id=w.decision_id AND s.tenant_id=c.tenant_id AND s.invoice_id=c.invoice_id
                      JOIN taska.payment_allocations a ON a.tenant_id=c.tenant_id AND a.payment_fact_id=p.id AND a.invoice_id=c.invoice_id
                      JOIN taska.invoices i ON i.tenant_id=c.tenant_id AND i.id=c.invoice_id
                      LEFT JOIN taska.refunds r ON r.tenant_id=c.tenant_id AND r.case_id=c.id
                     WHERE c.tenant_id=:t AND c.payment_fact_id=:payment AND c.kind='OVERPAYMENT'
                       AND s.outcome='APPLIED' AND i.state='PAID' AND i.purpose='INITIAL' AND i.method='WIRE'
                       AND f.occurred_at<=i.payable_until AND p.source_method='WIRE' AND p.amount_minor>a.amount_minor
                       AND p.currency='EUR' AND a.amount_minor=w.allocated_minor AND p.environment=e.environment
                     FOR UPDATE OF c
                    """)
                .bind("t", tenant)
                .bind("payment", payment)
                .fetch()
                .one()
                .switchIfEmpty(Mono.error(conflict())))
        .flatMap(
            row -> {
              if (row.get("existing") != null) return find(db, tenant, (UUID) row.get("existing"));
              if (!"RETURN_REQUIRED".equals(row.get("state"))) throw conflict();
              UUID key = (UUID) row.get("id");
              long version = (long) row.get("version");
              var claim =
                  row.get("assigned_to") == null
                      ? cases.returnAction(
                          db,
                          actor,
                          key,
                          version,
                          ManageSettlementCaseRequest.newBuilder().setAction(CLAIM))
                      : Mono.just(version);
              return claim
                  .flatMap(
                      v ->
                          cases.returnAction(
                              db,
                              actor,
                              key,
                              v,
                              ManageSettlementCaseRequest.newBuilder()
                                  .setAction(REQUEST_RETURN)
                                  .setEvidenceId(row.get("evidence_id").toString())
                                  .setEvidenceSha256(HEX.formatHex(bytes(row.get("digest"))))
                                  .setPayerReferenceSha256(hash(row.get("payer_ref").toString()))))
                  .then(
                      db.sql(
                              "SELECT * FROM taska.excess_return_details WHERE tenant_id=:t AND"
                                  + " case_id=:id")
                          .bind("t", tenant)
                          .bind("id", key)
                          .fetch()
                          .one()
                          .map(ExcessRefunds::project));
            })
        .switchIfEmpty(Mono.error(conflict()));
  }

  Mono<Refund> change(DatabaseClient db, Refund r, ManageSettlementCaseRequest.Builder action) {
    UUID tenant = uuid(r.getTenantId()), id = uuid(r.getId());
    return db.sql("SELECT case_id FROM taska.excess_return_details WHERE tenant_id=:t AND id=:id")
        .bind("t", tenant)
        .bind("id", id)
        .map((row, meta) -> row.get("case_id", UUID.class))
        .one()
        .switchIfEmpty(Mono.error(conflict()))
        .flatMap(
            key ->
                VerifiedTenantContext.current()
                    .flatMap(
                        v ->
                            cases.returnAction(db, v, key, Long.parseLong(r.getVersion()), action)))
        .then(find(db, tenant, id))
        .switchIfEmpty(Mono.error(conflict()));
  }

  Mono<Refund> confirm(
      DatabaseClient db,
      Refund r,
      RefundConfirmationRequest p,
      UUID actor,
      Instant occurred,
      Instant now) {
    UUID tenant = uuid(r.getTenantId()), payment = uuid(r.getPaymentId());
    return db.sql(
            """
            SELECT id FROM taska.excess_return_details WHERE tenant_id=:t AND id=:id AND state='SUBMITTED'
            AND submission_reference_hash=:reference
            """)
        .bind("t", tenant)
        .bind("id", uuid(r.getId()))
        .bind("reference", WireReturnCalendar.sha(p.getExternalReference()))
        .fetch()
        .one()
        .switchIfEmpty(Mono.error(conflict()))
        .then(ledger.lockPayment(db, tenant, payment))
        .then(ledger.fact(db, tenant, payment))
        .flatMap(
            origin -> {
              var original = origin.movement();
              var source = original.source();
              return ledger.recordConfirmed(
                  db,
                  tenant,
                  new Movement(
                      tenant,
                      new Source(
                          source.provider(),
                          source.accountId(),
                          source.environment(),
                          p.getExternalReference(),
                          Method.WIRE),
                      Kind.REFUND,
                      payment,
                      null,
                      Long.parseLong(r.getAmount().getAmountMinor()),
                      original.currency(),
                      new Occurrence(Precision.EXACT, occurred, null, null),
                      now,
                      now,
                      actor,
                      original.payerRef(),
                      p.getEvidenceReference(),
                      hash(p.getEvidenceReference())));
            })
        .flatMap(
            fact ->
                change(
                    db,
                    r,
                    ManageSettlementCaseRequest.newBuilder()
                        .setAction(RECONCILE)
                        .setOutgoingFactId(fact.id().toString())));
  }
}
