package ru.taska.billing;

import static ru.taska.billing.CatalogErrors.*;

import java.time.*;
import java.util.*;
import org.springframework.r2dbc.core.DatabaseClient;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.exception.DomainStatus;

/** Tenant-scoped work queue and breach feed, without raw references or payment evidence. */
final class SettlementQueue {
  private SettlementQueue() {}

  private static final String VIEW =
      """
       SELECT c.*,target.target_at,
         coalesce(target.target_at<:now AND c.state IN ('OPEN','WAITING_EVIDENCE') AND c.kind<>'PARTIAL',false) reconciliation_overdue,
         CASE WHEN c.kind='PARTIAL' AND c.state='OPEN' AND i.payable_until<:now
          THEN 'RETURN_REQUIRED' ELSE c.state END AS effective_state,b.unallocated_remaining,p.currency,p.source_method,p.occurred_precision,
         r.id refund_id,r.state refund_state,(r.principal_minor-r.offset_minor) principal_minor,r.evidence_completed_at,r.decision_due_at,
         r.send_due_at,r.decision_at,r.submitted_at,r.confirmed_at,r.fee_bearer,r.sla_policy_version,
         r.business_calendar_id,r.calendar_version,encode(r.calendar_hash,'hex') calendar_hash,r.tzdb_version,encode(r.sla_snapshot_hash,'hex') sla_snapshot_hash,
         coalesce(coalesce(r.decision_at,:now)>r.decision_due_at OR
          (r.state<>'REJECTED' AND coalesce(r.submitted_at,:now)>r.send_due_at),false) breached
       FROM taska.settlement_cases c
       LEFT JOIN taska.invoices i ON i.id=c.invoice_id AND i.tenant_id=c.tenant_id
       JOIN taska.payment_facts p ON p.tenant_id=c.tenant_id AND p.id=c.payment_fact_id
       JOIN taska.financial_balances b ON b.tenant_id=c.tenant_id AND b.id=c.payment_fact_id
       LEFT JOIN taska.wire_reconciliation_targets target ON target.id=c.payment_fact_id
       LEFT JOIN taska.refunds r ON r.tenant_id=c.tenant_id AND r.case_id=c.id
       WHERE c.tenant_id=:t
      """;

  static Mono<SettlementCasesPage> list(
      DatabaseClient db, UUID tenant, ListSettlementCasesRequest request, Instant now) {
    int limit = request.getLimit() == 0 ? 50 : request.getLimit();
    if (limit < 1 || limit > 100) throw invalid();
    String criteria =
        request.getBreachesOnly()
            ? " WHERE (breached OR reconciliation_overdue)"
            : " WHERE state<>'RESOLVED'";
    boolean cursor = !request.getAfterCaseId().isEmpty();
    String paging = cursor ? " AND id>:after" : "";
    var q =
        db.sql("SELECT * FROM (" + VIEW + ") q" + criteria + paging + " ORDER BY id LIMIT :n")
            .bind("t", tenant)
            .bind("now", now.atOffset(ZoneOffset.UTC))
            .bind("n", limit + 1);
    if (cursor) q = q.bind("after", SettlementCases.uuid(request.getAfterCaseId()));
    return q.fetch()
        .all()
        .map(SettlementQueue::view)
        .collectList()
        .map(
            items -> {
              var page =
                  SettlementCasesPage.newBuilder()
                      .addAllItems(items.subList(0, Math.min(items.size(), limit)));
              if (items.size() > limit) page.setNextCaseId(items.get(limit - 1).getCaseId());
              return page.build();
            });
  }

  static Mono<SettlementCaseView> snapshot(DatabaseClient db, UUID tenant, UUID id, Instant now) {
    return db.sql(VIEW + " AND c.id=:case")
        .bind("t", tenant)
        .bind("case", id)
        .bind("now", now.atOffset(ZoneOffset.UTC))
        .fetch()
        .one()
        .map(SettlementQueue::view)
        .switchIfEmpty(Mono.error(fail(DomainStatus.NOT_FOUND, "RESOURCE_NOT_FOUND")));
  }

  private static String value(Map<String, Object> row, String key) {
    return switch (row.get(key)) {
      case null -> "";
      case OffsetDateTime date -> date.toInstant().toString();
      case byte[] digest -> HexFormat.of().formatHex(digest);
      default -> row.get(key).toString();
    };
  }

  private static SettlementCaseView view(Map<String, Object> r) {
    var result =
        SettlementCaseView.newBuilder()
            .setCaseId(value(r, "id"))
            .setTenantId(value(r, "tenant_id"))
            .setKind(value(r, "kind"))
            .setState(value(r, "effective_state"))
            .setPaymentFactId(value(r, "payment_fact_id"))
            .setSourceFactId(value(r, "source_fact_id"))
            .setInvoiceId(value(r, "invoice_id"))
            .setAssignedTo(value(r, "assigned_to"))
            .setVersion((Long) r.get("version"))
            .setOutcome(value(r, "outcome"))
            .setDisputeState(value(r, "dispute_state"))
            .setCurrency(value(r, "currency"))
            .setUnallocatedMinor(((Number) r.get("unallocated_remaining")).longValue())
            .setMethod(value(r, "source_method"))
            .setTimePrecision(value(r, "occurred_precision"));
    if (r.get("target_at") != null)
      result
          .setReconciliationTargetAt(value(r, "target_at"))
          .setReconciliationOverdue(Boolean.TRUE.equals(r.get("reconciliation_overdue")));
    if (r.get("refund_id") != null) {
      var refund =
          SettlementReturnView.newBuilder()
              .setId(value(r, "refund_id"))
              .setState(value(r, "refund_state"))
              .setPrincipalMinor((Long) r.get("principal_minor"))
              .setEvidenceCompletedAt(value(r, "evidence_completed_at"))
              .setDecidedAt(value(r, "decision_at"))
              .setSubmittedAt(value(r, "submitted_at"))
              .setConfirmedAt(value(r, "confirmed_at"))
              .setFeeBearer(value(r, "fee_bearer"))
              .setBreached(Boolean.TRUE.equals(r.get("breached")));
      if (r.get("sla_policy_version") != null)
        refund
            .setDecisionDueAt(value(r, "decision_due_at"))
            .setSendDueAt(value(r, "send_due_at"))
            .setSlaPolicyVersion(value(r, "sla_policy_version"))
            .setCalendarVersion(value(r, "calendar_version"))
            .setCalendarDigest(value(r, "calendar_hash"))
            .setTzdbVersion(value(r, "tzdb_version"))
            .setSlaSnapshotHash(value(r, "sla_snapshot_hash"))
            .setBusinessCalendarId(value(r, "business_calendar_id"))
            .setBusinessDays(5)
            .setTimezone("Europe/Madrid")
            .setExcludeEvidenceDate(true)
            .setCountingRule("T_PLUS_5_BUSINESS_DATES_SAME_LOCAL_TIME")
            .setDstGapRule("NEXT_VALID_INSTANT")
            .setDstOverlapRule("LATER_OFFSET");
      result.setRefund(refund);
    }
    return result.build();
  }
}
