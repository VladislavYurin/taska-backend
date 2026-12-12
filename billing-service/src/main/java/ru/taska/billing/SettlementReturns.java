package ru.taska.billing;

import static ru.taska.billing.CatalogErrors.*;
import static ru.taska.billing.SettlementCases.*;

import java.time.*;
import java.util.*;
import org.springframework.r2dbc.core.DatabaseClient;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.billing.FinancialLedgerDependencies.*;

/** Reservation and proof of return. This code never initiates a transfer. */
final class SettlementReturns {
  private SettlementReturns() {}

  static Mono<Void> reserve(
      DatabaseClient db,
      Command c,
      FinancialLedger.Fact fact,
      long remaining,
      WireReturnCalendar calendar) {
    var m = fact.movement();
    var q = c.request();
    var digest = digest(q.getEvidenceSha256());
    var evidence = uuid(q.getEvidenceId());
    if (m.source().method() == Method.WIRE) verifyPayer(m, q);
    if (remaining <= 0) throw conflict();
    var wire =
        m.source().method() == Method.WIRE
            ? calendar.snapshot(c.now(), m.source().environment())
            : null;
    var insert =
        db.sql(
                """
                INSERT INTO taska.refunds(id,tenant_id,case_id,payment_fact_id,principal_minor,currency,method,state,
                 evidence_completed_at,evidence_id,evidence_digest,decision_due_at,send_due_at,fee_bearer,
                 sla_policy_version,business_calendar_id,calendar_version,calendar_hash,tzdb_version,sla_snapshot_hash)
                VALUES (:id,:t,:case,:payment,:amount,:currency,:method,'REQUESTED',:now,:evidence,:digest,:due,:due,'TASKA',
                 :policy,:calendar,:version,:hash,:tzdb,:snapshot)
                """)
            .bind("id", UUID.randomUUID())
            .bind("t", c.tenant())
            .bind("case", c.id())
            .bind("payment", fact.id())
            .bind("amount", remaining)
            .bind("currency", m.currency().name())
            .bind("method", m.source().method().name())
            .bind("now", c.utc())
            .bind("evidence", evidence)
            .bind("digest", digest);
    if (wire != null)
      insert =
          insert
              .bind("due", wire.deadline().atOffset(ZoneOffset.UTC))
              .bind("policy", WireReturnCalendar.POLICY)
              .bind("calendar", wire.id())
              .bind("version", wire.version())
              .bind("hash", wire.calendarHash())
              .bind("tzdb", wire.tzdb())
              .bind("snapshot", wire.hash());
    else
      insert =
          insert
              .bindNull("due", OffsetDateTime.class)
              .bindNull("policy", String.class)
              .bindNull("calendar", String.class)
              .bindNull("version", String.class)
              .bindNull("hash", byte[].class)
              .bindNull("tzdb", String.class)
              .bindNull("snapshot", byte[].class);
    return db.sql(
            """
            SELECT id FROM taska.settlement_cases WHERE tenant_id=:t AND payment_fact_id=:payment AND dispute_state='NEEDS_REVIEW' LIMIT 1
            """)
        .bind("t", c.tenant())
        .bind("payment", fact.id())
        .fetch()
        .one()
        .flatMap(row -> Mono.<Void>error(conflict()))
        .then(insert.fetch().rowsUpdated())
        .then();
  }

  static Mono<Void> decide(DatabaseClient db, Command c, boolean approve) {
    if (!approve
        && !Set.of("PAYER_NOT_VERIFIED", "DUPLICATE_REQUEST", "INVALID_BANK_DETAILS", "LEGAL_HOLD")
            .contains(c.request().getReasonCode())) throw invalid();
    return changed(
        db.sql(
                """
                UPDATE taska.refunds SET state=:state,decision_at=:now
                 WHERE tenant_id=:t AND case_id=:case AND state='REQUESTED'
                """)
            .bind("state", approve ? "APPROVED" : "REJECTED"),
        c);
  }

  static Mono<Void> submitted(DatabaseClient db, Command c) {
    return changed(
        db.sql(
                """
                UPDATE taska.refunds r SET state='SUBMITTED',submitted_at=:now,submission_reference_hash=:reference
                 WHERE r.tenant_id=:t AND r.case_id=:case AND r.state='APPROVED'
                 AND NOT EXISTS(SELECT 1 FROM taska.settlement_cases d WHERE d.tenant_id=:t AND d.payment_fact_id=r.payment_fact_id AND d.dispute_state='NEEDS_REVIEW')
                 AND EXISTS(SELECT 1 FROM taska.financial_balances b WHERE b.tenant_id=:t AND b.id=r.payment_fact_id AND b.unallocated_remaining=r.principal_minor-r.offset_minor)
                """)
            .bind("reference", digest(c.request().getSubmissionReferenceSha256())),
        c);
  }

  static Mono<String> reconcile(DatabaseClient db, Command c) {
    var fact = uuid(c.request().getOutgoingFactId());
    var confirmed =
        db.sql(
                """
                UPDATE taska.refunds r SET state='CONFIRMED',confirmed_at=:now,confirmed_fact_id=f.id
                 FROM taska.payment_facts f WHERE r.tenant_id=:t AND r.case_id=:case AND r.state='SUBMITTED'
                  AND f.tenant_id=r.tenant_id AND f.id=:fact AND f.parent_fact_id=r.payment_fact_id AND f.fact_kind='REFUND'
                  AND f.allocation_id IS NULL AND f.amount_minor=r.principal_minor-r.offset_minor AND f.currency=r.currency
                  AND sha256(convert_to(f.external_fact_id,'UTF8'))=r.submission_reference_hash
                  AND f.verified_at<=:now AND f.observed_at<=:now AND coalesce(f.occurred_at,f.occurred_not_before)<=:now
                 RETURNING 'RETURN_CONFIRMED' AS outcome
                """)
            .bind("fact", fact)
            .bind("t", c.tenant())
            .bind("case", c.id())
            .bind("now", c.utc())
            .map((r, m) -> r.get("outcome", String.class))
            .one();
    var external =
        db.sql(
                """
                UPDATE taska.refunds r SET offset_minor=r.offset_minor+f.amount_minor,adjustment_fact_id=f.id,
                  state=CASE WHEN f.amount_minor=r.principal_minor-r.offset_minor THEN 'REJECTED' ELSE r.state END,
                  decision_at=CASE WHEN f.amount_minor=r.principal_minor-r.offset_minor THEN coalesce(r.decision_at,:now) ELSE r.decision_at END
                 FROM taska.payment_facts f JOIN taska.financial_balances b ON b.tenant_id=f.tenant_id AND b.id=f.parent_fact_id
                 WHERE r.tenant_id=:t AND r.case_id=:case AND r.state IN ('REQUESTED','APPROVED')
                  AND f.tenant_id=r.tenant_id AND f.id=:fact AND f.parent_fact_id=r.payment_fact_id
                  AND f.fact_kind='CHARGEBACK' AND f.allocation_id IS NULL AND f.verified_at<=:now
                  AND f.currency=r.currency AND f.observed_at<=:now AND coalesce(f.occurred_at,f.occurred_not_before)<=:now
                  AND f.refund_offset_before=r.offset_minor
                  -- guard_refund checks this balance against the new offset. Subtract first so
                  -- even a rejected candidate never has to add two unchecked bigint values.
                  AND f.amount_minor<=r.principal_minor-r.offset_minor
                  AND b.unallocated_remaining<=r.principal_minor-r.offset_minor-f.amount_minor
                  AND NOT EXISTS(SELECT 1 FROM taska.payment_facts x WHERE x.tenant_id=f.tenant_id
                                 AND x.parent_fact_id=f.id AND x.fact_kind='CHARGEBACK_REVERSAL')
                 RETURNING CASE WHEN r.state='REJECTED' THEN 'EXTERNAL_DEBIT' ELSE 'ADJUSTED' END AS outcome
                """)
            .bind("fact", fact)
            .bind("t", c.tenant())
            .bind("case", c.id())
            .bind("now", c.utc())
            .map((r, m) -> r.get("outcome", String.class))
            .one();
    return confirmed.switchIfEmpty(external).switchIfEmpty(Mono.error(conflict()));
  }

  private static Mono<Void> changed(DatabaseClient.GenericExecuteSpec q, Command c) {
    return q.bind("t", c.tenant())
        .bind("case", c.id())
        .bind("now", c.utc())
        .fetch()
        .rowsUpdated()
        .flatMap(n -> n == 1 ? Mono.empty() : Mono.error(conflict()));
  }
}
