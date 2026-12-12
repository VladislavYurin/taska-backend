package ru.taska.billing;

import java.time.*;
import java.util.UUID;
import org.springframework.r2dbc.core.DatabaseClient;
import reactor.core.publisher.Mono;
import ru.taska.billing.FinancialLedgerDependencies.*;

/** Invocation is part of verified movement ingestion, never a second money command. */
final class SettlementDisputes {
  private SettlementDisputes() {}

  static Mono<Void> ingest(
      DatabaseClient db, Movement m, UUID fact, EntitlementStore rights, Instant now) {
    if (m.allocationId() == null) return Mono.empty();
    var tenant = m.tenantId();
    var query =
        m.kind() == Kind.CHARGEBACK_REVERSAL
            ? db.sql(
                    """
                     UPDATE taska.settlement_cases c SET state='RESOLVED',outcome='REVERSED',dispute_state='WON',
                       version=version+1,updated_at=now()
                      WHERE c.tenant_id=:t AND c.source_fact_id=:parent AND c.dispute_state='NEEDS_REVIEW'
                      AND (SELECT amount_minor FROM taska.payment_facts WHERE tenant_id=:t AND id=:parent)=
                       (SELECT sum(amount_minor) FROM taska.payment_facts WHERE tenant_id=:t AND parent_fact_id=:parent
                        AND fact_kind='CHARGEBACK_REVERSAL') RETURNING id
                    """)
                .bind("parent", m.parentId())
            : db.sql(
                    """
                     INSERT INTO taska.settlement_cases(tenant_id,payment_fact_id,source_fact_id,invoice_id,kind,state,dispute_state)
                      SELECT a.tenant_id,a.payment_fact_id,:source,a.invoice_id,:kind,'WAITING_EVIDENCE','NEEDS_REVIEW'
                      FROM taska.payment_allocations a WHERE a.tenant_id=:t AND a.id=:allocation AND a.amount_minor>:amount
                      ON CONFLICT(tenant_id,source_fact_id) DO NOTHING RETURNING id
                    """)
                .bind("source", fact)
                .bind(
                    "kind",
                    m.kind() == Kind.CHARGEBACK ? "PARTIAL_CHARGEBACK" : "EXTERNAL_PARTIAL_REFUND")
                .bind("allocation", m.allocationId())
                .bind("amount", m.amountMinor());
    var review =
        m.kind() == Kind.CHARGEBACK_REVERSAL
            ? Mono.<Void>empty()
            : db.sql(
                    """
                    UPDATE taska.disputes d SET state='NEEDS_REVIEW',version=version+1
                    WHERE d.tenant_id=:t AND d.allocation_id=:allocation AND d.state='OPEN'
                      AND EXISTS (SELECT 1 FROM taska.payment_allocations a WHERE a.tenant_id=d.tenant_id AND a.id=d.allocation_id
                        AND a.amount_minor>:amount)
                    """)
                .bind("t", tenant)
                .bind("allocation", m.allocationId())
                .bind("amount", m.amountMinor())
                .then();
    return review
        .then(query.bind("t", tenant).map((r, meta) -> r.get("id", UUID.class)).one())
        .flatMap(
            id ->
                db.sql(
                        """
                         UPDATE taska.subscriptions s SET renewal_enabled=false,autopay_state='DISABLED',
                          version=version+1,updated_at=now()
                         WHERE s.tenant_id=:t AND EXISTS(
                          SELECT 1 FROM taska.settlement_cases c JOIN taska.subscription_periods p ON p.tenant_id=c.tenant_id
                           AND p.invoice_id=c.invoice_id AND (p.source_financial_fact_id=c.payment_fact_id
                            OR EXISTS(SELECT 1 FROM taska.wire_assessments w JOIN taska.payment_settlements d ON d.id=w.decision_id
                              WHERE w.payment_id=c.payment_fact_id AND d.tenant_id=p.tenant_id AND d.coverage_id=p.id))
                          WHERE c.tenant_id=:t AND c.id=:case AND p.status='GRANTED' AND p.starts_at<=:now AND p.ends_at>:now
                            AND NOT EXISTS(SELECT 1 FROM taska.subscription_periods newer WHERE newer.tenant_id=p.tenant_id
                              AND newer.status='GRANTED' AND newer.starts_at<=:now AND newer.ends_at>:now
                              AND (newer.starts_at,newer.id)>(p.starts_at,p.id)))
                        """)
                    .bind("t", tenant)
                    .bind("case", id)
                    .bind("now", now.atOffset(ZoneOffset.UTC))
                    .fetch()
                    .rowsUpdated()
                    .flatMap(count -> count == 1 ? rights.changed(db, tenant) : Mono.empty()));
  }
}
