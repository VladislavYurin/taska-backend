package ru.taska.billing;

import static ru.taska.api.b2b.v1.WireReconciliationResult.OutcomeValue.*;
import static ru.taska.billing.CatalogErrors.*;
import static ru.taska.billing.SettlementCases.*;
import static ru.taska.billing.WireBook.*;

import java.time.*;
import java.util.*;
import org.springframework.r2dbc.core.DatabaseClient;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.billing.FinancialLedgerDependencies.*;
import ru.taska.security.tenant.VerifiedTenantContext;

/** One authorized transaction: subscription, invoice and all contributing bank movements. */
final class WireSettlement {
  private final PaymentSettlement settlement;
  private final FinancialLedger ledger;

  private final WireExceptions exceptions;

  WireSettlement(
      PaymentSettlement settlement,
      FinancialLedger ledger,
      InvoiceStore invoices,
      WireReturnCalendar calendar) {
    this.exceptions = new WireExceptions(invoices, calendar);
    this.settlement = settlement;
    this.ledger = ledger;
  }

  Mono<Optional<InvoiceStore.Replacement>> prepare(
      UUID tenant, UUID invoice, TenantPaymentState state) {
    return exceptions.prepare(tenant, invoice, state);
  }

  record Scope(
      UUID tenant,
      UUID invoice,
      UUID payment,
      VerifiedTenantContext selected,
      TenantPaymentState root,
      Instant now,
      ConfirmWireReceiptRequest payload,
      Optional<InvoiceStore.Replacement> prepared) {}

  private record Contribution(
      UUID payment, Instant received, long amount, long available, boolean reserved) {}

  Mono<WireReconciliationResult> confirm(DatabaseClient db, Scope scope) {
    var q = scope.payload();
    if (!q.getConfirmed()
        || q.hasExpectedInvoiceId() && !uuid(q.getExpectedInvoiceId()).equals(scope.invoice()))
      throw invalid();
    opaque(q.getEvidenceReference(), 300);
    return settlement
        .lockSubscription(db, scope.tenant())
        .flatMap(
            s ->
                settlement
                    .lockInvoice(db, scope.tenant(), scope.invoice())
                    .flatMap(
                        i -> {
                          if (!"EUR".equals(i.get("currency"))) throw conflict();
                          return db.sql(
                                  """
                                   SELECT f.id FROM taska.payment_facts f WHERE f.tenant_id=:t AND
                                    (f.id=:payment OR EXISTS(SELECT 1 FROM taska.invoice_payment_matches m
                                      WHERE m.tenant_id=:t AND m.payment_fact_id=f.id AND m.invoice_id=:invoice))
                                    ORDER BY f.id FOR UPDATE
                                  """)
                              .bind("t", scope.tenant())
                              .bind("payment", scope.payment())
                              .bind("invoice", scope.invoice())
                              .fetch()
                              .all()
                              .then()
                              .then(entry(db, scope.payment()))
                              .flatMap(
                                  row -> {
                                    if (!scope.tenant().equals(row.get("company_id"))
                                        || !scope.invoice().equals(row.get("invoice_id")))
                                      throw conflict();
                                    return decision(db, scope.payment())
                                        .flatMap(previous -> result(db, scope, previous))
                                        .switchIfEmpty(
                                            exceptions
                                                .previous(db, scope)
                                                .switchIfEmpty(
                                                    Mono.defer(
                                                        () -> process(db, scope, s, i, row))));
                                  });
                        }));
  }

  Mono<PaymentSettlementResult> decision(DatabaseClient db, UUID payment) {
    return db.sql(
            """
            SELECT d.response FROM taska.wire_assessments w JOIN taska.payment_settlements d ON d.id=w.decision_id
             WHERE w.payment_id=:payment
            """)
        .bind("payment", payment)
        .map((r, m) -> PaymentSettlement.parse(r.get("response", String.class)))
        .one();
  }

  private Mono<Instant> exact(DatabaseClient db, Scope c, Map<String, Object> r) {
    if (c.payload().hasEvidenceId())
      return db.sql(
              """
               SELECT occurred_at,evidence_ref FROM taska.wire_evidence_refinements
                WHERE payment_id=:payment AND id=:proof AND payer_ref=:payer
              """)
          .bind("payment", c.payment())
          .bind("proof", uuid(c.payload().getEvidenceId()))
          .bind("payer", r.get("payer_ref"))
          .fetch()
          .one()
          .switchIfEmpty(Mono.error(conflict()))
          .map(
              e -> {
                if (!c.payload().getEvidenceReference().equals(e.get("evidence_ref")))
                  throw conflict();
                return at(e, "occurred_at");
              });
    if (!c.payload().getEvidenceReference().equals(r.get("evidence_ref"))) throw conflict();
    return Mono.justOrEmpty(at(r, "occurred_at"));
  }

  private Mono<WireReconciliationResult> process(
      DatabaseClient db,
      Scope c,
      Map<String, Object> s,
      Map<String, Object> i,
      Map<String, Object> r) {
    if (r.get("confirmed_at") != null) {
      if (!c.now().isAfter(at(i, "payable_until"))) return result(db, c, OUTCOME_PARTIAL_WAITING);
      return exact(db, c, r)
          .switchIfEmpty(Mono.error(conflict()))
          .flatMap(
              at ->
                  ledger
                      .fact(db, c.tenant(), c.payment())
                      .flatMap(fact -> exceptions.expired(db, c, fact, at)));
    }
    // A transfer for a PSP-only invoice is a real receipt but cannot authorize a second payment.
    if (!"WIRE".equals(i.get("method"))) return review(db, c, OUTCOME_MANUAL_REVIEW, true);
    if (!Set.of("OPEN", "PARTIALLY_PAID").contains(i.get("state")))
      return review(db, c, OUTCOME_MANUAL_REVIEW, true);
    if ("PREPARED".equals(s.get("change_state"))
        || s.get("active_plan_change_id") != null && !"PLAN_CHANGE".equals(i.get("purpose")))
      return review(db, c, OUTCOME_MANUAL_REVIEW, false);
    return exact(db, c, r)
        .flatMap(
            received ->
                ledger
                    .fact(db, c.tenant(), c.payment())
                    .flatMap(
                        fact -> {
                          var m = fact.movement();
                          if (m.source().method() != Method.WIRE
                              || m.kind() != Kind.PAYMENT
                              || m.currency() != FinancialLedgerDependencies.Currency.EUR
                              || received.isAfter(c.now())
                              || !m.payerRef().equals(r.get("payer_ref"))) throw conflict();
                          if (i.get("replaces_invoice_id") != null
                              && received.isBefore(at(i, "issued_at")))
                            return review(db, c, OUTCOME_MANUAL_REVIEW, true);
                          // D246 outranks D247 for a late top-up. A partial received after the
                          // deadline is returnable even if a previous partial was waiting.
                          if ("RENEWAL".equals(i.get("purpose"))
                              && received.isAfter(at(i, "payable_until"))
                              && m.amountMinor() < (long) i.get("total_minor"))
                            return exceptions.expired(db, c, fact, received);
                          var current = reviewed(c, m, received);
                          var denial = settlement.eligibility(c.root(), s, i, current, true);
                          if (denial != null) {
                            if ("INITIAL".equals(i.get("purpose"))
                                && Set.of(
                                        "PAYMENT_AFTER_DEADLINE",
                                        "TENANT_NOT_ELIGIBLE",
                                        "INITIAL_PAYMENT_NOT_ELIGIBLE",
                                        "INVOICE_ALREADY_CLOSED")
                                    .contains(denial))
                              return exceptions.initial(db, c, s, i, fact, received);
                            return review(db, c, OUTCOME_MANUAL_REVIEW, false);
                          }
                          return db.sql(
                                  """
                                  SELECT f.id FROM taska.payment_facts f WHERE f.tenant_id=:t AND f.id=:payment AND NOT EXISTS(
                                   SELECT 1 FROM taska.refunds r WHERE r.tenant_id=f.tenant_id AND r.payment_fact_id=f.id)
                                   AND NOT EXISTS(SELECT 1 FROM taska.payment_facts d WHERE d.tenant_id=f.tenant_id AND d.parent_fact_id=f.id)
                                  """)
                              .bind("t", c.tenant())
                              .bind("payment", c.payment())
                              .fetch()
                              .one()
                              .switchIfEmpty(Mono.error(conflict()))
                              .then(
                                  db.sql(
                                          """
                                          INSERT INTO taska.wire_confirmations(payment_id,invoice_id,evidence_id,evidence_ref,occurred_at,confirmed_by,confirmed_at)
                                           VALUES(:payment,:invoice,nullif(:evidence,'')::uuid,:proof,:instant,:actor,:now)
                                          """)
                                      .bind("payment", c.payment())
                                      .bind("invoice", c.invoice())
                                      .bind("evidence", c.payload().getEvidenceId())
                                      .bind("proof", c.payload().getEvidenceReference())
                                      .bind("instant", offset(received))
                                      .bind("actor", uuid(c.selected().actorId()))
                                      .bind("now", offset(c.now()))
                                      .fetch()
                                      .rowsUpdated())
                              .then(ledger.matchConfirmed(db, c.tenant(), c.payment(), c.invoice()))
                              .then(contributors(db, c))
                              .flatMap(
                                  rows -> {
                                    long sum = 0;
                                    var latest = received;
                                    for (var item : rows) {
                                      if (item.received() == null
                                          || item.reserved()
                                          || item.available() < item.amount()) throw conflict();
                                      if (item.received().isAfter(latest)) latest = item.received();
                                      sum = Math.addExact(sum, item.amount());
                                    }
                                    if (sum < (Long) i.get("total_minor"))
                                      return review(db, c, OUTCOME_PARTIAL_WAITING, false);
                                    if (sum != (Long) i.get("total_minor")) throw conflict();
                                    var binding =
                                        new FinancialLedger.Fact(fact.id(), reviewed(c, m, latest));
                                    if (settlement.eligibility(
                                            c.root(), s, i, binding.movement(), true)
                                        != null) throw conflict();
                                    var allocation =
                                        Flux.fromIterable(rows)
                                            .concatMap(
                                                item ->
                                                    ledger
                                                        .matchConfirmed(
                                                            db,
                                                            c.tenant(),
                                                            item.payment(),
                                                            c.invoice())
                                                        .flatMap(
                                                            match ->
                                                                ledger.allocateConfirmed(
                                                                    db, c.tenant(), match)))
                                            .then();
                                    return settlement
                                        .complete(
                                            db,
                                            c.tenant(),
                                            c.selected(),
                                            c.root(),
                                            s,
                                            i,
                                            binding,
                                            latest.isAfter(at(i, "payable_until"))
                                                ? "LATE_WIRE_RENEWAL"
                                                : "WIRE_AGGREGATE_VERIFIED",
                                            allocation)
                                        .flatMap(
                                            decision ->
                                                link(db, c, decision, rows.size())
                                                    .then(result(db, c, decision)));
                                  });
                        }))
        .switchIfEmpty(Mono.defer(() -> review(db, c, OUTCOME_MANUAL_REVIEW, false)));
  }

  private Movement reviewed(Scope c, Movement m, Instant at) {
    return new Movement(
        c.tenant(),
        m.source(),
        Kind.PAYMENT,
        null,
        null,
        m.amountMinor(),
        m.currency(),
        new Occurrence(Precision.EXACT, at, null, null),
        m.observedAt(),
        c.now(),
        uuid(c.selected().actorId()),
        m.payerRef(),
        m.evidenceRef(),
        m.evidenceDigest());
  }

  private Mono<List<Contribution>> contributors(DatabaseClient db, Scope c) {
    return db.sql(
            """
            SELECT m.payment_fact_id,m.amount_minor,b.unallocated_remaining,w.occurred_at,
             EXISTS(SELECT 1 FROM taska.refunds r WHERE r.tenant_id=m.tenant_id AND r.payment_fact_id=m.payment_fact_id) reserved
            FROM taska.invoice_payment_matches m
             JOIN taska.financial_balances b ON b.tenant_id=m.tenant_id AND b.id=m.payment_fact_id
             LEFT JOIN taska.wire_confirmations w ON w.payment_id=m.payment_fact_id AND w.invoice_id=m.invoice_id
            WHERE m.tenant_id=:t AND m.invoice_id=:invoice ORDER BY m.payment_fact_id
            """)
        .bind("t", c.tenant())
        .bind("invoice", c.invoice())
        .fetch()
        .all()
        .map(
            r ->
                new Contribution(
                    (UUID) r.get("payment_fact_id"),
                    at(r, "occurred_at"),
                    (Long) r.get("amount_minor"),
                    ((Number) r.get("unallocated_remaining")).longValue(),
                    (Boolean) r.get("reserved")))
        .collectList();
  }

  private Mono<Void> link(DatabaseClient db, Scope c, PaymentSettlementResult decision, int count) {
    return db.sql(
            """
            INSERT INTO taska.wire_assessments(payment_id,decision_id,allocated_minor)
             SELECT payment_fact_id,:decision,amount_minor FROM taska.payment_allocations WHERE tenant_id=:t AND invoice_id=:invoice
            """)
        .bind("decision", uuid(decision.getDecisionId()))
        .bind("t", c.tenant())
        .bind("invoice", c.invoice())
        .fetch()
        .rowsUpdated()
        .flatMap(n -> n == count ? Mono.empty() : Mono.error(conflict()))
        .then(
            db.sql(
                    """
                    UPDATE taska.settlement_cases c SET invoice_id=:invoice,version=version+1,updated_at=:now,
                      kind=CASE WHEN b.unallocated_remaining>0 THEN 'OVERPAYMENT' ELSE 'REVIEW' END,
                      state=CASE WHEN b.unallocated_remaining>0 THEN 'RETURN_REQUIRED' ELSE 'RESOLVED' END,
                      outcome=CASE WHEN b.unallocated_remaining=0 THEN 'APPLIED' END
                     FROM taska.payment_allocations a JOIN taska.financial_balances b ON b.tenant_id=a.tenant_id AND b.id=a.payment_fact_id
                     WHERE a.tenant_id=:t AND a.invoice_id=:invoice AND c.tenant_id=:t AND c.source_fact_id=a.payment_fact_id
                    """)
                .bind("invoice", c.invoice())
                .bind("t", c.tenant())
                .bind("now", offset(c.now()))
                .fetch()
                .rowsUpdated())
        .then();
  }

  private Mono<WireReconciliationResult> review(
      DatabaseClient db, Scope c, WireReconciliationResult.OutcomeValue outcome, boolean required) {
    return db.sql(
            """
            UPDATE taska.settlement_cases SET invoice_id=:invoice,version=version+1,updated_at=:now,
             kind=:kind,state=:state WHERE tenant_id=:t AND source_fact_id=:payment AND state IN ('OPEN','WAITING_EVIDENCE')
            """)
        .bind("t", c.tenant())
        .bind("payment", c.payment())
        .bind("invoice", c.invoice())
        .bind("now", offset(c.now()))
        .bind("kind", outcome == OUTCOME_PARTIAL_WAITING ? "PARTIAL" : required ? "LATE" : "REVIEW")
        .bind(
            "state",
            outcome == OUTCOME_PARTIAL_WAITING
                ? "OPEN"
                : required ? "RETURN_REQUIRED" : "WAITING_EVIDENCE")
        .fetch()
        .rowsUpdated()
        .then(result(db, c, outcome));
  }

  private Mono<WireReconciliationResult> result(
      DatabaseClient db, Scope c, PaymentSettlementResult d) {
    return entry(db, c.payment())
        .map(
            row -> {
              var v = view(row);
              return WireReconciliationResult.newBuilder()
                  .setPayment(v)
                  .setInvoiceId(c.invoice().toString())
                  .setPeriodId(d.getCoverageId())
                  .setOutcome(
                      "LATE_WIRE_RENEWAL".equals(d.getReasonCode())
                          ? OUTCOME_LATE_RENEWAL_NEW_PERIOD
                          : "0".equals(v.getUnallocated().getAmountMinor())
                              ? OUTCOME_PAID
                              : OUTCOME_EXCESS_REFUND_REQUIRED)
                  .build();
            });
  }

  private Mono<WireReconciliationResult> result(
      DatabaseClient db, Scope c, WireReconciliationResult.OutcomeValue outcome) {
    return entry(db, c.payment())
        .map(
            row ->
                WireReconciliationResult.newBuilder()
                    .setPayment(view(row))
                    .setInvoiceId(c.invoice().toString())
                    .setOutcome(outcome)
                    .build());
  }
}
