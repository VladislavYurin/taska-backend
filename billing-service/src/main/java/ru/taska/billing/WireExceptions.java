package ru.taska.billing;

import static ru.taska.api.b2b.v1.WireReconciliationResult.OutcomeValue.*;
import static ru.taska.billing.SettlementCases.*;
import static ru.taska.billing.WireBook.*;

import java.time.*;
import java.util.*;
import org.springframework.r2dbc.core.DatabaseClient;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.billing.WireSettlement.Scope;

/** D238 and D246. Reserve the entire unallocated principal; never send funds from this command. */
final class WireExceptions {
  private final InvoiceStore invoices;
  private final WireReturnCalendar calendar;

  WireExceptions(InvoiceStore invoices, WireReturnCalendar calendar) {
    this.invoices = invoices;
    this.calendar = calendar;
  }

  Mono<Optional<InvoiceStore.Replacement>> prepare(
      UUID tenant, UUID invoice, TenantPaymentState root) {
    if (root.getLifecycle() != Tenant.LifecycleValue.LIFECYCLE_AWAITING_PAYMENT)
      return Mono.just(Optional.empty());
    // An unavailable commercial policy must never prevent reconciliation of a timely transfer.
    return invoices
        .prepareReplacement(tenant, invoice)
        .map(Optional::of)
        .defaultIfEmpty(Optional.empty())
        .onErrorReturn(ru.taska.exception.DomainException.class, Optional.empty());
  }

  Mono<WireReconciliationResult> previous(DatabaseClient db, Scope c) {
    return db.sql(
            """
            SELECT reason,refund_id,replacement_id FROM taska.wire_return_decisions
             WHERE tenant_id=:t AND payment_id=:payment
            """)
        .bind("t", c.tenant())
        .bind("payment", c.payment())
        .fetch()
        .one()
        .flatMap(
            row ->
                entry(db, c.payment())
                    .map(
                        payment -> {
                          var result =
                              WireReconciliationResult.newBuilder()
                                  .setPayment(view(payment))
                                  .setInvoiceId(c.invoice().toString())
                                  .setRefundId(row.get("refund_id").toString())
                                  .setOutcome(
                                      switch ((String) row.get("reason")) {
                                        case "LATE_INITIAL" ->
                                            OUTCOME_LATE_INITIAL_REFUND_AND_REINVOICE;
                                        case "CLOSED_CREATION" ->
                                            OUTCOME_CLOSED_CREATION_REFUND_REQUIRED;
                                        default -> OUTCOME_MANUAL_REVIEW;
                                      });
                          if (row.get("replacement_id") != null)
                            result.setReplacementInvoiceId(row.get("replacement_id").toString());
                          return result.build();
                        }));
  }

  Mono<WireReconciliationResult> initial(
      DatabaseClient db,
      Scope c,
      Map<String, Object> sub,
      Map<String, Object> i,
      FinancialLedger.Fact fact,
      Instant received) {
    var root = c.root();
    var deadline = at(i, "creation_deadline_snapshot");
    if (deadline == null || !root.hasCreationDeadlineAt()) throw conflict();
    if (Instant.parse(root.getCreationDeadlineAt()).isBefore(deadline))
      deadline = Instant.parse(root.getCreationDeadlineAt());
    boolean open =
        root.getLifecycle() == Tenant.LifecycleValue.LIFECYCLE_AWAITING_PAYMENT
            && c.now().isBefore(deadline)
            && root.getCreationOperationId().equals(i.get("root_operation_id").toString())
            && root.getPlanVersionId().equals(i.get("plan_version_id").toString())
            && i.get("selection_generation").equals(sub.get("selection_generation"))
            && i.get("plan_version_id").equals(sub.get("selected_plan_version_id"));
    if (!open) return reserve(db, c, fact, received, "CLOSED_CREATION", null);
    var limit = deadline;
    // Previously matched partials contribute only while they are fully available.
    return db.sql(
            """
            SELECT coalesce(sum(m.amount_minor),0) previous FROM taska.invoice_payment_matches m
             JOIN taska.financial_balances b ON b.tenant_id=m.tenant_id AND b.id=m.payment_fact_id
             JOIN taska.wire_confirmations q ON q.payment_id=m.payment_fact_id AND q.invoice_id=m.invoice_id
             WHERE m.tenant_id=:t AND m.invoice_id=:invoice AND b.unallocated_remaining>=m.amount_minor
               AND NOT EXISTS(SELECT 1 FROM taska.refunds r WHERE r.tenant_id=m.tenant_id AND r.payment_fact_id=m.payment_fact_id)
            """)
        .bind("t", c.tenant())
        .bind("invoice", c.invoice())
        .fetch()
        .one()
        .flatMap(
            row -> {
              long needed =
                  (long) i.get("total_minor") - ((Number) row.get("previous")).longValue();
              if (fact.movement().amountMinor() < needed)
                return reserve(db, c, fact, received, "EXPIRED_PARTIAL", null);
              return replacement(db, c, limit, i)
                  .flatMap(next -> reserve(db, c, fact, received, "LATE_INITIAL", next));
            });
  }

  private Mono<UUID> replacement(
      DatabaseClient db, Scope c, Instant deadline, Map<String, Object> i) {
    return db.sql(
            "SELECT invoice_id FROM taska.wire_replacements WHERE tenant_id=:t AND"
                + " previous_id=:invoice")
        .bind("t", c.tenant())
        .bind("invoice", c.invoice())
        .map((r, m) -> r.get("invoice_id", UUID.class))
        .one()
        .switchIfEmpty(
            Mono.defer(
                () -> {
                  var prepared =
                      c.prepared()
                          .orElseThrow(
                              () ->
                                  CatalogErrors.fail(
                                      ru.taska.exception.DomainStatus.UNAVAILABLE,
                                      "POLICY_NOT_CONFIGURED"));
                  return invoices
                      .replaceWire(db, c.tenant(), c.invoice(), deadline, c.now(), prepared)
                      .flatMap(
                          next ->
                              db.sql(
                                      """
                                      INSERT INTO taska.wire_replacements(tenant_id,invoice_id,previous_id,creation_operation_id)
                                       VALUES(:t,:new,:previous,:operation)
                                      """)
                                  .bind("t", c.tenant())
                                  .bind("new", uuid(next.getId()))
                                  .bind("previous", c.invoice())
                                  .bind("operation", i.get("root_operation_id"))
                                  .fetch()
                                  .rowsUpdated()
                                  .thenReturn(uuid(next.getId())));
                }));
  }

  Mono<WireReconciliationResult> expired(
      DatabaseClient db, Scope c, FinancialLedger.Fact fact, Instant at) {
    return reserve(db, c, fact, at, "EXPIRED_PARTIAL", null);
  }

  private Mono<WireReconciliationResult> reserve(
      DatabaseClient db,
      Scope c,
      FinancialLedger.Fact fact,
      Instant received,
      String reason,
      UUID replacement) {
    var actor = uuid(c.selected().actorId());
    var evidence = c.payload().hasEvidenceId() ? uuid(c.payload().getEvidenceId()) : c.payment();
    return db.sql(
            """
            SELECT k.id,b.unallocated_remaining,coalesce(encode(e.digest,'hex'),:digest) digest
             FROM taska.settlement_cases k JOIN taska.financial_balances b
               ON b.tenant_id=k.tenant_id AND b.id=k.payment_fact_id
             LEFT JOIN taska.wire_evidence_refinements e ON e.payment_id=k.payment_fact_id AND e.id=:proof
             WHERE k.tenant_id=:t AND k.source_fact_id=:payment AND k.state IN ('OPEN','WAITING_EVIDENCE','RETURN_REQUIRED')
               AND (k.assigned_to IS NULL OR k.assigned_to=:actor) FOR UPDATE OF k
            """)
        .bind("t", c.tenant())
        .bind("payment", c.payment())
        .bind("actor", actor)
        .bind("proof", evidence)
        .bind("digest", fact.movement().evidenceDigest())
        .fetch()
        .one()
        .switchIfEmpty(Mono.error(conflict()))
        .flatMap(
            row -> {
              var caseId = (UUID) row.get("id");
              var amount = ((Number) row.get("unallocated_remaining")).longValue();
              var proof = (String) row.get("digest");
              var request =
                  ManageSettlementCaseRequest.newBuilder()
                      .setEvidenceId(evidence.toString())
                      .setEvidenceSha256(proof)
                      .setPayerReferenceSha256(hash(fact.movement().payerRef()))
                      .build();
              var command =
                  new Command(
                      c.tenant(),
                      caseId,
                      UUID.randomUUID(),
                      actor,
                      c.selected(),
                      request,
                      digest(proof),
                      c.now());
              return SettlementReturns.reserve(db, command, fact, amount, calendar)
                  .then(
                      db.sql(
                              """
                              UPDATE taska.settlement_cases SET version=version+1, updated_at=:now, state='RETURN_IN_PROGRESS',
                                invoice_id=:invoice,kind='LATE',assigned_to=:actor,evidence_id=:proof,evidence_hash=:digest,verified_occurrence=:instant
                               WHERE tenant_id=:t AND id=:id
                              """)
                          .bind("now", offset(c.now()))
                          .bind("invoice", c.invoice())
                          .bind("actor", actor)
                          .bind("proof", evidence)
                          .bind("digest", digest(proof))
                          .bind("instant", offset(received))
                          .bind("t", c.tenant())
                          .bind("id", caseId)
                          .fetch()
                          .rowsUpdated())
                  .then(
                      db.sql(
                              """
                              INSERT INTO taska.wire_return_decisions(tenant_id,payment_id,invoice_id,refund_id,replacement_id,reason,actor_id,decided_at)
                               SELECT tenant_id,payment_fact_id,:invoice,id,nullif(:next,'')::uuid,:reason,:actor,:now FROM taska.refunds
                                WHERE tenant_id=:t AND case_id=:id
                              """)
                          .bind("invoice", c.invoice())
                          .bind("next", replacement == null ? "" : replacement.toString())
                          .bind("reason", reason)
                          .bind("actor", actor)
                          .bind("now", offset(c.now()))
                          .bind("t", c.tenant())
                          .bind("id", caseId)
                          .fetch()
                          .rowsUpdated())
                  .then(previous(db, c))
                  .switchIfEmpty(Mono.error(conflict()));
            });
  }
}
