package ru.taska.billing;

import static ru.taska.billing.CatalogErrors.*;
import static ru.taska.billing.SettlementCases.*;
import static ru.taska.billing.WireBook.*;

import java.time.*;
import java.time.temporal.ChronoUnit;
import java.util.*;
import java.util.function.Function;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.billing.FinancialLedgerDependencies.*;
import ru.taska.exception.DomainStatus;
import ru.taska.security.tenant.*;

final class WireReceipts {
  private final WireAccess access;
  private final ExcessRefunds excess;
  private final WirePolicy policy;
  private final FinancialLedger ledger;
  private final PaymentSettlement settlement;
  private final WireSettlement wires;
  private final PaymentSettlementDependencies.TenantAuthority tenants;
  private final SubscriptionStore subscriptions;
  private final DatabaseClient global;
  private final TransactionalOperator transactions;
  private final Clock clock;
  private final String account;
  private final String environment;

  WireReceipts(
      WireAccess access,
      FinancialLedger ledger,
      SubscriptionStore subscriptions,
      PaymentSettlement settlement,
      PaymentSettlementDependencies.TenantAuthority tenants,
      DatabaseClient global,
      TransactionalOperator transactions,
      Clock clock,
      String account,
      String environment,
      InvoiceStore invoices,
      WireReturnCalendar calendar,
      WirePolicy policy,
      ExcessRefunds excess) {
    this.excess = excess;
    this.policy = policy;
    this.access = access;
    this.ledger = ledger;
    this.subscriptions = subscriptions;
    this.settlement = settlement;
    this.tenants = tenants;
    this.global = global;
    this.transactions = transactions;
    this.clock = clock;
    this.account = account;
    this.environment = environment;
    this.wires = new WireSettlement(settlement, ledger, invoices, calendar);
  }

  private Instant now() {
    return clock.instant().truncatedTo(ChronoUnit.MICROS);
  }

  private Environment configured(String ref) {
    if (account.isBlank() || !Set.of("LIVE", "SANDBOX").contains(environment))
      throw fail(DomainStatus.FAILED_PRECONDITION, "POLICY_NOT_CONFIGURED");
    if (!account.equals(ref))
      throw fail(DomainStatus.FAILED_PRECONDITION, "PAYMENT_BINDING_MISMATCH");
    return Environment.valueOf(environment);
  }

  Mono<PaymentFactPage> list(ListWireReceiptsRpcRequest request) {
    return access
        .current("listWireReceipts", false)
        .flatMap(actor -> rows(global, request.getPage(), false))
        .map(
            rows -> {
              int max = limit(request.getPage());
              var page = PaymentFactPage.newBuilder();
              rows.stream().limit(max).map(WireBook::view).forEach(page::addItems);
              if (rows.size() > max) page.setNextCursor(page.getItems(max - 1).getId());
              return page.build();
            });
  }

  Mono<UnmatchedWireReceiptPage> unmatched(ListUnmatchedWireReceiptsRpcRequest request) {
    return access
        .current("listUnmatchedWireReceipts", false)
        .flatMap(actor -> rows(global, request.getPage(), true))
        .map(
            rows -> {
              int max = limit(request.getPage());
              var page = UnmatchedWireReceiptPage.newBuilder();
              rows.stream().limit(max).map(WireBook::unmatched).forEach(page::addItems);
              if (rows.size() > max) page.setNextCursor(page.getItems(max - 1).getId());
              return page.build();
            });
  }

  Mono<UnmatchedWireReceipt> unknown(RecordUnmatchedWireReceiptRpcRequest request) {
    return access
        .current("recordUnmatchedWireReceipt", true)
        .flatMap(actor -> policy.current().flatMap(settings -> unknown(actor, settings, request)));
  }

  private Mono<UnmatchedWireReceipt> unknown(
      WireAccess.Actor actor,
      WirePolicy.Snapshot settings,
      RecordUnmatchedWireReceiptRpcRequest request) {
    var q = request.getPayload();
    var env = configured(q.getProviderAccountId());
    digest(q.getEvidenceDigest());
    var source =
        RecordWireReceiptRequest.newBuilder()
            .setBankReference(q.getBankReference())
            .setAmount(q.getAmount())
            .setProviderAccountId(q.getProviderAccountId())
            .setEvidenceReference(q.getEvidenceReference())
            .setOccurredPrecision(q.getOccurredPrecision());
    if (q.hasPayerRef()) source.setPayerRef(opaque(q.getPayerRef(), 200));
    if (q.hasOccurredAt()) source.setOccurredAt(q.getOccurredAt());
    if (q.hasOccurredBefore()) source.setOccurredBefore(q.getOccurredBefore());
    if (q.hasOccurredNotBefore()) source.setOccurredNotBefore(q.getOccurredNotBefore());
    return transactions.transactional(
        command(
            global,
            actor,
            request.getMutation(),
            q,
            UnmatchedWireReceipt.parser(),
            UnmatchedWireReceipt::getId,
            () ->
                WireBook.record(
                        global,
                        source.build(),
                        actor,
                        null,
                        env,
                        ledger,
                        now(),
                        q.getEvidenceDigest(),
                        settings.reconciliationSeconds())
                    .flatMap(v -> entry(global, uuid(v.getId())))
                    .map(WireBook::unmatched)));
  }

  Mono<PaymentFact> assign(AssignUnmatchedWireReceiptRpcRequest request) {
    return access
        .current("assignUnmatchedWireReceipt", true)
        .flatMap(
            actor -> {
              var q = request.getPayload();
              UUID receipt = uuid(request.getReceiptId()), invoice = uuid(q.getInvoiceId());
              if (!q.getConfirmed()) throw invalid();
              var assignment =
                  new Assignment(
                      actor.id(),
                      receipt,
                      invoice,
                      opaque(q.getPayerRef(), 200),
                      opaque(q.getEvidenceReference(), 200),
                      digest(q.getEvidenceDigest()));
              return route(invoice)
                  .flatMap(
                      tenant ->
                          access
                              .selected(actor, tenant)
                              .flatMap(
                                  selected ->
                                      within(
                                          selected,
                                          db ->
                                              command(
                                                  db,
                                                  actor,
                                                  request.getMutation(),
                                                  request.toBuilder().clearContext().build(),
                                                  PaymentFact.parser(),
                                                  PaymentFact::getId,
                                                  () -> assignLocked(db, tenant, assignment)))));
            });
  }

  private Mono<UUID> route(UUID invoice) {
    return global
        .sql("SELECT company_id FROM taska.wire_invoice_routes WHERE invoice_id=:invoice")
        .bind("invoice", invoice)
        .map((r, m) -> r.get("company_id", UUID.class))
        .one()
        .switchIfEmpty(Mono.error(fail(DomainStatus.NOT_FOUND, "RESOURCE_NOT_FOUND")));
  }

  private record Assignment(
      UUID actor, UUID receipt, UUID invoice, String payer, String proof, byte[] digest) {}

  private Mono<PaymentFact> assignLocked(DatabaseClient db, UUID tenant, Assignment a) {
    return settlement
        .lockSubscription(db, tenant)
        .then(settlement.lockInvoice(db, tenant, a.invoice()))
        .flatMap(
            i -> {
              if (!"EUR".equals(i.get("currency"))) throw conflict();
              return lock(db, "wire-evidence:" + a.receipt()).then(entry(db, a.receipt()));
            })
        .flatMap(
            r -> {
              var env = configured((String) r.get("account_ref"));
              if (r.get("invoice_id") != null
                  || !env.name().equals(r.get("environment"))
                  || r.get("payer_ref") != null && !a.payer().equals(r.get("payer_ref")))
                throw conflict();
              var now = now();
              var occurrence =
                  new Occurrence(
                      Precision.valueOf((String) r.get("occurred_precision")),
                      at(r, "occurred_at"),
                      at(r, "occurred_not_before"),
                      at(r, "occurred_before"));
              var movement =
                  new Movement(
                      tenant,
                      new Source(
                          "WIRE",
                          hash((String) r.get("account_ref")),
                          env,
                          (String) r.get("bank_reference"),
                          Method.WIRE),
                      Kind.PAYMENT,
                      null,
                      null,
                      (Long) r.get("amount_minor"),
                      FinancialLedgerDependencies.Currency.EUR,
                      occurrence,
                      at(r, "observed_at"),
                      now,
                      a.actor(),
                      a.payer(),
                      hash((String) r.get("evidence_ref")),
                      (String) r.get("document_digest"));
              return db.sql(
                      "SELECT 1 FROM taska.wire_evidence_refinements WHERE payment_id=:id AND"
                          + " payer_ref<>:payer LIMIT 1")
                  .bind("id", a.receipt())
                  .bind("payer", a.payer())
                  .fetch()
                  .one()
                  .flatMap(x -> Mono.<Void>error(conflict()))
                  .then(ledger.assignWire(db, tenant, movement, a.receipt()))
                  .then(
                      db.sql(
                              """
                              INSERT INTO taska.wire_assignments(payment_id,company_id,invoice_id,payer_ref,evidence_ref,
                                evidence_digest,assigned_by,assigned_at)
                               VALUES(:id,:t,:invoice,:payer,:proof,:digest,:actor,:now)
                              """)
                          .bind("id", a.receipt())
                          .bind("t", tenant)
                          .bind("invoice", a.invoice())
                          .bind("payer", a.payer())
                          .bind("proof", a.proof())
                          .bind("digest", a.digest())
                          .bind("actor", a.actor())
                          .bind("now", offset(now))
                          .fetch()
                          .rowsUpdated())
                  .then(entry(db, a.receipt()))
                  .map(WireBook::view)
                  .flatMap(v -> bindCase(db, v, tenant, a.invoice()).thenReturn(v));
            });
  }

  Mono<PaymentFact> record(RecordWireReceiptRpcRequest request) {
    return access
        .current("recordWireReceipt", true)
        .flatMap(actor -> policy.current().flatMap(settings -> record(actor, settings, request)));
  }

  private Mono<PaymentFact> record(
      WireAccess.Actor actor, WirePolicy.Snapshot settings, RecordWireReceiptRpcRequest request) {
    var q = request.getPayload();
    var env = configured(q.getProviderAccountId());
    if (!q.hasInvoiceId())
      return transactions.transactional(
          command(
              global,
              actor,
              request.getMutation(),
              q,
              PaymentFact.parser(),
              PaymentFact::getId,
              () ->
                  WireBook.record(
                      global,
                      q,
                      actor,
                      null,
                      env,
                      ledger,
                      now(),
                      settings.reconciliationSeconds())));
    var invoice = uuid(q.getInvoiceId());
    return route(invoice)
        .flatMap(
            tenant ->
                access
                    .selected(actor, tenant)
                    .flatMap(
                        selected ->
                            within(
                                selected,
                                db ->
                                    command(
                                        db,
                                        actor,
                                        request.getMutation(),
                                        q,
                                        PaymentFact.parser(),
                                        PaymentFact::getId,
                                        () ->
                                            settlement
                                                .lockSubscription(db, tenant)
                                                .then(settlement.lockInvoice(db, tenant, invoice))
                                                .flatMap(
                                                    i -> {
                                                      if (!"EUR".equals(i.get("currency")))
                                                        throw conflict();
                                                      return WireBook.record(
                                                              db,
                                                              q,
                                                              actor,
                                                              tenant,
                                                              env,
                                                              ledger,
                                                              now(),
                                                              settings.reconciliationSeconds())
                                                          .flatMap(
                                                              payment ->
                                                                  bindCase(
                                                                          db, payment,
                                                                          tenant, invoice)
                                                                      .thenReturn(payment));
                                                    })))));
  }

  private Mono<Void> bindCase(DatabaseClient db, PaymentFact payment, UUID tenant, UUID invoice) {
    return db.sql(
            """
             INSERT INTO taska.settlement_cases(tenant_id,payment_fact_id,source_fact_id,invoice_id,kind,state)
              VALUES(:t,:payment,:payment,:invoice,'REVIEW',:state) ON CONFLICT(tenant_id,source_fact_id) DO NOTHING
            """)
        .bind("t", tenant)
        .bind("payment", uuid(payment.getId()))
        .bind("invoice", invoice)
        .bind("state", payment.hasOccurredAt() ? "OPEN" : "WAITING_EVIDENCE")
        .fetch()
        .rowsUpdated()
        .then();
  }

  private <T> Mono<T> within(
      VerifiedTenantContext selected, Function<DatabaseClient, Mono<T>> work) {
    return RpcContextBridge.install(subscriptions.transactions().execute(work), selected);
  }

  Mono<FinancialEvidenceRefinement> refine(AppendWireEvidenceRefinementRpcRequest request) {
    return access
        .current("appendWireEvidenceRefinement", true)
        .flatMap(
            actor -> {
              var payment = uuid(request.getPaymentId());
              var q = request.getPayload();
              if (!q.getConfirmed()
                  || q.getOccurredPrecision() != OccurrencePrecision.OCCURRENCE_PRECISION_EXACT
                  || q.hasOccurredBefore()
                  || q.hasOccurredNotBefore()) throw invalid();
              var at = instant(q.getOccurredAt());
              var proof = opaque(q.getEvidenceRef(), 300);
              var payer = opaque(q.getPayerRef(), 200);
              var digest = digest(q.getDigest());
              java.util.function.BiFunction<
                      DatabaseClient, Object, Mono<FinancialEvidenceRefinement>>
                  work =
                      (db, company) ->
                          command(
                              db,
                              actor,
                              request.getMutation(),
                              request.toBuilder().clearContext().build(),
                              FinancialEvidenceRefinement.parser(),
                              FinancialEvidenceRefinement::getSourceFactId,
                              () ->
                                  lock(db, "wire-evidence:" + payment)
                                      .then(entry(db, payment))
                                      .flatMap(
                                          r -> {
                                            var now = now();
                                            if (!java.util.Objects.equals(
                                                    company, r.get("company_id"))
                                                || at.isAfter(now)
                                                || r.get("payer_ref") != null
                                                    && !payer.equals(r.get("payer_ref"))
                                                || (r.get("occurred_at") != null
                                                    ? !at.equals(at(r, "occurred_at"))
                                                    : at.isBefore(at(r, "occurred_not_before"))
                                                        || !at.isBefore(at(r, "occurred_before"))))
                                              throw conflict();
                                            var id = UUID.randomUUID();
                                            return db.sql(
                                                    """
                                                    INSERT INTO taska.wire_evidence_refinements(id,payment_id,evidence_ref,digest,payer_ref,occurred_at,verified_by,verified_at)
                                                    SELECT :id,:payment,:proof,:digest,:payer,:instant,:actor,:now
                                                    WHERE NOT EXISTS (SELECT 1 FROM taska.wire_evidence_refinements
                                                      WHERE payment_id=:payment AND (occurred_at<>:instant OR payer_ref<>:payer))
                                                    ON CONFLICT(payment_id,digest) DO NOTHING
                                                    """)
                                                .bind("id", id)
                                                .bind("payment", payment)
                                                .bind("proof", proof)
                                                .bind("digest", digest)
                                                .bind("payer", payer)
                                                .bind("instant", offset(at))
                                                .bind("actor", actor.id())
                                                .bind("now", offset(now))
                                                .fetch()
                                                .rowsUpdated()
                                                .flatMap(
                                                    n ->
                                                        n == 1
                                                            ? Mono.just(
                                                                FinancialEvidenceRefinement
                                                                    .newBuilder()
                                                                    .setEvidenceId(id.toString())
                                                                    .setSourceFactId(
                                                                        payment.toString())
                                                                    .setEvidenceRef(proof)
                                                                    .setDigest(q.getDigest())
                                                                    .setPayerRef(payer)
                                                                    .setOccurredPrecision(
                                                                        q.getOccurredPrecision())
                                                                    .setOccurredAt(at.toString())
                                                                    .setVerifiedBy(
                                                                        actor.id().toString())
                                                                    .setVerifiedAt(now.toString())
                                                                    .build())
                                                            : Mono.error(conflict()));
                                          }));
              return entry(global, payment)
                  .flatMap(
                      r ->
                          r.get("company_id") == null
                              ? transactions.transactional(work.apply(global, null))
                              : access
                                  .selected(actor, (UUID) r.get("company_id"))
                                  .flatMap(
                                      selected ->
                                          within(
                                              selected,
                                              db -> work.apply(db, r.get("company_id")))));
            });
  }

  Mono<Refund> returnExcess(ReturnUnallocatedReceiptRpcRequest request) {
    return access
        .current("returnUnallocatedReceipt", true)
        .flatMap(
            actor -> {
              var p = request.getPayload();
              if (!p.getConfirmed())
                throw fail(DomainStatus.FAILED_PRECONDITION, "CONFIRMATION_REQUIRED");
              if (p.getReasonCode() != RefundReasonCode.REFUND_REASON_CODE_EXCESS
                  || !p.getUnknownFields().asMap().isEmpty()) throw invalid();
              var payment = uuid(p.getPaymentFactId());
              uuid(request.getMutation().getIdempotencyKey());
              return entry(global, payment)
                  .flatMap(
                      entry -> {
                        var tenant = (UUID) entry.get("company_id");
                        if (tenant == null) throw conflict();
                        return access
                            .selected(actor, tenant)
                            .flatMap(
                                selected ->
                                    within(
                                        selected,
                                        db ->
                                            command(
                                                db,
                                                actor,
                                                request.getMutation(),
                                                request.toBuilder().clearContext().build(),
                                                Refund.parser(),
                                                Refund::getPaymentId,
                                                () -> {
                                                  if (!configured((String) entry.get("account_ref"))
                                                      .name()
                                                      .equals(entry.get("environment")))
                                                    throw conflict();
                                                  return excess.reserve(
                                                      db, tenant, payment, selected);
                                                })));
                      });
            });
  }

  Mono<WireReconciliationResult> confirm(ConfirmWireReceiptRpcRequest request) {
    return access
        .current("confirmWireReceipt", true)
        .flatMap(
            actor -> {
              var payment = uuid(request.getPaymentId());
              return entry(global, payment)
                  .flatMap(
                      r -> {
                        var tenant = (UUID) r.get("company_id");
                        var invoice = (UUID) r.get("invoice_id");
                        if (tenant == null || invoice == null) throw conflict();
                        return access
                            .selected(actor, tenant)
                            .flatMap(
                                selected -> {
                                  var body = request.toBuilder().clearContext().build();
                                  var existing =
                                      replay(
                                          global,
                                          actor,
                                          request.getMutation(),
                                          body,
                                          WireReconciliationResult.parser());
                                  var next =
                                      Mono.defer(
                                          () -> {
                                            if (!configured((String) r.get("account_ref"))
                                                .name()
                                                .equals(r.get("environment"))) throw conflict();
                                            return tenants
                                                .current(tenant)
                                                .timeout(Duration.ofSeconds(5))
                                                .filter(
                                                    state ->
                                                        tenant
                                                                .toString()
                                                                .equals(state.getTenantId())
                                                            && !state.getVersion().isBlank())
                                                .switchIfEmpty(
                                                    Mono.error(
                                                        fail(
                                                            DomainStatus.UNAVAILABLE,
                                                            "DEPENDENCY_UNAVAILABLE")))
                                                .flatMap(
                                                    state ->
                                                        wires
                                                            .prepare(tenant, invoice, state)
                                                            .flatMap(
                                                                prepared ->
                                                                    subscriptions
                                                                        .transactions()
                                                                        .execute(
                                                                            db ->
                                                                                command(
                                                                                    db,
                                                                                    actor,
                                                                                    request
                                                                                        .getMutation(),
                                                                                    body,
                                                                                    WireReconciliationResult
                                                                                        .parser(),
                                                                                    v ->
                                                                                        v.getPayment()
                                                                                            .getId(),
                                                                                    () ->
                                                                                        wires
                                                                                            .confirm(
                                                                                                db,
                                                                                                new WireSettlement
                                                                                                    .Scope(
                                                                                                    tenant,
                                                                                                    invoice,
                                                                                                    payment,
                                                                                                    selected,
                                                                                                    state,
                                                                                                    now(),
                                                                                                    request
                                                                                                        .getPayload(),
                                                                                                    prepared))))));
                                          });
                                  return RpcContextBridge.install(
                                      existing
                                          .switchIfEmpty(next)
                                          .flatMap(
                                              v ->
                                                  v.hasPeriodId()
                                                      ? subscriptions
                                                          .transactions()
                                                          .execute(
                                                              db -> wires.decision(db, payment))
                                                          .switchIfEmpty(Mono.error(conflict()))
                                                          .flatMap(settlement::afterCommit)
                                                          .thenReturn(v)
                                                      : Mono.just(v)),
                                      selected);
                                });
                      });
            });
  }
}
