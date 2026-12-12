package ru.taska.billing;

import static ru.taska.api.b2b.v1.ManageSettlementCaseRequest.Action.*;
import static ru.taska.billing.CatalogErrors.*;

import java.security.MessageDigest;
import java.time.*;
import java.time.temporal.ChronoUnit;
import java.util.*;
import org.springframework.r2dbc.core.DatabaseClient;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.billing.FinancialLedgerDependencies.*;
import ru.taska.exception.*;
import ru.taska.security.tenant.*;

/**
 * One verified administrative decision, its receipt and its money/coverage effects share a
 * transaction.
 */
final class SettlementCases {
  private final SubscriptionStore subscriptions;
  private final PaymentSettlement settlement;
  private final FinancialLedger ledger;
  private final PaymentSettlementDependencies.TenantAuthority tenants;
  private final WireReturnCalendar calendar;
  private final Clock clock;

  SettlementCases(
      SubscriptionStore subscriptions,
      PaymentSettlement settlement,
      FinancialLedger ledger,
      PaymentSettlementDependencies.TenantAuthority tenants,
      WireReturnCalendar calendar,
      Clock clock) {
    this.subscriptions = subscriptions;
    this.settlement = settlement;
    this.ledger = ledger;
    this.tenants = tenants;
    this.calendar = calendar;
    this.clock = clock;
  }

  static UUID uuid(String text) {
    try {
      var id = UUID.fromString(text);
      if (!id.toString().equals(text)) throw invalid();
      return id;
    } catch (IllegalArgumentException ex) {
      throw invalid();
    }
  }

  static byte[] digest(String text) {
    if (!text.matches("[a-f0-9]{64}")) throw invalid();
    return HexFormat.of().parseHex(text);
  }

  static DomainException conflict() {
    return fail(DomainStatus.FAILED_PRECONDITION, "SETTLEMENT_CASE_CONFLICT");
  }

  private Mono<VerifiedTenantContext> authorize(UUID tenant, boolean write) {
    String action = write ? "manageSettlementCase" : "listSettlementCases";
    return VerifiedTenantContext.current()
        .onErrorMap(
            IllegalStateException.class,
            e -> fail(DomainStatus.UNAUTHENTICATED, "AUTHENTICATION_REQUIRED"))
        .map(
            c -> {
              var claims = RpcContextBridge.details(c).getContext();
              if (!action.equals(c.action())
                  || !tenant.toString().equals(c.tenantId())
                  || c.actorId() == null
                  || claims.getActorGeneration().isBlank()
                  || claims.getSessionId().isBlank()
                  || !AdministrativeAccess.selectedWeb(claims)
                  || !c.scopes().contains(write ? "write" : "read")
                  || (write
                      && claims.getAdministrativeLevel() != AdminGrant.LevelValue.LEVEL_MODIFY))
                throw fail(DomainStatus.PERMISSION_DENIED, "SCOPE_DENIED");
              return c;
            });
  }

  Mono<SettlementCasesPage> list(ListSettlementCasesRequest request) {
    UUID t = uuid(request.getTenantId());
    return authorize(t, false)
        .flatMap(
            ctx ->
                subscriptions
                    .transactions()
                    .execute(db -> SettlementQueue.list(db, t, request, clock.instant())));
  }

  record Command(
      UUID tenant,
      UUID id,
      UUID operation,
      UUID actor,
      VerifiedTenantContext context,
      ManageSettlementCaseRequest request,
      byte[] hash,
      Instant now) {
    OffsetDateTime utc() {
      return now.atOffset(ZoneOffset.UTC);
    }
  }

  private record Receipt(SettlementCaseView view, PaymentSettlementResult decision) {}

  private record Transition(String state, String outcome, PaymentSettlementResult decision) {
    static Transition state(String state) {
      return new Transition(state, null, null);
    }

    static Transition resolved(String outcome) {
      return new Transition("RESOLVED", outcome, null);
    }
  }

  Mono<SettlementCaseView> manage(ManageSettlementCaseRequest request) {
    UUID tenant = uuid(request.getTenantId());
    return authorize(tenant, true)
        .flatMap(
            ctx -> {
              UUID actor = uuid(ctx.actorId());
              var body = request.toBuilder().clearContext().build();
              validate(body);
              var cmd =
                  new Command(
                      tenant,
                      uuid(body.getCaseId()),
                      uuid(body.getOperationId()),
                      actor,
                      ctx,
                      body,
                      WireReturnCalendar.sha(
                          actor + "|" + Base64.getEncoder().encodeToString(body.toByteArray())),
                      clock.instant().truncatedTo(ChronoUnit.MICROS));
              Mono<TenantPaymentState> root =
                  body.getAction() == APPLY_INVOICE
                      ? Mono.defer(() -> tenants.current(tenant))
                          .timeout(Duration.ofSeconds(5))
                          .filter(
                              s ->
                                  tenant.toString().equals(s.getTenantId())
                                      && !s.getVersion().isBlank())
                          .switchIfEmpty(
                              Mono.error(fail(DomainStatus.UNAVAILABLE, "DEPENDENCY_UNAVAILABLE")))
                      : Mono.just(TenantPaymentState.getDefaultInstance());
              // An ACK lost after commit must still replay when Root is offline or the calendar
              // changed.
              var previous = subscriptions.transactions().execute(db -> replay(db, cmd));
              return previous
                  .switchIfEmpty(
                      root.flatMap(
                          state ->
                              subscriptions
                                  .transactions()
                                  .execute(
                                      db ->
                                          settlement
                                              .lockSubscription(db, tenant)
                                              .flatMap(
                                                  sub ->
                                                      replay(db, cmd)
                                                          .switchIfEmpty(
                                                              Mono.defer(
                                                                  () ->
                                                                      execute(
                                                                          db, cmd, state, sub)))))))
                  .flatMap(
                      receipt ->
                          receipt.decision() == null
                              ? Mono.just(receipt.view())
                              : settlement
                                  .afterCommit(receipt.decision())
                                  .thenReturn(receipt.view()));
            });
  }

  /**
   * Already authorized operator. Caller holds the tenant subscription lock and records the public
   * receipt.
   */
  Mono<Long> returnAction(
      DatabaseClient db,
      VerifiedTenantContext actor,
      UUID caseId,
      long version,
      ManageSettlementCaseRequest.Builder action) {
    var claims = RpcContextBridge.details(actor).getContext();
    if (!AdministrativeAccess.selectedWeb(claims)
        || claims.getAdministrativeLevel() != AdminGrant.LevelValue.LEVEL_MODIFY
        || !actor.scopes().contains("write")
        || !Set.of("returnUnallocatedReceipt", "decideRefund", "submitRefund", "confirmRefund")
            .contains(actor.action())) throw fail(DomainStatus.PERMISSION_DENIED, "SCOPE_DENIED");
    if (!Set.of(CLAIM, REQUEST_RETURN, APPROVE_RETURN, REJECT_RETURN, RECORD_SUBMISSION, RECONCILE)
        .contains(action.getAction())) throw invalid();
    UUID operation = UUID.randomUUID();
    var body =
        action
            .setTenantId(actor.tenantId())
            .setCaseId(caseId.toString())
            .setOperationId(operation.toString())
            .setExpectedVersion(version)
            .build();
    validate(body);
    var cmd =
        new Command(
            uuid(actor.tenantId()),
            caseId,
            operation,
            uuid(actor.actorId()),
            actor,
            body,
            WireReturnCalendar.sha(
                actor.actorId() + "|" + Base64.getEncoder().encodeToString(body.toByteArray())),
            clock.instant().truncatedTo(ChronoUnit.MICROS));
    return execute(db, cmd, TenantPaymentState.getDefaultInstance(), Map.of())
        .map(receipt -> receipt.view().getVersion());
  }

  private static void validate(ManageSettlementCaseRequest q) {
    if (q.getExpectedVersion() <= 0
        || q.getSerializedSize() > 2048
        || !q.getUnknownFields().asMap().isEmpty()) throw invalid();
    var allowed =
        q.toBuilder()
            .clearEvidenceId()
            .clearEvidenceSha256()
            .clearInvoiceId()
            .clearReceivedAt()
            .clearPayerReferenceSha256()
            .clearSubmissionReferenceSha256()
            .clearOutgoingFactId()
            .clearReasonCode();
    switch (q.getAction()) {
      case VERIFY_INVOICE ->
          allowed
              .setInvoiceId(q.getInvoiceId())
              .setReceivedAt(q.getReceivedAt())
              .setPayerReferenceSha256(q.getPayerReferenceSha256());
      case REQUEST_RETURN -> allowed.setPayerReferenceSha256(q.getPayerReferenceSha256());
      case REQUEST_EVIDENCE, REJECT_RETURN -> allowed.setReasonCode(q.getReasonCode());
      case RECONCILE -> allowed.setOutgoingFactId(q.getOutgoingFactId());
      case RECORD_SUBMISSION ->
          allowed.setSubmissionReferenceSha256(q.getSubmissionReferenceSha256());
      case CLAIM, APPLY_INVOICE, APPROVE_RETURN, CONFIRM_FINAL_LOSS -> {}
      default -> throw invalid();
    }
    if (Set.of(VERIFY_INVOICE, REQUEST_RETURN, CONFIRM_FINAL_LOSS).contains(q.getAction())) {
      uuid(q.getEvidenceId());
      digest(q.getEvidenceSha256());
      allowed.setEvidenceId(q.getEvidenceId()).setEvidenceSha256(q.getEvidenceSha256());
    }
    if (!allowed.build().equals(q)) throw invalid();
  }

  private Mono<Receipt> replay(DatabaseClient db, Command c) {
    return db.sql(
            """
            SELECT encode(r.request_hash,'hex') request_hash,r.response,d.response settlement_response FROM taska.settlement_case_commands r
             LEFT JOIN taska.payment_settlements d ON d.tenant_id=r.tenant_id AND d.id=r.decision_id
             WHERE r.tenant_id=:t AND r.operation_id=:operation
            """)
        .bind("t", c.tenant())
        .bind("operation", c.operation())
        .fetch()
        .one()
        .map(
            r -> {
              if (!MessageDigest.isEqual(digest((String) r.get("request_hash")), c.hash()))
                throw fail(DomainStatus.ALREADY_EXISTS, "IDEMPOTENCY_CONFLICT");
              try {
                return new Receipt(
                    SettlementCaseView.parseFrom(
                        Base64.getDecoder().decode((String) r.get("response"))),
                    r.get("settlement_response") == null
                        ? null
                        : PaymentSettlement.parse((String) r.get("settlement_response")));
              } catch (com.google.protobuf.InvalidProtocolBufferException e) {
                throw new IllegalStateException("Invalid case receipt", e);
              }
            });
  }

  private Mono<Receipt> execute(
      DatabaseClient db, Command c, TenantPaymentState root, Map<String, Object> sub) {
    return db.sql(
            "SELECT c.*,EXISTS(SELECT 1 FROM taska.wire_receipt_entries e WHERE"
                + " e.id=c.payment_fact_id) wire_receipt FROM taska.settlement_cases c WHERE"
                + " tenant_id=:t AND id=:case FOR UPDATE")
        .bind("t", c.tenant())
        .bind("case", c.id())
        .fetch()
        .one()
        .switchIfEmpty(Mono.error(fail(DomainStatus.NOT_FOUND, "RESOURCE_NOT_FOUND")))
        .flatMap(
            row -> {
              var q = c.request();
              if ((Long) row.get("version") != q.getExpectedVersion())
                throw fail(DomainStatus.ABORTED, "VERSION_CONFLICT");
              if ("RESOLVED".equals(row.get("state"))) throw conflict();
              if (q.getAction() != CLAIM && !c.actor().equals(row.get("assigned_to")))
                throw fail(DomainStatus.PERMISSION_DENIED, "ASSIGNEE_REQUIRED");
              UUID invoice = (UUID) row.get("invoice_id");
              if (q.getAction() == VERIFY_INVOICE) {
                UUID supplied = uuid(q.getInvoiceId());
                if (invoice != null && !invoice.equals(supplied)) throw conflict();
                invoice = supplied;
              }
              UUID payment = (UUID) row.get("payment_fact_id");
              Mono<Map<String, Object>> selected =
                  invoice == null
                      ? Mono.just(Map.of())
                      : settlement.lockInvoice(db, c.tenant(), invoice);
              return selected
                  .flatMap(
                      i ->
                          ledger
                              .lockPayment(db, c.tenant(), payment)
                              .then(ledger.fact(db, c.tenant(), payment))
                              .flatMap(
                                  fact ->
                                      ledger
                                          .balance(db, c.tenant(), payment)
                                          .flatMap(
                                              balance ->
                                                  change(
                                                      db,
                                                      c,
                                                      row,
                                                      i,
                                                      sub,
                                                      root,
                                                      fact,
                                                      balance.unallocatedRemaining()))))
                  .flatMap(next -> record(db, c, next));
            });
  }

  private Mono<Transition> change(
      DatabaseClient db,
      Command c,
      Map<String, Object> row,
      Map<String, Object> invoice,
      Map<String, Object> sub,
      TenantPaymentState root,
      FinancialLedger.Fact fact,
      long remaining) {
    var q = c.request();
    var state = (String) row.get("state");
    boolean open = Set.of("OPEN", "WAITING_EVIDENCE").contains(state);
    if (Boolean.TRUE.equals(row.get("wire_receipt"))
        && Set.of(VERIFY_INVOICE, APPLY_INVOICE).contains(q.getAction()))
      throw fail(DomainStatus.FAILED_PRECONDITION, "WIRE_CONFIRMATION_REQUIRED");
    if (q.getAction() == CLAIM) return Mono.just(Transition.state(state));
    if (q.getAction() == REQUEST_EVIDENCE) {
      if (!open
          || !Set.of(
                  "PAYER",
                  "PRECISE_TIME",
                  "INVOICE_BINDING",
                  "FINAL_PROVIDER_DECISION",
                  "BANK_DETAILS")
              .contains(q.getReasonCode())) throw invalid();
      return Mono.just(Transition.state("WAITING_EVIDENCE"));
    }
    if (row.get("dispute_state") != null) {
      if (q.getAction() != CONFIRM_FINAL_LOSS || !"NEEDS_REVIEW".equals(row.get("dispute_state")))
        throw conflict();
      return finalLoss(db, c, row).thenReturn(Transition.resolved("LOST_PARTIAL_COVERAGE_REVOKED"));
    }
    return switch (q.getAction()) {
      case VERIFY_INVOICE -> {
        if (!open) throw conflict();
        yield verify(db, c, invoice, fact.movement(), row.get("invoice_id") != null)
            .thenReturn(Transition.state("OPEN"));
      }
      case APPLY_INVOICE -> {
        if (!state.equals("OPEN")
            || row.get("verified_occurrence") == null
            || invoice.isEmpty()
            || remaining < (Long) invoice.get("total_minor")) throw conflict();
        var m = fact.movement();
        var at = ((OffsetDateTime) row.get("verified_occurrence")).toInstant();
        var reviewed =
            new Movement(
                c.tenant(),
                m.source(),
                Kind.PAYMENT,
                null,
                null,
                m.amountMinor(),
                m.currency(),
                new Occurrence(Precision.EXACT, at, null, null),
                m.observedAt(),
                m.source().method() == Method.WIRE ? c.now() : m.confirmedAt(),
                m.confirmedBy(),
                m.payerRef(),
                m.evidenceRef(),
                m.evidenceDigest());
        yield settlement
            .applyReviewed(
                db,
                c.tenant(),
                c.context(),
                root,
                sub,
                invoice,
                new FinancialLedger.Fact(fact.id(), reviewed))
            .map(
                d ->
                    remaining == (Long) invoice.get("total_minor")
                        ? new Transition("RESOLVED", "APPLIED", d)
                        : new Transition("RETURN_REQUIRED", null, d));
      }
      case REQUEST_RETURN -> {
        if (!open && !"RETURN_REQUIRED".equals(state)) throw conflict();
        if (!invoice.isEmpty()
            && Set.of("OPEN", "PARTIALLY_PAID").contains(invoice.get("state"))
            && remaining < (Long) invoice.get("total_minor")
            && !c.now().isAfter(((OffsetDateTime) invoice.get("payable_until")).toInstant()))
          throw conflict();
        yield SettlementReturns.reserve(db, c, fact, remaining, calendar)
            .thenReturn(Transition.state("RETURN_IN_PROGRESS"));
      }
      case APPROVE_RETURN ->
          SettlementReturns.decide(db, c, true).thenReturn(Transition.state(state));
      case REJECT_RETURN ->
          SettlementReturns.decide(db, c, false).thenReturn(Transition.resolved("RETURN_REJECTED"));
      case RECORD_SUBMISSION ->
          SettlementReturns.submitted(db, c).thenReturn(Transition.state("RETURN_IN_PROGRESS"));
      case RECONCILE ->
          SettlementReturns.reconcile(db, c)
              .map(
                  outcome ->
                      "ADJUSTED".equals(outcome)
                          ? Transition.state(state)
                          : Transition.resolved(outcome));
      default -> throw conflict();
    };
  }

  static void verifyPayer(Movement m, ManageSettlementCaseRequest q) {
    if (m.payerRef() == null
        || !MessageDigest.isEqual(
            WireReturnCalendar.sha(m.payerRef()), digest(q.getPayerReferenceSha256())))
      throw fail(DomainStatus.FAILED_PRECONDITION, "PAYER_NOT_VERIFIED");
  }

  private Mono<Void> verify(
      DatabaseClient db, Command c, Map<String, Object> i, Movement m, boolean assessed) {
    var q = c.request();
    if (!m.source().method().name().equals(i.get("method"))
        || !m.currency().name().equals(i.get("currency"))) throw conflict();
    if (m.source().method() == Method.WIRE) verifyPayer(m, q);
    else if (!assessed
        || m.occurrence().precision() != Precision.EXACT
        || !q.getPayerReferenceSha256().isBlank()) throw conflict();
    Instant at;
    try {
      at = Instant.parse(q.getReceivedAt());
    } catch (DateTimeException e) {
      throw invalid();
    }
    var o = m.occurrence();
    if (at.getNano() % 1000 != 0
        || at.isAfter(c.now())
        || at.isAfter(m.confirmedAt())
        || (o.precision() == Precision.EXACT
            ? !at.equals(o.at())
            : at.isBefore(o.notBefore()) || !at.isBefore(o.before()))) throw conflict();
    return db.sql(
            """
            UPDATE taska.settlement_cases SET evidence_id=:evidence,evidence_hash=:digest,verified_occurrence=:instant,invoice_id=:invoice
             WHERE tenant_id=:t AND id=:case
            """)
        .bind("t", c.tenant())
        .bind("case", c.id())
        .bind("invoice", i.get("id"))
        .bind("evidence", uuid(q.getEvidenceId()))
        .bind("digest", digest(q.getEvidenceSha256()))
        .bind("instant", at.atOffset(ZoneOffset.UTC))
        .fetch()
        .rowsUpdated()
        .then();
  }

  private Mono<Void> finalLoss(DatabaseClient db, Command c, Map<String, Object> row) {
    return db.sql(
            """
            SELECT f.id FROM taska.payment_facts f JOIN taska.payment_allocations a
             ON a.tenant_id=f.tenant_id AND a.id=f.allocation_id AND a.payment_fact_id=f.root_payment_id
             WHERE f.tenant_id=:t AND f.id=:source AND f.parent_fact_id=:payment AND a.invoice_id=:invoice
               AND f.fact_kind IN ('CHARGEBACK','REFUND') AND f.amount_minor<a.amount_minor
               AND NOT EXISTS (SELECT 1 FROM taska.disputes d WHERE d.tenant_id=f.tenant_id
                  AND d.payment_id=f.parent_fact_id AND d.final_outcome IS NULL)
               AND f.amount_minor>(SELECT coalesce(sum(amount_minor),0) FROM taska.payment_facts v
                 WHERE v.tenant_id=f.tenant_id AND v.parent_fact_id=f.id AND v.fact_kind='CHARGEBACK_REVERSAL')
            """)
        .bind("t", c.tenant())
        .bind("source", row.get("source_fact_id"))
        .bind("payment", row.get("payment_fact_id"))
        .bind("invoice", row.get("invoice_id"))
        .fetch()
        .one()
        .switchIfEmpty(Mono.error(conflict()))
        .then(
            db.sql(
                    """
                                  UPDATE taska.subscription_periods SET status='REVOKED'
                                   WHERE tenant_id=:t AND invoice_id=:invoice AND (source_financial_fact_id=:payment
                    OR EXISTS(SELECT 1 FROM taska.wire_assessments w JOIN taska.payment_settlements j ON j.id=w.decision_id
                      WHERE w.payment_id=:payment AND j.tenant_id=:t AND j.coverage_id=taska.subscription_periods.id))
                                    AND status='GRANTED' AND ends_at>:now
                    """)
                .bind("t", c.tenant())
                .bind("invoice", row.get("invoice_id"))
                .bind("payment", row.get("payment_fact_id"))
                .bind("now", c.utc())
                .fetch()
                .rowsUpdated())
        .flatMap(
            count ->
                count != 1
                    ? Mono.empty()
                    : db.sql(
                            """
                            UPDATE taska.subscriptions SET renewal_enabled=false,autopay_state='DISABLED',version=version+1,updated_at=now()
                              WHERE tenant_id=:t RETURNING version
                            """)
                        .bind("t", c.tenant())
                        .map((r, meta) -> r.get("version", Long.class))
                        .one()
                        .flatMap(
                            version ->
                                subscriptions.event(
                                    db,
                                    c.tenant(),
                                    version,
                                    "SubscriptionCoverageRevoked",
                                    Map.of(
                                        "invoiceId",
                                        row.get("invoice_id").toString(),
                                        "financialFactId",
                                        row.get("payment_fact_id").toString()))));
  }

  private Mono<Receipt> record(DatabaseClient db, Command c, Transition next) {
    return db.sql(
            """
            UPDATE taska.settlement_cases SET assigned_to=:actor,version=version+1,updated_at=:now,state=:state,
             outcome=nullif(:outcome,''),dispute_state=CASE WHEN dispute_state='NEEDS_REVIEW' AND :state='RESOLVED' THEN 'LOST' ELSE dispute_state END
             WHERE tenant_id=:t AND id=:case RETURNING id
            """)
        .bind("t", c.tenant())
        .bind("case", c.id())
        .bind("actor", c.actor())
        .bind("state", next.state())
        .bind("outcome", Objects.toString(next.outcome(), ""))
        .bind("now", c.utc())
        .fetch()
        .one()
        .then(SettlementQueue.snapshot(db, c.tenant(), c.id(), c.now()))
        .flatMap(
            view -> {
              var q = c.request();
              var log =
                  db.sql(
                          """
                          INSERT INTO taska.settlement_case_commands(tenant_id,operation_id,case_id,actor_id,action,version,reason_code,
                            evidence_id,evidence_digest,decision_id,request_hash,response)
                           VALUES(:t,:operation,:case,:actor,:action,:version,nullif(:reason,''),
                            nullif(:evidence,'')::uuid,decode(nullif(:digest,''),'hex'),nullif(:decision,'')::uuid,:hash,:response)
                          """)
                      .bind("t", c.tenant())
                      .bind("operation", c.operation())
                      .bind("case", c.id())
                      .bind("actor", c.actor())
                      .bind("action", q.getAction().name())
                      .bind("version", view.getVersion())
                      .bind("reason", q.getReasonCode())
                      .bind("evidence", q.getEvidenceId())
                      .bind("digest", q.getEvidenceSha256())
                      .bind(
                          "decision",
                          next.decision() == null ? "" : next.decision().getDecisionId())
                      .bind("hash", c.hash())
                      .bind("response", Base64.getEncoder().encodeToString(view.toByteArray()));
              return log.fetch()
                  .rowsUpdated()
                  .then(
                      db.sql(
                              """
                              INSERT INTO taska.outbox_events(id,tenant_id,aggregate_type,aggregate_id,aggregate_version,event_type,
                                schema_version,payload,operation_id,status,created_at)
                              VALUES(:event,:t,'SettlementCase',:case,:version,'SettlementCaseChanged',1,
                                jsonb_build_object('caseId',CAST(:case AS uuid),'version',CAST(:version AS bigint),'action',CAST(:action AS text)),
                                :operation,'NEW',:now)
                              """)
                          .bind("event", UUID.randomUUID())
                          .bind("t", c.tenant())
                          .bind("case", c.id())
                          .bind("version", view.getVersion())
                          .bind("operation", c.operation())
                          .bind("action", q.getAction().name())
                          .bind("now", c.utc())
                          .fetch()
                          .rowsUpdated())
                  .thenReturn(new Receipt(view, next.decision()));
            });
  }
}
