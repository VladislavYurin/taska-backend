package ru.taska.billing;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static ru.taska.api.b2b.v1.OccurrencePrecision.OCCURRENCE_PRECISION_DAY;
import static ru.taska.api.b2b.v1.OccurrencePrecision.OCCURRENCE_PRECISION_EXACT;
import static ru.taska.api.b2b.v1.WireReconciliationResult.OutcomeValue.OUTCOME_CLOSED_CREATION_REFUND_REQUIRED;
import static ru.taska.api.b2b.v1.WireReconciliationResult.OutcomeValue.OUTCOME_EXCESS_REFUND_REQUIRED;
import static ru.taska.api.b2b.v1.WireReconciliationResult.OutcomeValue.OUTCOME_LATE_INITIAL_REFUND_AND_REINVOICE;
import static ru.taska.api.b2b.v1.WireReconciliationResult.OutcomeValue.OUTCOME_LATE_RENEWAL_NEW_PERIOD;
import static ru.taska.api.b2b.v1.WireReconciliationResult.OutcomeValue.OUTCOME_MANUAL_REVIEW;
import static ru.taska.api.b2b.v1.WireReconciliationResult.OutcomeValue.OUTCOME_PAID;
import static ru.taska.api.b2b.v1.WireReconciliationResult.OutcomeValue.OUTCOME_PARTIAL_WAITING;
import static ru.taska.billing.SubscriptionIntegrationTest.A;
import static ru.taska.billing.SubscriptionIntegrationTest.ADMIN;
import static ru.taska.billing.SubscriptionIntegrationTest.B;
import static ru.taska.billing.SubscriptionIntegrationTest.NOW;
import static ru.taska.billing.SubscriptionIntegrationTest.OWNER_A;
import static ru.taska.billing.SubscriptionIntegrationTest.WAIT;
import static ru.taska.billing.SubscriptionIntegrationTest.db;
import static ru.taska.billing.SubscriptionIntegrationTest.operator;
import static ru.taska.billing.SubscriptionIntegrationTest.pool;
import static ru.taska.billing.SubscriptionIntegrationTest.sql;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.Base64;
import java.util.HashSet;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.transaction.reactive.TransactionalOperator;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.core.scheduler.Schedulers;
import ru.taska.api.b2b.v1.AdminGrant;
import ru.taska.api.b2b.v1.AdminScope;
import ru.taska.api.b2b.v1.AppendWireEvidenceRefinementRpcRequest;
import ru.taska.api.b2b.v1.AssignUnmatchedWireReceiptRequest;
import ru.taska.api.b2b.v1.AssignUnmatchedWireReceiptRpcRequest;
import ru.taska.api.b2b.v1.ConfirmRefundRpcRequest;
import ru.taska.api.b2b.v1.ConfirmWireReceiptRequest;
import ru.taska.api.b2b.v1.ConfirmWireReceiptRpcRequest;
import ru.taska.api.b2b.v1.CredentialKind;
import ru.taska.api.b2b.v1.DecideRefundRpcRequest;
import ru.taska.api.b2b.v1.FinancialEvidenceRefinementRequest;
import ru.taska.api.b2b.v1.GetRefundRpcRequest;
import ru.taska.api.b2b.v1.Invoice;
import ru.taska.api.b2b.v1.ListRefundsRpcRequest;
import ru.taska.api.b2b.v1.ListSettlementCasesRequest;
import ru.taska.api.b2b.v1.ListUnmatchedWireReceiptsRpcRequest;
import ru.taska.api.b2b.v1.ListWireReceiptsRpcRequest;
import ru.taska.api.b2b.v1.MutationOptions;
import ru.taska.api.b2b.v1.NotificationAdmission;
import ru.taska.api.b2b.v1.PaymentFact;
import ru.taska.api.b2b.v1.RecordUnmatchedWireReceiptRequest;
import ru.taska.api.b2b.v1.RecordUnmatchedWireReceiptRpcRequest;
import ru.taska.api.b2b.v1.RecordWireReceiptRequest;
import ru.taska.api.b2b.v1.RecordWireReceiptRpcRequest;
import ru.taska.api.b2b.v1.Refund;
import ru.taska.api.b2b.v1.RefundConfirmationRequest;
import ru.taska.api.b2b.v1.RefundDecisionRequest;
import ru.taska.api.b2b.v1.RefundReasonCode;
import ru.taska.api.b2b.v1.RefundSubmissionRequest;
import ru.taska.api.b2b.v1.RequestContext;
import ru.taska.api.b2b.v1.RestrictionCode;
import ru.taska.api.b2b.v1.ReturnUnallocatedReceiptRpcRequest;
import ru.taska.api.b2b.v1.RpcActorFacts;
import ru.taska.api.b2b.v1.SubmitRefundRpcRequest;
import ru.taska.api.b2b.v1.Tenant;
import ru.taska.api.b2b.v1.TrustedTenantContext;
import ru.taska.api.b2b.v1.UnallocatedReturnRequest;
import ru.taska.api.b2b.v1.WireReceiptServiceGrpc;
import ru.taska.api.b2b.v1.WireReconciliationResult;
import ru.taska.billing.FinancialLedgerDependencies.Method;
import ru.taska.exception.DomainException;
import ru.taska.security.tenant.AdministrativeAccess;
import ru.taska.security.tenant.RegistryTestContext;
import ru.taska.security.tenant.RpcContextBridge;
import ru.taska.security.tenant.RpcContextSecurity;
import ru.taska.security.tenant.RpcTrustBackend;

@Testcontainers
@Timeout(90)
class WireReceiptIntegrationTest {
  @Container static final PostgreSQLContainer<?> database = SubscriptionIntegrationTest.pg;
  final PaymentSettlementIntegrationTest p = new PaymentSettlementIntegrationTest();
  final AtomicBoolean admin = new AtomicBoolean(true);
  final AtomicBoolean mfa = new AtomicBoolean(true);
  WireReceipts wires;
  SubscriptionRefunds refunds;
  int targetSeconds = 86400;
  FinancialLedger ledger;
  RpcTrustBackend primary;
  RpcContextSecurity guard;

  @BeforeAll
  static void setup() throws Exception {
    SubscriptionIntegrationTest.setup();
  }

  @AfterAll
  static void close() {
    SubscriptionIntegrationTest.close();
  }

  @AfterEach
  void clean() {
    p.cleanScope();
  }

  @BeforeEach
  void reset() {
    initialize(Method.WIRE);
  }

  void initialize(Method method) {
    initialize(method, false);
  }

  void initialize(Method method, boolean renewal) {
    p.prepare(method, renewal);
    ledger =
        new FinancialLedger(
            p.f.f.transactions,
            p.f.f.readers,
            (db, t, id) -> Mono.empty(),
            (db, t, i, ids) -> Mono.empty(),
            p.f.f.clock);
    primary = mock(RpcTrustBackend.class);
    when(primary.actorFacts(any(), anyString(), any()))
        .thenAnswer(
            inv -> {
              var c = ((RequestContext) inv.getArgument(0)).getContext();
              return Mono.just(
                  RpcActorFacts.newBuilder()
                      .setGlobalAdmin(admin.get())
                      .setWebMfa(mfa.get())
                      .addScopes("tenants:select")
                      .setActorGeneration("1")
                      .setActorUserId(ADMIN.toString())
                      .setCredentialId(c.getCredentialId())
                      .setSessionId(c.getSessionId())
                      .setExpiresAt(Instant.now().plusSeconds(120).toString())
                      .build());
            });
    guard =
        new RpcContextSecurity(
            "billing-service",
            Clock.systemUTC(),
            mock(RpcContextSecurity.Keys.class),
            (issuer, jti, until) -> Mono.just(true),
            (request, rpc, policy) ->
                Mono.just(
                    admin.get()
                        && mfa.get()
                        && policy.tenantRequired()
                        && AdministrativeAccess.selectedWeb(request.getContext())
                        && AdministrativeAccess.nativeResource(
                            rpc, request.getContext().getAction(), policy.mutation())
                        && AdministrativeAccess.nativeWrite(rpc)
                        && request.getContext().getTenantId().equals(A.toString())));
    String policy =
        "WIRE_RETURN_ES_V1|SANDBOX|WIRE_RETURN_ES_V1|test-v1|2026-01-01|2027-12-31|2026-02-02";
    var cases =
        new SettlementCases(
            p.f.f.store,
            p.settlement,
            ledger,
            t -> Mono.just(p.root.get()),
            new WireReturnCalendar(policy, WireBook.hash(policy)),
            p.f.f.clock);
    var excess = new ExcessRefunds(cases, ledger);
    refunds =
        new SubscriptionRefunds(
            p.f.f.transactions,
            p.f.f.readers,
            ledger,
            p.f.f.store,
            null,
            null,
            new PeriodCursor(Base64.getEncoder().encodeToString(new byte[32]), p.f.f.clock),
            p.f.f.clock,
            excess);
    wires =
        new WireReceipts(
            new WireAccess(primary, guard),
            ledger,
            p.f.f.store,
            p.settlement,
            t -> Mono.just(p.root.get()),
            db,
            TransactionalOperator.create(
                new org.springframework.r2dbc.connection.R2dbcTransactionManager(pool)),
            p.f.f.clock,
            "merchant-sandbox",
            "SANDBOX",
            p.f.invoices,
            WireReturnCalendarTest.calendar(),
            () -> Mono.just(new WirePolicy.Snapshot(false, targetSeconds, Instant.MAX)), excess);
  }

  TrustedTenantContext actor(String action) {
    var h = p.f.f.human(ADMIN, A, action);
    var now = Instant.now();
    return h.toBuilder()
        .setIssuedAt(now.toString())
        .setExpiresAt(now.plusSeconds(30).toString())
        .setContextVersion(1)
        .clearMembershipGeneration()
        .clearTenantId()
        .setCredentialKind(CredentialKind.CREDENTIAL_KIND_WEB_GLOBAL)
        .setCredentialId(h.getSessionId())
        .setAssertionId(UUID.randomUUID().toString())
        .clearScopes()
        .addScopes("tenants:select")
        .build();
  }

  <T> Mono<T> as(String action, Mono<T> work) {
    var request =
        RequestContext.newBuilder()
            .setContext(actor(action))
            .setHeader(
                ru.taska.api.common.v1.Header.newBuilder()
                    .setRequestId(UUID.randomUUID().toString()))
            .build();
    var fixture =
        new RpcContextSecurity(
            "billing-service",
            Clock.systemUTC(),
            mock(RpcContextSecurity.Keys.class),
            (issuer, jti, until) -> Mono.just(true),
            (r, rpc, policy) -> Mono.just(true));
    return fixture
        .authorize(request, action, new RpcContextSecurity.Policy(false, false))
        .flatMap(ctx -> RpcContextBridge.install(work, ctx));
  }

  MutationOptions key() {
    return MutationOptions.newBuilder().setIdempotencyKey(UUID.randomUUID().toString()).build();
  }

  RecordWireReceiptRpcRequest.Builder receipt(long amount, String reference) {
    return RecordWireReceiptRpcRequest.newBuilder()
        .setMutation(key())
        .setPayload(
            RecordWireReceiptRequest.newBuilder()
                .setBankReference(reference)
                .setProviderAccountId("merchant-sandbox")
                .setPayerRef("opaque-payer")
                .setAmount(WireBook.money(amount))
                .setInvoiceId(p.invoice.toString())
                .setEvidenceReference("statement")
                .setOccurredPrecision(OCCURRENCE_PRECISION_EXACT)
                .setOccurredAt(NOW.toString()));
  }

  Mono<PaymentFact> register(RecordWireReceiptRpcRequest q) {
    return as("recordWireReceipt", wires.record(q));
  }

  PaymentFact record(long amount, String reference) {
    return register(receipt(amount, reference).build()).block(WAIT);
  }

  ConfirmWireReceiptRpcRequest.Builder confirmation(PaymentFact fact) {
    return ConfirmWireReceiptRpcRequest.newBuilder()
        .setPaymentId(fact.getId())
        .setMutation(key())
        .setPayload(
            ConfirmWireReceiptRequest.newBuilder()
                .setConfirmed(true)
                .setExpectedInvoiceId(p.invoice.toString())
                .setEvidenceReference("statement"));
  }

  Mono<WireReconciliationResult> confirm(ConfirmWireReceiptRpcRequest q) {
    return as("confirmWireReceipt", wires.confirm(q));
  }

  WireReconciliationResult confirm(PaymentFact f) {
    return confirm(confirmation(f).build()).block(WAIT);
  }

  @Test
  void tenPlusTenProducesOnePaymentDecisionWithTwoSources() {
    var first = record(1000, "one");
    var waiting = confirm(first);
    assertEquals(OUTCOME_PARTIAL_WAITING, waiting.getOutcome());
    assertEquals("1000", waiting.getPayment().getMatchedUnallocated().getAmountMinor());
    assertEquals(0, p.count("payment_allocations"));
    assertEquals(0, p.count("subscription_periods"));
    var i = p.f.get(p.invoice.toString());
    assertEquals("1000", i.getRemaining().getAmountMinor());
    assertEquals(Invoice.StateValue.STATE_PARTIALLY_PAID, i.getState());
    var second = record(1000, "two");
    p.f.f.time.set(NOW.plus(Duration.ofDays(12)));
    var paid = confirm(second);
    assertEquals(OUTCOME_PAID, paid.getOutcome());
    assertEquals(2, p.count("payment_allocations"));
    assertEquals(2, globalCount("wire_assessments"));
    assertEquals(1, p.count("subscription_periods"));
    assertEquals(1, p.deliveries.get());
    assertEquals(p.f.f.time.get(), p.instantColumn("starts_at"));
    assertEquals(paid.getPeriodId(), confirm(first).getPeriodId());
    assertEquals("0", p.f.get(p.invoice.toString()).getRemaining().getAmountMinor());
    assertEquals(1, p.deliveries.get());
  }

  long globalCount(String table) {
    return operator
        .sql("SELECT count(*) n FROM taska." + table)
        .map((r, m) -> r.get("n", Long.class))
        .one()
        .block(WAIT);
  }

  @Test
  void wholeAndExcessAreIdempotentAcrossLostActivationAck() {
    var first = record(2500, "excess");
    var q = confirmation(first).build();
    p.loseDelivery.set(true);
    assertThrows(DomainException.class, () -> confirm(q).block(WAIT));
    assertEquals(1, p.count("subscription_periods"));
    p.loseDelivery.set(false);
    p.root.set(null); // Already committed decisions never require a new eligibility lookup.
    var paid = confirm(q).block(WAIT);
    assertEquals(OUTCOME_EXCESS_REFUND_REQUIRED, paid.getOutcome());
    assertEquals("500", paid.getPayment().getUnallocated().getAmountMinor());
    assertEquals("RETURN_REQUIRED", p.column("settlement_cases", "state"));
    assertEquals(paid, confirm(q).block(WAIT));
    assertEquals(1, p.count("payment_allocations"));
    assertEquals(1, p.count("payment_facts"));
    assertEquals(2, p.deliveries.get());
  }

  private <R> R operatorAction(String action, Mono<R> work) {
    var v =
        actor(action).toBuilder()
            .setTenantId(A.toString())
            .setAdministrativeScope(
                AdminScope.newBuilder()
                    .setKind(AdminScope.KindValue.KIND_TENANT_SET)
                    .addTenantIds(A.toString()))
            .setAdministrativeLevel(AdminGrant.LevelValue.LEVEL_MODIFY)
            .clearScopes()
            .addScopes("read")
            .addScopes("write")
            .build();
    return RegistryTestContext.withClaims(v, work).block(WAIT);
  }

  private ReturnUnallocatedReceiptRpcRequest excess(PaymentFact payment) {
    return ReturnUnallocatedReceiptRpcRequest.newBuilder()
        .setMutation(key())
        .setPayload(
            UnallocatedReturnRequest.newBuilder()
                .setConfirmed(true)
                .setPaymentFactId(payment.getId())
                .setReasonCode(RefundReasonCode.REFUND_REASON_CODE_EXCESS))
        .build();
  }

  @Test
  void excessIsOneReturnOfExactlyFiveAndPreservesPaidCoverage() {
    var payment = record(2500, "owned-excess");
    var q = excess(payment);
    assertThrows(
        DomainException.class,
        () -> as("returnUnallocatedReceipt", wires.returnExcess(q)).block(WAIT));
    confirm(confirmation(payment).build()).block(WAIT);
    var before = p.f.f.get(OWNER_A, A);
    mfa.set(false);
    assertThrows(
        DomainException.class,
        () -> as("returnUnallocatedReceipt", wires.returnExcess(q)).block(WAIT));
    mfa.set(true);
    var race =
        Flux.range(0, 4)
            .flatMap(
                i ->
                    as(
                            "returnUnallocatedReceipt",
                            wires.returnExcess(i % 2 == 0 ? q : excess(payment)))
                        .subscribeOn(Schedulers.parallel()))
            .collectList()
            .block(WAIT);
    assertEquals(1, new HashSet<>(race).size());
    var first = race.getFirst();
    assertEquals(Refund.KindValue.KIND_UNALLOCATED_RETURN, first.getKind());
    assertEquals("500", first.getAmount().getAmountMinor());
    assertEquals("2026-02-09T12:34:56Z", first.getDecisionDueAt());
    assertEquals(first.getDecisionDueAt(), first.getSendDueAt());
    assertEquals(1, p.count("refunds"));
    var approved =
        operatorAction(
            "decideRefund",
            refunds.decideRefund(
                DecideRefundRpcRequest.newBuilder()
                    .setTenantId(A.toString())
                    .setRefundId(first.getId())
                    .setMutation(key().toBuilder().setExpectedVersion(first.getVersion()))
                    .setPayload(
                        RefundDecisionRequest.newBuilder()
                            .setConfirmed(true)
                            .setReason("Verified")
                            .setDecision(RefundDecisionRequest.DecisionValue.DECISION_APPROVE))
                    .build()));
    var sent =
        operatorAction(
            "submitRefund",
            refunds.submitRefund(
                SubmitRefundRpcRequest.newBuilder()
                    .setTenantId(A.toString())
                    .setRefundId(first.getId())
                    .setMutation(key().toBuilder().setExpectedVersion(approved.getVersion()))
                    .setPayload(
                        RefundSubmissionRequest.newBuilder()
                            .setConfirmed(true)
                            .setExternalReference("return-five")
                            .setEvidenceReference("submission"))
                    .build()));
    assertEquals(Refund.StateValue.STATE_SUBMITTING, sent.getState());
    assertEquals(1, p.count("payment_facts"));
    var confirmation =
        ConfirmRefundRpcRequest.newBuilder()
            .setTenantId(A.toString())
            .setRefundId(first.getId())
            .setMutation(key().toBuilder().setExpectedVersion(sent.getVersion()))
            .setPayload(
                RefundConfirmationRequest.newBuilder()
                    .setConfirmed(true)
                    .setExternalReference("return-five")
                    .setEvidenceReference("confirmed")
                    .setConfirmedAt(p.f.f.clock.instant().toString()))
            .build();
    assertThrows(
        DomainException.class,
        () ->
            operatorAction(
                "confirmRefund",
                refunds.confirmRefund(
                    confirmation.toBuilder()
                        .setPayload(
                            confirmation.getPayload().toBuilder().setExternalReference("other"))
                        .build())));
    var done = operatorAction("confirmRefund", refunds.confirmRefund(confirmation));
    assertEquals(done, operatorAction("confirmRefund", refunds.confirmRefund(confirmation)));
    assertEquals(Refund.StateValue.STATE_CONFIRMED, done.getState());
    assertEquals(first.getSendDueAt(), done.getSendDueAt());
    assertEquals(first, as("returnUnallocatedReceipt", wires.returnExcess(q)).block(WAIT));
    assertEquals(2, p.count("payment_facts"));
    assertEquals("2000", p.column("payment_allocations", "amount_minor"));
    assertEquals("0", p.column("financial_balances", "unallocated_remaining"));
    assertEquals(before, p.f.f.get(OWNER_A, A));
    var page =
        p.f
            .as(
                "listRefunds",
                refunds.listRefunds(
                    ListRefundsRpcRequest.newBuilder()
                        .setTenantId(A.toString())
                        .setInvoiceId(p.invoice.toString())
                        .build()))
            .block(WAIT);
    assertEquals(List.of(done), page.getItemsList());
  }

  @Test
  void fullyAllocatedTransferCannotBeReturnedAsExcess() {
    var payment = record(2000, "paid-in-full");
    confirm(confirmation(payment).build()).block(WAIT);
    assertThrows(
        DomainException.class,
        () -> as("returnUnallocatedReceipt", wires.returnExcess(excess(payment))).block(WAIT));
    assertEquals(0, p.count("refunds"));
    assertEquals("GRANTED", p.column("subscription_periods", "status"));
  }

  @Test
  void repeatedReferenceAndConcurrentConfirmationAreOneEffect() {
    var q = receipt(2000, "entry").build();
    var records =
        Flux.range(0, 5)
            .flatMap(
                n ->
                    register(q.toBuilder().setMutation(key()).build())
                        .subscribeOn(Schedulers.parallel()))
            .collectList()
            .block(WAIT);
    assertEquals(1, new HashSet<>(records).size());
    assertThrows(DomainException.class, () -> register(receipt(2200, "entry").build()).block(WAIT));
    var results =
        Flux.range(0, 5)
            .flatMap(
                n ->
                    confirm(confirmation(records.getFirst()).build())
                        .subscribeOn(Schedulers.parallel()))
            .collectList()
            .block(WAIT);
    assertTrue(results.stream().allMatch(v -> v.getOutcome() == OUTCOME_PAID));
    assertEquals(1, results.stream().map(WireReconciliationResult::getPeriodId).distinct().count());
    assertEquals(1, p.count("payment_allocations"));
    assertEquals(1, p.count("payment_facts"));
    assertEquals(1, p.count("subscription_periods"));
    assertEquals(1, p.count("initial_payment_deliveries"));
  }

  @Test
  void dayWaitsForRefinementWithoutRewritingTheStatement() {
    var q = receipt(2000, "day");
    q.getPayloadBuilder()
        .clearOccurredAt()
        .setOccurredPrecision(OCCURRENCE_PRECISION_DAY)
        .setOccurredNotBefore(NOW.minusSeconds(30).toString())
        .setOccurredBefore(NOW.plusSeconds(86400).toString());
    var fact = register(q.build()).block(WAIT);
    assertEquals(OUTCOME_MANUAL_REVIEW, confirm(fact).getOutcome());
    assertEquals(0, p.count("payment_allocations"));
    var refine =
        AppendWireEvidenceRefinementRpcRequest.newBuilder()
            .setPaymentId(fact.getId())
            .setMutation(key())
            .setPayload(
                FinancialEvidenceRefinementRequest.newBuilder()
                    .setConfirmed(true)
                    .setOccurredPrecision(OCCURRENCE_PRECISION_EXACT)
                    .setPayerRef("opaque-payer")
                    .setEvidenceRef("new-statement")
                    .setDigest("ab".repeat(32))
                    .setOccurredAt(NOW.minusSeconds(20).toString()))
            .build();
    var wrong =
        refine.toBuilder().setPayload(refine.getPayload().toBuilder().setPayerRef("other")).build();
    assertThrows(
        DomainException.class,
        () -> as("appendWireEvidenceRefinement", wires.refine(wrong)).block(WAIT));
    var evidence = as("appendWireEvidenceRefinement", wires.refine(refine)).block(WAIT);
    assertFalse(fact.hasReconciliationTargetAt());
    var altered =
        refine.toBuilder()
            .setMutation(key())
            .setPayload(
                refine.getPayload().toBuilder()
                    .setDigest("d".repeat(64))
                    .setOccurredAt(NOW.minusSeconds(30).toString()))
            .build();
    assertThrows(
        DomainException.class,
        () -> as("appendWireEvidenceRefinement", wires.refine(altered)).block(WAIT));
    var command = confirmation(fact);
    command
        .getPayloadBuilder()
        .setEvidenceId(evidence.getEvidenceId())
        .setEvidenceReference(evidence.getEvidenceRef());
    var applied = confirm(command.build()).block(WAIT);
    assertEquals(OUTCOME_PAID, applied.getOutcome());
    assertEquals(
        NOW.minusSeconds(20).plusSeconds(86400).toString(),
        applied.getPayment().getReconciliationTargetAt());
    assertEquals("DAY", p.column("payment_facts", "occurred_precision"));
    assertEquals(1, p.count("payment_facts"));
  }

  @Test
  void unidentifiedReceiptOnlyAppearsInAdminQueueAndNeverActivates() {
    var q = receipt(2000, "not-assigned");
    q.getPayloadBuilder().clearInvoiceId();
    var fact = register(q.build()).block(WAIT);
    assertThrows(DomainException.class, () -> confirm(fact));
    assertEquals(0, p.count("payment_facts"));
    var page =
        as(
                "listUnmatchedWireReceipts",
                wires.unmatched(ListUnmatchedWireReceiptsRpcRequest.getDefaultInstance()))
            .block(WAIT);
    assertEquals(fact.getId(), page.getItems(0).getId());
    assertEquals(0, p.count("subscription_periods"));
    mfa.set(false);
    assertThrows(
        DomainException.class,
        () ->
            as("listWireReceipts", wires.list(ListWireReceiptsRpcRequest.getDefaultInstance()))
                .block(WAIT));
    mfa.set(true);
    admin.set(false);
    assertThrows(DomainException.class, () -> record(2000, "denied"));
    assertEquals(1, globalCount("wire_receipt_entries"));
  }

  @Test
  void lateFirstReceiptIsMoneyWithoutCoverage() {
    p.f.f.time.set(NOW.plus(Duration.ofDays(12)));
    var q = receipt(2000, "late");
    q.getPayloadBuilder().setOccurredAt(p.f.f.time.get().toString());
    var fact = register(q.build()).block(WAIT);
    var result = confirm(fact);
    assertEquals(OUTCOME_LATE_INITIAL_REFUND_AND_REINVOICE, result.getOutcome());
    assertEquals(result, confirm(fact));
    assertTrue(result.hasRefundId());
    assertTrue(result.hasReplacementInvoiceId());
    assertEquals(1, p.count("refunds"));
    assertEquals(2, p.count("invoices"));
    assertEquals(1, p.count("wire_replacements"));
    assertEquals("RETURN_IN_PROGRESS", p.column("settlement_cases", "state"));
    assertTrue(
        operator
            .sql(
                """
                SELECT n.payable_until<=o.creation_deadline_snapshot AND n.creation_deadline_snapshot=o.creation_deadline_snapshot
                  AND n.replaces_invoice_id=o.id AND n.id<>o.id AND o.state='OPEN' AND n.state='OPEN' ok
                 FROM taska.invoices o JOIN taska.invoices n ON n.replaces_invoice_id=o.id WHERE o.id=:old
                """)
            .bind("old", p.invoice)
            .map((r, m) -> r.get("ok", Boolean.class))
            .one()
            .block(WAIT));
    assertEquals(1, p.count("payment_facts"));
    assertEquals(0, p.count("payment_allocations"));
    assertEquals(0, p.deliveries.get());
    // The old transfer is reserved, only a new bank source can pay the replacement.
    p.invoice = UUID.fromString(result.getReplacementInvoiceId());
    var next = receipt(2000, "new-wire");
    next.getPayloadBuilder().setOccurredAt(p.f.f.time.get().toString());
    var paid = confirm(register(next.build()).block(WAIT));
    assertEquals(OUTCOME_PAID, paid.getOutcome());
    assertEquals(1, p.count("subscription_periods"));
    assertEquals(1, p.count("refunds"));
    assertEquals(1, p.deliveries.get());
    assertEquals(
        p.root.get().getCreationOperationId(),
        p.column("payment_settlements", "creation_operation_id"));
  }

  @Test
  void actuallyLatePartialReturnsWithoutExtendingOrReplacingTheInvoice() {
    p.f.f.time.set(NOW.plus(Duration.ofDays(10)));
    var q = receipt(500, "late-partial");
    q.getPayloadBuilder().setOccurredAt(p.f.f.time.get().toString());
    var fact = register(q.build()).block(WAIT);
    var result = confirm(fact);
    assertTrue(result.hasRefundId());
    assertFalse(result.hasReplacementInvoiceId());
    assertEquals("500", p.column("refunds", "principal_minor"));
    assertEquals(result, confirm(fact));
    assertEquals(0, p.count("payment_allocations"));
    assertEquals(0, p.count("subscription_periods"));
  }

  @ParameterizedTest
  @ValueSource(strings = {"LATE_INITIAL", "CLOSED_CREATION", "EXPIRED_PARTIAL"})
  void lateReturnCanBeListedDecidedAndConfirmedExactlyOnce(String reason) {
    if ("CLOSED_CREATION".equals(reason)) {
      p.root.set(p.root.get().toBuilder()
          .setLifecycle(Tenant.LifecycleValue.LIFECYCLE_OWNER_CANCELLED).build());
    } else {
      p.f.f.time.set(NOW.plus(Duration.ofDays(12)));
    }
    int amount = "EXPIRED_PARTIAL".equals(reason) ? 500 : 2000;
    var receipt = receipt(amount, "return-" + reason);
    receipt.getPayloadBuilder().setOccurredAt(p.f.f.time.get().toString());
    var payment = register(receipt.build()).block(WAIT);
    var reconciliation = confirmation(payment).build();
    var reconciled = confirm(reconciliation).block(WAIT);
    var first = p.f.as("getRefund", refunds.getRefund(GetRefundRpcRequest.newBuilder()
        .setTenantId(A.toString()).setRefundId(reconciled.getRefundId()).build())).block(WAIT);
    assertEquals(reconciled.getRefundId(), first.getId());
    assertEquals(Integer.toString(amount), first.getAmount().getAmountMinor());
    var list = p.f.as("listRefunds", refunds.listRefunds(ListRefundsRpcRequest.newBuilder()
        .setTenantId(A.toString()).setInvoiceId(p.invoice.toString()).build())).block(WAIT);
    assertEquals(List.of(first), list.getItemsList());
    assertThrows(DomainException.class, () -> p.f.as("getRefund",
        refunds.getRefund(GetRefundRpcRequest.newBuilder()
            .setTenantId(B.toString()).setRefundId(first.getId()).build())).block(WAIT));
    assertThrows(DomainException.class, () -> operatorAction("decideRefund",
        refunds.decideRefund(DecideRefundRpcRequest.newBuilder()
            .setTenantId(A.toString()).setRefundId(first.getId())
            .setMutation(key().toBuilder().setExpectedVersion("999"))
            .setPayload(RefundDecisionRequest.newBuilder().setConfirmed(true).setReason("Устаревшая версия")
                .setDecision(RefundDecisionRequest.DecisionValue.DECISION_APPROVE)).build())));
    assertEquals(1, p.count("refunds"));
    var approved = operatorAction("decideRefund", refunds.decideRefund(DecideRefundRpcRequest.newBuilder()
        .setTenantId(A.toString()).setRefundId(first.getId())
        .setMutation(key().toBuilder().setExpectedVersion(first.getVersion()))
        .setPayload(RefundDecisionRequest.newBuilder().setConfirmed(true).setReason("Проверено")
            .setDecision(RefundDecisionRequest.DecisionValue.DECISION_APPROVE)).build()));
    var sent = operatorAction("submitRefund", refunds.submitRefund(SubmitRefundRpcRequest.newBuilder()
        .setTenantId(A.toString()).setRefundId(first.getId())
        .setMutation(key().toBuilder().setExpectedVersion(approved.getVersion()))
        .setPayload(RefundSubmissionRequest.newBuilder().setConfirmed(true)
            .setExternalReference("outgoing-" + reason).setEvidenceReference("submission")).build()));
    var command = ConfirmRefundRpcRequest.newBuilder().setTenantId(A.toString()).setRefundId(first.getId())
        .setMutation(key().toBuilder().setExpectedVersion(sent.getVersion()))
        .setPayload(RefundConfirmationRequest.newBuilder().setConfirmed(true)
            .setExternalReference("outgoing-" + reason).setEvidenceReference("confirmation")
            .setConfirmedAt(p.f.f.clock.instant().toString())).build();
    var done = operatorAction("confirmRefund", refunds.confirmRefund(command));
    assertEquals(done, operatorAction("confirmRefund", refunds.confirmRefund(command)));
    assertEquals(Refund.StateValue.STATE_CONFIRMED, done.getState());
    assertEquals(first.getSendDueAt(), done.getSendDueAt());
    assertEquals(0, p.count("payment_allocations"));
    assertEquals(0, p.count("subscription_periods"));
    assertEquals(1, p.count("refunds"));
    assertEquals(2, p.count("payment_facts"));
    assertEquals(reconciled, confirm(reconciliation).block(WAIT));
  }

  @Test
  void unknownSourceBecomesOneVerifiedTenantFactOnlyAfterExplicitAssignment() {
    var q =
        RecordUnmatchedWireReceiptRpcRequest.newBuilder()
            .setMutation(key())
            .setPayload(
                RecordUnmatchedWireReceiptRequest.newBuilder()
                    .setBankReference("unknown")
                    .setProviderAccountId("merchant-sandbox")
                    .setAmount(WireBook.money(2000))
                    .setEvidenceReference("statement")
                    .setEvidenceDigest("a".repeat(64))
                    .setOccurredPrecision(OCCURRENCE_PRECISION_EXACT)
                    .setOccurredAt(NOW.toString()))
            .build();
    var unknown = as("recordUnmatchedWireReceipt", wires.unknown(q)).block(WAIT);
    assertFalse(unknown.hasPayerRef());
    assertEquals("a".repeat(64), unknown.getEvidenceDigest());
    assertEquals(1, globalCount("unmatched_bank_receipts"));
    assertEquals(0, p.count("payment_facts"));
    var assignment =
        AssignUnmatchedWireReceiptRpcRequest.newBuilder()
            .setReceiptId(unknown.getId())
            .setMutation(key())
            .setPayload(
                AssignUnmatchedWireReceiptRequest.newBuilder()
                    .setInvoiceId(p.invoice.toString())
                    .setPayerRef("verified-payer")
                    .setEvidenceDigest("b".repeat(64))
                    .setEvidenceReference("verified-invoice"));
    assertThrows(
        DomainException.class,
        () -> as("assignUnmatchedWireReceipt", wires.assign(assignment.build())).block(WAIT));
    assignment.getPayloadBuilder().setConfirmed(true);
    admin.set(false);
    assertThrows(
        DomainException.class,
        () -> as("assignUnmatchedWireReceipt", wires.assign(assignment.build())).block(WAIT));
    admin.set(true);
    var assigned = as("assignUnmatchedWireReceipt", wires.assign(assignment.build())).block(WAIT);
    assertEquals(
        assigned, as("assignUnmatchedWireReceipt", wires.assign(assignment.build())).block(WAIT));
    assertEquals(unknown.getId(), assigned.getId());
    assertEquals("verified-payer", assigned.getPayerRef());
    assertEquals(unknown.getAmount(), assigned.getUnallocated());
    assertEquals(1, p.count("payment_facts"));
    assertEquals(0, p.count("payment_allocations"));
    assertEquals(
        0,
        as(
                "listUnmatchedWireReceipts",
                wires.unmatched(ListUnmatchedWireReceiptsRpcRequest.getDefaultInstance()))
            .block(WAIT)
            .getItemsCount());
    assertThrows(
        DomainException.class,
        () ->
            as("assignUnmatchedWireReceipt", wires.assign(assignment.setMutation(key()).build()))
                .block(WAIT));
    assertEquals(OUTCOME_PAID, confirm(assigned).getOutcome());
    assertEquals(1, p.count("subscription_periods"));
  }

  @Test
  void lateRenewalTopUpCannotRescueAnExpiredPartial() {
    initialize(Method.WIRE, true);
    p.root.set(
        p.root.get().toBuilder()
            .setLifecycle(Tenant.LifecycleValue.LIFECYCLE_ACTIVE)
            .setRestrictionVersion("1")
            .build());
    var first = record(1000, "waiting");
    assertEquals(OUTCOME_PARTIAL_WAITING, confirm(first).getOutcome());
    p.f.f.time.set(NOW.plus(Duration.ofDays(12)));
    var q = receipt(1000, "late-top-up");
    q.getPayloadBuilder().setOccurredAt(p.f.f.time.get().toString());
    assertTrue(confirm(register(q.build()).block(WAIT)).hasRefundId());
    assertTrue(confirm(first).hasRefundId());
    assertEquals(2, p.count("refunds"));
    assertEquals(0, p.count("subscription_periods"));
    assertEquals(0, p.count("payment_allocations"));
  }

  @Test
  void actualLateRenewalNeedsCurrentPlatformFactsAndKeepsOwnerPause() {
    initialize(Method.WIRE, true);
    var now = NOW.plus(Duration.ofDays(12));
    p.f.f.time.set(now);
    p.root.set(
        p.root.get().toBuilder()
            .setLifecycle(Tenant.LifecycleValue.LIFECYCLE_ACTIVE)
            .setRestrictionVersion("8")
            .addIndependentRestrictions(RestrictionCode.RESTRICTION_CODE_PLATFORM_BLOCK)
            .build());
    var q = receipt(2000, "late-renewal");
    q.getPayloadBuilder().setOccurredAt(now.minusSeconds(120).toString());
    var fact = register(q.build()).block(WAIT);
    assertEquals(OUTCOME_MANUAL_REVIEW, confirm(fact).getOutcome());
    assertEquals(0, p.count("subscription_periods"));
    p.root.set(
        p.root.get().toBuilder()
            .setRestrictionVersion("9")
            .clearIndependentRestrictions()
            .addIndependentRestrictions(RestrictionCode.RESTRICTION_CODE_OWNER_PAUSE)
            .build());
    var accepted = confirm(fact);
    assertEquals(OUTCOME_LATE_RENEWAL_NEW_PERIOD, accepted.getOutcome());
    assertEquals(accepted, confirm(fact));
    assertEquals(1, p.count("subscription_periods"));
    assertEquals(
        now,
        operator
            .sql("SELECT starts_at FROM taska.subscription_periods WHERE tenant_id=:t")
            .bind("t", A)
            .map((r, m) -> r.get("starts_at", OffsetDateTime.class).toInstant())
            .one()
            .block(WAIT));
    assertEquals(
        RestrictionCode.RESTRICTION_CODE_OWNER_PAUSE, p.root.get().getIndependentRestrictions(0));
    assertEquals(0, p.deliveries.get());
  }

  @Test
  void closedCreationOnlyReturnsWhereasTimelyAutoClosedCanActivate() {
    p.root.set(
        p.root.get().toBuilder()
            .setLifecycle(Tenant.LifecycleValue.LIFECYCLE_OWNER_CANCELLED)
            .build());
    var result = confirm(record(2000, "cancelled"));
    assertEquals(OUTCOME_CLOSED_CREATION_REFUND_REQUIRED, result.getOutcome());
    assertTrue(result.hasRefundId());
    assertFalse(result.hasReplacementInvoiceId());
    assertEquals(0, p.count("payment_allocations"));
    assertEquals(1, p.count("invoices"));
    initialize(Method.WIRE);
    p.f.f.time.set(NOW.plus(Duration.ofDays(31)));
    p.root.set(
        p.root.get().toBuilder().setLifecycle(Tenant.LifecycleValue.LIFECYCLE_AUTO_CLOSED).build());
    assertEquals(OUTCOME_PAID, confirm(record(2000, "timely-initial")).getOutcome());
    assertEquals(0, p.count("refunds"));
    assertEquals(1, p.deliveries.get());
  }

  @Test
  void competingPspAndTransferKeepBothSourcesWithOneCoverage() {
    initialize(Method.PSP);
    var proof = p.proof(p.movement(2000, "psp", Method.PSP, NOW, NOW));
    var wire = record(2000, "actual-wire");
    var attempts =
        Flux.merge(
                confirm(confirmation(wire).build())
                    .map(v -> v.getOutcome().name())
                    .subscribeOn(Schedulers.parallel()),
                p.apply(proof).map(v -> v.getOutcome().name()).subscribeOn(Schedulers.parallel()))
            .collectList()
            .block(WAIT);
    assertTrue(attempts.contains("OUTCOME_APPLIED"));
    assertTrue(attempts.contains("OUTCOME_MANUAL_REVIEW"));
    assertEquals(2, p.count("payment_facts"));
    assertEquals(1, p.count("payment_allocations"));
    assertEquals(1, p.count("subscription_periods"));
    assertEquals(1, p.deliveries.get());
    assertEquals("RETURN_REQUIRED", p.column("settlement_cases", "state"));
  }

  private RequestContext wire(String action) {
    Instant now = Instant.now();
    return RequestContext.newBuilder()
        .setHeader(
            ru.taska.api.common.v1.Header.newBuilder().setRequestId(UUID.randomUUID().toString()))
        .setContext(
            actor(action).toBuilder()
                .setIssuedAt(now.toString())
                .setExpiresAt(now.plusSeconds(30).toString())
                .setAssertionId(UUID.randomUUID().toString())
                .setContextVersion(1))
        .build();
  }

  @Test
  void signedWireRpcChecksActorAndMfaAgainOnEachRead(
      @org.junit.jupiter.api.io.TempDir java.nio.file.Path certs) throws Exception {

    ProviderInboxRpcIntegrationTest.certs(certs, "api-gateway");
    var pair = java.security.KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
    var keys =
        new ru.taska.security.tenant.RpcContextSecurity.Keys() {
          public ru.taska.security.tenant.RpcContextSecurity.SigningKey signingKey(String issuer) {
            return new ru.taska.security.tenant.RpcContextSecurity.SigningKey(
                "fixture", pair.getPrivate());
          }

          public java.security.PublicKey verificationKey(String issuer, String kid) {
            return issuer.equals("api-gateway") && kid.equals("fixture") ? pair.getPublic() : null;
          }
        };
    var consumed = ConcurrentHashMap.<String>newKeySet();
    ru.taska.security.tenant.RpcContextSecurity.ReplayGuard replay =
        (issuer, jti, until) -> Mono.just(consumed.add(issuer + ":" + jti));
    var online = new AtomicBoolean(true);
    ru.taska.security.tenant.RpcContextSecurity.Authority authority =
        (ctx, rpc, policy) ->
            Mono.just(online.get() && ctx.getContext().getIssuerService().equals("api-gateway"));
    var sender =
        new ru.taska.security.tenant.RpcContextSecurity(
            "api-gateway", Clock.systemUTC(), keys, replay, authority);
    var receiver =
        new ru.taska.security.tenant.RpcContextSecurity(
            "billing-service", Clock.systemUTC(), keys, replay, authority);
    var beans = new org.springframework.beans.factory.support.DefaultListableBeanFactory();
    beans.registerSingleton("security", receiver);
    var interceptor =
        new BillingConfiguration()
            .registrySecurity(
                beans.getBeanProvider(ru.taska.security.tenant.RpcContextSecurity.class), "test");
    var server =
        io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder.forAddress(
                new java.net.InetSocketAddress("127.0.0.1", 0))
            .sslContext(
                io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts.forServer(
                        certs.resolve("billing-service.crt").toFile(),
                        certs.resolve("billing-service.key").toFile())
                    .trustManager(certs.resolve("ca.crt").toFile())
                    .clientAuth(io.grpc.netty.shaded.io.netty.handler.ssl.ClientAuth.REQUIRE)
                    .build())
            .addService(
                io.grpc.ServerInterceptors.intercept(new WireReceiptGrpc(wires), interceptor))
            .build()
            .start();
    var channel =
        io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder.forAddress(
                "localhost", server.getPort())
            .sslContext(
                io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts.forClient()
                    .trustManager(certs.resolve("ca.crt").toFile())
                    .keyManager(
                        certs.resolve("api-gateway.crt").toFile(),
                        certs.resolve("api-gateway.key").toFile())
                    .build())
            .build();

    try {
      var stub =
          WireReceiptServiceGrpc.newBlockingStub(channel).withDeadlineAfter(10, TimeUnit.SECONDS);
      var request = receipt(2000, "signed").setContext(wire("recordWireReceipt")).build();
      assertThrows(io.grpc.StatusRuntimeException.class, () -> stub.recordWireReceipt(request));
      var writer =
          stub.withInterceptors(
              io.grpc.stub.MetadataUtils.newAttachHeadersInterceptor(
                  BillingCatalogIntegrationTest.signed(
                      sender,
                      request,
                      new RpcContextSecurity.Policy(false, true),
                      WireReceiptServiceGrpc.getRecordWireReceiptMethod().getFullMethodName())));
      var payment = writer.recordWireReceipt(request);
      assertThrows(io.grpc.StatusRuntimeException.class, () -> writer.recordWireReceipt(request));
      var read =
          ListWireReceiptsRpcRequest.newBuilder().setContext(wire("listWireReceipts")).build();
      var reader =
          stub.withInterceptors(
              io.grpc.stub.MetadataUtils.newAttachHeadersInterceptor(
                  BillingCatalogIntegrationTest.signed(
                      sender,
                      read,
                      new RpcContextSecurity.Policy(false, false),
                      WireReceiptServiceGrpc.getListWireReceiptsMethod().getFullMethodName())));
      assertEquals(payment, reader.listWireReceipts(read).getItems(0));
      mfa.set(false);
      assertThrows(io.grpc.StatusRuntimeException.class, () -> reader.listWireReceipts(read));
      assertEquals(1, p.count("payment_facts"));
      assertEquals(0, p.count("payment_allocations"));
    } finally {
      channel.shutdownNow().awaitTermination(10, TimeUnit.SECONDS);
      server.shutdownNow().awaitTermination(10, TimeUnit.SECONDS);
    }
  }

  @Test
  void receiptKeyBindsBodyAndPartialBecomesReturnableWithoutRemovingMoney() {
    var q = receipt(1200, "partial").build();
    var fact = register(q).block(WAIT);
    assertEquals(NOW.plusSeconds(86400).toString(), fact.getReconciliationTargetAt());
    targetSeconds = 7200;
    assertEquals(fact, register(q).block(WAIT));
    assertThrows(
        DomainException.class,
        () ->
            register(
                    q.toBuilder()
                        .setPayload(q.getPayload().toBuilder().setBankReference("other"))
                        .build())
                .block(WAIT));
    assertEquals(OUTCOME_PARTIAL_WAITING, confirm(fact).getOutcome());
    p.f.f.time.set(NOW.plus(Duration.ofDays(12)));
    var cases =
        new SettlementCases(
            p.f.f.store,
            p.settlement,
            ledger,
            t -> Mono.just(p.root.get()),
            WireReturnCalendarTest.calendar(),
            p.f.f.clock);
    var a =
        actor("listSettlementCases").toBuilder()
            .setTenantId(A.toString())
            .clearScopes()
            .addScopes("read")
            .setAdministrativeScope(
                AdminScope.newBuilder()
                    .setKind(AdminScope.KindValue.KIND_TENANT_SET)
                    .addTenantIds(A.toString()))
            .setAdministrativeLevel(AdminGrant.LevelValue.LEVEL_READ)
            .build();
    var queue =
        RegistryTestContext.withClaims(
                a,
                cases.list(
                    ListSettlementCasesRequest.newBuilder().setTenantId(A.toString()).build()))
            .block(WAIT);
    assertEquals("RETURN_REQUIRED", queue.getItems(0).getState());
    assertEquals(1200, queue.getItems(0).getUnallocatedMinor());
    assertEquals(fact.getReconciliationTargetAt(), queue.getItems(0).getReconciliationTargetAt());
    assertFalse(queue.getItems(0).hasRefund());
    var expired = confirm(fact);
    assertTrue(expired.hasRefundId());
    assertEquals(expired, confirm(fact));
    assertEquals("1200", p.column("refunds", "principal_minor"));
    assertEquals(0, p.count("payment_allocations"));
  }

  private Mono<Integer> runRenewal(WireRenewals worker) {
    var claims =
        p.f.f.worker(A, "issueRenewalInvoice", "billing-service").toBuilder()
            .setServicePurpose("BILLING_WIRE_RENEWAL")
            .setServiceIdentity("billing-service")
            .build();
    return RegistryTestContext.withClaims(claims, worker.run(A));
  }

  private Instant activeBankPeriod() {
    var source = record(2000, "paid-initial");
    assertEquals(OUTCOME_PAID, confirm(source).getOutcome());
    sql("UPDATE taska.subscriptions SET renewal_enabled=true WHERE tenant_id='" + A + "'");
    p.root.set(
        p.root.get().toBuilder()
            .setLifecycle(Tenant.LifecycleValue.LIFECYCLE_ACTIVE)
            .setRestrictionVersion("1")
            .build());
    return operator
        .sql("SELECT ends_at FROM taska.subscription_periods WHERE tenant_id=:t")
        .bind("t", A)
        .map((r, m) -> r.get("ends_at", OffsetDateTime.class).toInstant())
        .one()
        .block(WAIT);
  }

  @Test
  void wireLeadIsIndependentOfDueWindowAndAnAdmissionRetryNeverReissues() {
    var end = activeBankPeriod();
    var enabled = new AtomicBoolean(true);
    var notices = new ConcurrentHashMap<UUID, UUID>();
    var failResponse = new AtomicBoolean(true);
    var worker =
        new WireRenewals(
            p.f.f.store,
            p.f.invoices,
            () -> Mono.just(new WirePolicy.Snapshot(enabled.get(), 86400, Instant.MAX)),
            tenant -> Mono.just(p.root.get()),
            (tenant, notice) -> {
              assertEquals(A, tenant);
              var inbox = notices.computeIfAbsent(notice, k -> UUID.randomUUID());
              if (failResponse.getAndSet(false))
                return Mono.error(new IllegalStateException("lost receipt"));
              return Mono.just(
                  NotificationAdmission.newBuilder()
                      .setEventId(notice.toString())
                      .setInboxCreated(1)
                      .setDeliveryRequestsCreated(1)
                      .setMandatoryInboxId(inbox.toString())
                      .setInboxCreatedAt(p.f.f.time.get().toString())
                      .build());
            },
            p.f.f.clock,
            Duration.ofDays(7),
            Duration.ofDays(4));
    p.f.f.time.set(end.minus(Duration.ofDays(7)).minusSeconds(1));
    assertEquals(0, runRenewal(worker).block(WAIT));
    p.f.f.time.set(end.minus(Duration.ofDays(7)));
    enabled.set(false);
    assertEquals(0, runRenewal(worker).block(WAIT));
    assertEquals(1, p.count("invoices"));
    enabled.set(true);
    assertThrows(IllegalStateException.class, () -> runRenewal(worker).block(WAIT));
    assertEquals(2, p.count("invoices"));
    assertEquals(1, p.count("wire_renewal_notices"));
    assertEquals(0, p.count("wire_renewal_receipts"));
    assertEquals(
        p.f.f.time.get().plus(Duration.ofDays(4)),
        operator
            .sql(
                "SELECT payable_until FROM taska.invoices WHERE tenant_id=:t AND purpose='RENEWAL'")
            .bind("t", A)
            .map((r, m) -> r.get("payable_until", OffsetDateTime.class).toInstant())
            .one()
            .block(WAIT));
    enabled.set(false);
    assertEquals(1, runRenewal(worker).block(WAIT));
    assertEquals(0, runRenewal(worker).block(WAIT));
    assertEquals(1, notices.size());
    assertEquals(1, p.count("wire_renewal_receipts"));
    assertEquals(1, p.count("subscription_periods"));
    assertEquals(0, p.count("refunds"));
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(booleans = {true, false})
  void aConcurrentInconsistentReceiptIsNotAnExactReplay(boolean differentInbox) {
    var end = activeBankPeriod();
    p.f.f.time.set(end.minus(Duration.ofDays(6)));
    UUID inbox = UUID.randomUUID();
    UUID receivedInbox = differentInbox ? UUID.randomUUID() : inbox;
    Instant receivedTime = differentInbox ? p.f.f.time.get() : p.f.f.time.get().minusSeconds(1);
    var worker =
        new WireRenewals(
            p.f.f.store,
            p.f.invoices,
            () -> Mono.just(new WirePolicy.Snapshot(true, 86400, Instant.MAX)),
            tenant -> Mono.just(p.root.get()),
            (tenant, notice) ->
                // The other worker commits after dispatch read the queue, before this reply.
                operator.sql("""
                    INSERT INTO taska.wire_renewal_receipts(tenant_id,notice_id,inbox_id,created_at)
                      VALUES(:tenant,:notice,:inbox,:time)
                    """)
                    .bind("tenant", tenant)
                    .bind("notice", notice)
                    .bind("inbox", inbox)
                    .bind("time", WireBook.offset(p.f.f.time.get()))
                    .then()
                    .thenReturn(
                        NotificationAdmission.newBuilder()
                            .setEventId(notice.toString())
                            .setInboxCreated(1)
                            .setDeliveryRequestsCreated(1)
                            .setMandatoryInboxId(receivedInbox.toString())
                            .setInboxCreatedAt(receivedTime.toString())
                            .build()),
            p.f.f.clock,
            Duration.ofDays(7),
            Duration.ofDays(7));
    var rejected = assertThrows(DomainException.class, () -> runRenewal(worker).block(WAIT));
    assertEquals(ru.taska.exception.DomainStatus.UNAVAILABLE, rejected.getStatus());
    assertEquals(inbox.toString(), p.column("wire_renewal_receipts", "inbox_id"));
    assertEquals(1, p.count("wire_renewal_receipts"));
    assertEquals(2, p.count("invoices"));
    assertEquals(0, runRenewal(worker).block(WAIT));
  }

  @Test
  void concurrentWireRenewalWorkersUseOneInvoiceAndStableNotificationIdentity() {
    var end = activeBankPeriod();
    p.f.f.time.set(end.minus(Duration.ofDays(6)));
    var notices = new ConcurrentHashMap<UUID, UUID>();
    var arrivals = new AtomicInteger();
    var ready = Sinks.<Void>one();
    var worker =
        new WireRenewals(
            p.f.f.store,
            p.f.invoices,
            () -> Mono.just(new WirePolicy.Snapshot(true, 86400, Instant.MAX)),
            tenant -> Mono.just(p.root.get()),
            (tenant, notice) -> {
              var inbox = notices.computeIfAbsent(notice, k -> UUID.randomUUID());
              if (arrivals.incrementAndGet() == 2) ready.tryEmitEmpty();
              return ready.asMono().thenReturn(
                  NotificationAdmission.newBuilder()
                      .setEventId(notice.toString())
                      .setInboxCreated(1)
                      .setDeliveryRequestsCreated(1)
                      .setMandatoryInboxId(inbox.toString())
                      .setInboxCreatedAt(p.f.f.time.get().toString())
                      .build());
            },
            p.f.f.clock,
            Duration.ofDays(7),
            Duration.ofDays(7));
    assertThrows(
        DomainException.class,
        () ->
            p.f.f.asWorker(A, "issueRenewalInvoice", "billing-service", worker.run(A)).block(WAIT));
    var written =
        Flux.range(0, 5)
            .flatMap(k -> runRenewal(worker).subscribeOn(Schedulers.parallel()))
            .reduce(0, Integer::sum)
            .block(WAIT);
    assertTrue(arrivals.get() >= 2);
    assertEquals(1, written);
    assertEquals(2, p.count("invoices"));
    assertEquals(1, p.count("wire_renewal_notices"));
    assertEquals(1, p.count("wire_renewal_receipts"));
    assertEquals(1, notices.size());
    assertEquals(1, p.count("subscription_periods"));
  }
}
