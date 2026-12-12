package ru.taska.billing;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import static ru.taska.api.b2b.v1.OccurrencePrecision.*;
import static ru.taska.api.b2b.v1.WireReconciliationResult.OutcomeValue.*;
import static ru.taska.billing.SubscriptionIntegrationTest.*;

import java.time.*;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.*;
import org.springframework.transaction.reactive.TransactionalOperator;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;
import ru.taska.api.b2b.v1.*;
import ru.taska.billing.FinancialLedgerDependencies.*;
import ru.taska.exception.DomainException;
import ru.taska.security.tenant.*;

@Testcontainers
@Timeout(90)
class WireReceiptIntegrationTest {
  @Container static final PostgreSQLContainer<?> database = SubscriptionIntegrationTest.pg;
  final PaymentSettlementIntegrationTest p = new PaymentSettlementIntegrationTest();
  final AtomicBoolean admin = new AtomicBoolean(true);
  final AtomicBoolean mfa = new AtomicBoolean(true);
  WireReceipts wires;
  SubscriptionRefunds refunds;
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
    p.prepare(method);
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
            excess);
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
    var command = confirmation(fact);
    command
        .getPayloadBuilder()
        .setEvidenceId(evidence.getEvidenceId())
        .setEvidenceReference(evidence.getEvidenceRef());
    assertEquals(OUTCOME_PAID, confirm(command.build()).block(WAIT).getOutcome());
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
    assertEquals(OUTCOME_LATE_INITIAL_REFUND_AND_REINVOICE, confirm(fact).getOutcome());
    assertEquals("RETURN_REQUIRED", p.column("settlement_cases", "state"));
    assertEquals(1, p.count("payment_facts"));
    assertEquals(0, p.count("payment_allocations"));
    assertEquals(0, p.deliveries.get());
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
    assertEquals(0, p.count("payment_allocations"));
  }
}
