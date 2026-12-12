package ru.taska.billing;

import static org.junit.jupiter.api.Assertions.*;
import static ru.taska.api.b2b.v1.ManageSettlementCaseRequest.Action.*;
import static ru.taska.billing.SubscriptionIntegrationTest.*;
import static ru.taska.billing.WireReturnCalendarTest.*;

import java.time.*;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.*;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;
import ru.taska.api.b2b.v1.*;
import ru.taska.billing.FinancialLedgerDependencies.*;
import ru.taska.exception.DomainException;
import ru.taska.security.tenant.RegistryTestContext;

@Testcontainers
@Timeout(90)
class SettlementCasesIntegrationTest {
  @Container static final PostgreSQLContainer<?> database = SubscriptionIntegrationTest.pg;
  final PaymentSettlementIntegrationTest p = new PaymentSettlementIntegrationTest();
  final Map<UUID, Movement> proofs = new ConcurrentHashMap<>();
  FinancialLedger ledger;
  SettlementCases cases;

  @BeforeAll
  static void setup() throws Exception {
    SubscriptionIntegrationTest.setup();
  }

  @AfterAll
  static void close() {
    SubscriptionIntegrationTest.close();
  }

  @BeforeEach
  void reset() {
    prepare(Method.WIRE);
  }

  @AfterEach
  void clean() {
    p.cleanScope();
  }

  void prepare(Method method) {
    p.prepare(method);
    ledger =
        new FinancialLedger(
            p.f.f.transactions,
            p.f.f.readers,
            (db, t, id) -> Mono.justOrEmpty(proofs.get(id)),
            (db, t, i, ids) -> Mono.empty(),
            p.f.f.clock);
    cases = service(calendar());
  }

  SettlementCases service(WireReturnCalendar calendar) {
    return new SettlementCases(
        p.f.f.store, p.settlement, ledger, t -> Mono.just(p.root.get()), calendar, p.f.f.clock);
  }

  TrustedTenantContext admin(UUID actor, String action) {
    var human = p.f.f.human(actor, A, action);
    return human.toBuilder()
        .clearMembershipGeneration()
        .setCredentialKind(CredentialKind.CREDENTIAL_KIND_WEB_GLOBAL)
        .setCredentialId(human.getSessionId())
        .setAdministrativeLevel(AdminGrant.LevelValue.LEVEL_MODIFY)
        .setAdministrativeScope(
            AdminScope.newBuilder()
                .setKind(AdminScope.KindValue.KIND_TENANT_SET)
                .addTenantIds(A.toString()))
        .addScopes("write")
        .build();
  }

  List<SettlementCaseView> list(boolean breaches) {
    return RegistryTestContext.withClaims(
            admin(ADMIN, "listSettlementCases"),
            cases.list(
                ListSettlementCasesRequest.newBuilder()
                    .setTenantId(A.toString())
                    .setBreachesOnly(breaches)
                    .build()))
        .block(WAIT)
        .getItemsList();
  }

  SettlementCaseView first() {
    return list(false).getFirst();
  }

  ManageSettlementCaseRequest.Builder cmd(
      SettlementCaseView view, ManageSettlementCaseRequest.Action action) {
    return ManageSettlementCaseRequest.newBuilder()
        .setTenantId(A.toString())
        .setCaseId(view.getCaseId())
        .setOperationId(UUID.randomUUID().toString())
        .setExpectedVersion(view.getVersion())
        .setAction(action);
  }

  ManageSettlementCaseRequest.Builder evidence(
      SettlementCaseView view, ManageSettlementCaseRequest.Action action) {
    return cmd(view, action)
        .setEvidenceId(UUID.randomUUID().toString())
        .setEvidenceSha256("cd".repeat(32));
  }

  Mono<SettlementCaseView> as(UUID actor, ManageSettlementCaseRequest q) {
    return RegistryTestContext.withClaims(admin(actor, "manageSettlementCase"), cases.manage(q));
  }

  SettlementCaseView run(ManageSettlementCaseRequest.Builder q) {
    return as(ADMIN, q.build()).block(WAIT);
  }

  SettlementCaseView claim() {
    return run(cmd(first(), CLAIM));
  }

  SettlementCaseView verify(SettlementCaseView v) {
    return run(
        evidence(v, VERIFY_INVOICE)
            .setInvoiceId(p.invoice.toString())
            .setReceivedAt(NOW.toString())
            .setPayerReferenceSha256(hash("opaque-payer")));
  }

  ManageSettlementCaseRequest.Builder reserve(SettlementCaseView v) {
    return evidence(v, REQUEST_RETURN).setPayerReferenceSha256(hash("opaque-payer"));
  }

  FinancialLedger.Fact movement(Movement m) {
    UUID id = UUID.randomUUID();
    proofs.put(id, m);
    return RegistryTestContext.withClaims(
            p.f.f.worker(A, "recordFinancialFact", "billing-service").toBuilder()
                .addScopes("ledger:write")
                .build(),
            ledger.record(A, id, id.toString()))
        .block(WAIT);
  }

  FinancialLedger.Fact outgoing(
      UUID payment, UUID allocation, Kind kind, long amount, String ref, Method method) {
    var m = p.movement(amount, ref, method, p.f.f.time.get(), p.f.f.time.get());
    return movement(
        new Movement(
            A,
            m.source(),
            kind,
            payment,
            allocation,
            amount,
            m.currency(),
            m.occurrence(),
            m.observedAt(),
            m.confirmedAt(),
            m.confirmedBy(),
            m.payerRef(),
            m.evidenceRef(),
            m.evidenceDigest()));
  }

  String latest() {
    return operator
        .sql(
            "SELECT coverage_state FROM taska.entitlement_snapshots WHERE tenant_id='"
                + A
                + "' ORDER BY version DESC LIMIT 1")
        .map((r, m) -> r.get("coverage_state", String.class))
        .one()
        .block(WAIT);
  }

  @Test
  void excessRetainsOriginalAssessmentAndCoverageReturningOnlyTheRest() {
    var id = p.proof(p.movement(2500, "incoming", Method.WIRE, NOW, NOW));
    var review = p.apply(id).block(WAIT);
    p.review(review, "FULL_PAYMENT_REQUIRED");
    var verified = verify(claim());
    var apply = cmd(verified, APPLY_INVOICE);
    var applied = run(apply);
    assertEquals(applied, run(apply));
    assertEquals(1, p.deliveries.get());
    assertEquals(review, p.apply(id).block(WAIT));
    assertEquals(2, p.count("payment_settlements"));
    assertEquals("RETURN_REQUIRED", applied.getState());
    assertEquals(500, applied.getUnallocatedMinor());
    assertEquals("2000", p.column("payment_allocations", "amount_minor"));
    var until = p.instantColumn("ends_at");
    var reserved = run(reserve(applied));
    assertEquals(500, reserved.getRefund().getPrincipalMinor());
    assertEquals("TASKA", reserved.getRefund().getFeeBearer());
    var approved = run(cmd(reserved, APPROVE_RETURN));
    var sent = run(cmd(approved, RECORD_SUBMISSION).setSubmissionReferenceSha256(hash("outgoing")));
    assertEquals("SUBMITTED", sent.getRefund().getState());
    assertEquals("", sent.getRefund().getConfirmedAt());
    assertThrows(
        DomainException.class,
        () -> run(cmd(sent, RECONCILE).setOutgoingFactId(review.getFinancialFactId())));
    var payment = UUID.fromString(review.getFinancialFactId());
    assertThrows(
        RuntimeException.class,
        () -> outgoing(payment, null, Kind.REFUND, 500, "other", Method.WIRE));
    assertEquals(1, p.count("payment_facts"));
    var fact = outgoing(payment, null, Kind.REFUND, 500, "outgoing", Method.WIRE);
    var ack = cmd(sent, RECONCILE).setOutgoingFactId(fact.id().toString());
    var done = run(ack);
    assertEquals("RETURN_CONFIRMED", done.getOutcome());
    assertEquals(0, done.getUnallocatedMinor());
    assertEquals(done, run(ack));
    assertEquals(2, p.count("payment_facts"));
    assertEquals("GRANTED", p.column("subscription_periods", "status"));
    assertEquals(until, p.instantColumn("ends_at"));
    assertTrue(list(false).isEmpty());
  }

  @Test
  void afterPartialDeadlineFreezeSlaAndKeepBreachesVisibleAfterLateSubmission() {
    p.apply(p.proof(p.movement(1200, "partial", Method.WIRE, NOW, NOW))).block(WAIT);
    var v = claim();
    assertEquals("PARTIAL", v.getKind());
    assertThrows(DomainException.class, () -> run(reserve(v)));
    p.f.f.time.set(NOW.plus(Duration.ofDays(12)));
    var command = reserve(v);
    cases = service(new WireReturnCalendar("", ""));
    assertEquals(
        "POLICY_NOT_CONFIGURED",
        assertThrows(DomainException.class, () -> run(command)).getMessage());
    assertEquals(1, p.count("payment_facts"));
    assertEquals(0, p.count("refunds"));
    cases = service(calendar());
    var reserved = run(command);
    assertEquals(1200, reserved.getRefund().getPrincipalMinor());
    var sla = reserved.getRefund();
    assertEquals(sla.getDecisionDueAt(), sla.getSendDueAt());
    assertEquals(p.f.f.time.get().toString(), sla.getEvidenceCompletedAt());
    assertFalse(sla.getBreached());
    assertTrue(list(true).isEmpty());
    cases = service(new WireReturnCalendar("", ""));
    p.f.f.time.set(Instant.parse(sla.getSendDueAt()).plusSeconds(10));
    assertEquals(reserved, run(command));
    var reassigned = as(OWNER_B, cmd(reserved, CLAIM).build()).block(WAIT);
    assertEquals(sla.getSlaSnapshotHash(), reassigned.getRefund().getSlaSnapshotHash());
    assertEquals(1, list(true).size());
    assertThrows(DomainException.class, () -> run(cmd(reassigned, APPROVE_RETURN)));
    var approved = as(OWNER_B, cmd(reassigned, APPROVE_RETURN).build()).block(WAIT);
    var sent =
        as(
                OWNER_B,
                cmd(approved, RECORD_SUBMISSION).setSubmissionReferenceSha256(hash("late")).build())
            .block(WAIT);
    assertTrue(sent.getRefund().getBreached());
    assertEquals(sla.getSendDueAt(), sent.getRefund().getSendDueAt());
    assertEquals(0, p.count("subscription_periods"));
  }

  @Test
  void unresolvedPayerAndDayOnlyTimeDoNotPermitActivation() {
    var m = p.movement(2000, "unmatched", Method.WIRE, NOW, NOW);
    movement(
        new Movement(
            A,
            m.source(),
            Kind.PAYMENT,
            null,
            null,
            2000,
            m.currency(),
            new Occurrence(Precision.DAY, null, NOW.minusSeconds(1), NOW.plus(Duration.ofDays(3))),
            NOW,
            NOW,
            ADMIN,
            m.payerRef(),
            m.evidenceRef(),
            m.evidenceDigest()));
    var v = claim();
    assertEquals("WAITING_EVIDENCE", v.getState());
    assertEquals("DAY", v.getTimePrecision());
    assertThrows(DomainException.class, () -> run(cmd(v, APPLY_INVOICE)));
    assertThrows(
        DomainException.class,
        () ->
            run(
                evidence(v, VERIFY_INVOICE)
                    .setInvoiceId(p.invoice.toString())
                    .setReceivedAt(NOW.toString())
                    .setPayerReferenceSha256(hash("other"))));
    assertThrows(
        DomainException.class,
        () ->
            run(
                evidence(v, VERIFY_INVOICE)
                    .setInvoiceId(p.invoice.toString())
                    .setReceivedAt(NOW.minusSeconds(2).toString())
                    .setPayerReferenceSha256(hash("opaque-payer"))));
    assertEquals(0, p.count("payment_allocations"));
    assertEquals(0, p.deliveries.get());
    assertEquals("RESOLVED", run(cmd(verify(v), APPLY_INVOICE)).getState());
    assertEquals("DAY", p.column("payment_facts", "occurred_precision"));
    assertEquals(1, p.count("payment_facts"));
  }

  @Test
  void assignmentChecksAdminTenantIdempotencyAndVersionUnderContention() {
    p.apply(p.proof(p.movement(2500, "incoming", Method.WIRE, NOW, NOW))).block(WAIT);
    var v = first();
    var q = cmd(v, CLAIM).build();
    assertThrows(
        DomainException.class,
        () ->
            RegistryTestContext.withClaims(
                    p.f.f.human(OWNER_A, A, "manageSettlementCase"), cases.manage(q))
                .block(WAIT));
    assertThrows(
        DomainException.class,
        () -> as(ADMIN, q.toBuilder().setTenantId(B.toString()).build()).block(WAIT));
    var results =
        Flux.range(0, 6)
            .flatMap(n -> as(ADMIN, q).subscribeOn(Schedulers.parallel()))
            .collectList()
            .block(WAIT);
    assertEquals(1, new HashSet<>(results).size());
    assertEquals(1, p.count("settlement_case_commands"));
    assertThrows(DomainException.class, () -> as(OWNER_B, q).block(WAIT));
    assertThrows(DomainException.class, () -> run(cmd(v, CLAIM)));
    assertThrows(DomainException.class, () -> run(q.toBuilder().setAction(APPLY_INVOICE)));
    assertEquals(1, p.count("settlement_case_commands"));
    assertEquals(0, p.count("payment_allocations"));
  }

  @Test
  void partialChargebackRequiresFinalEvidenceAndRevokesOnlyOnce() {
    prepare(Method.PSP);
    UUID payment = UUID.fromString(p.paid().getFinancialFactId());
    UUID allocation = UUID.fromString(p.column("payment_allocations", "id"));
    var debit = outgoing(payment, allocation, Kind.CHARGEBACK, 400, "partial", Method.PSP);
    var v = claim();
    assertEquals(debit.id().toString(), v.getSourceFactId());
    assertEquals("NEEDS_REVIEW", v.getDisputeState());
    assertEquals("GRANTED", p.column("subscription_periods", "status"));
    assertEquals("DISPUTED", latest());
    assertThrows(DomainException.class, () -> run(cmd(v, CONFIRM_FINAL_LOSS)));
    var finalProof = evidence(v, CONFIRM_FINAL_LOSS);
    var done = run(finalProof);
    assertEquals(done, run(finalProof));
    assertEquals("LOST_PARTIAL_COVERAGE_REVOKED", done.getOutcome());
    assertEquals("LOST", done.getDisputeState());
    assertEquals("REVOKED", p.column("subscription_periods", "status"));
    assertEquals("DISABLED", p.column("subscriptions", "autopay_state"));
    assertEquals("REVOKED", latest());
    assertEquals(2, p.count("payment_facts"));
    assertEquals(0, p.count("refunds"));
    assertEquals(1, p.count("payment_allocations"));
  }

  @Test
  void reversalBeforeDecisionWinsWithoutRegrantOrExtraDebit() {
    prepare(Method.PSP);
    UUID payment = UUID.fromString(p.paid().getFinancialFactId());
    UUID allocation = UUID.fromString(p.column("payment_allocations", "id"));
    var debit = outgoing(payment, allocation, Kind.CHARGEBACK, 400, "partial", Method.PSP);
    var v = claim();
    outgoing(debit.id(), allocation, Kind.CHARGEBACK_REVERSAL, 400, "restored", Method.PSP);
    assertThrows(DomainException.class, () -> run(evidence(v, CONFIRM_FINAL_LOSS)));
    assertEquals("GRANTED", p.column("subscription_periods", "status"));
    assertEquals("PAID", latest());
    assertEquals("WON", p.column("settlement_cases", "dispute_state"));
    assertEquals(1, p.count("subscription_periods"));
  }

  private RequestContext wire(String action) {
    Instant now = Instant.now();
    return RequestContext.newBuilder()
        .setHeader(
            ru.taska.api.common.v1.Header.newBuilder().setRequestId(UUID.randomUUID().toString()))
        .setContext(
            admin(ADMIN, action).toBuilder()
                .setIssuedAt(now.toString())
                .setExpiresAt(now.plusSeconds(30).toString())
                .setAssertionId(UUID.randomUUID().toString())
                .setContextVersion(1))
        .build();
  }

  @Test
  void signedOperatorRpcBindsBodyConsumesMutationOnceAndRechecksAccess(
      @org.junit.jupiter.api.io.TempDir java.nio.file.Path certs) throws Exception {
    p.apply(p.proof(p.movement(2500, "incoming", Method.WIRE, NOW, NOW))).block(WAIT);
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
                io.grpc.ServerInterceptors.intercept(new SettlementCasesGrpc(cases), interceptor))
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
          SettlementCasesServiceGrpc.newBlockingStub(channel)
              .withDeadlineAfter(10, TimeUnit.SECONDS);
      var list =
          ListSettlementCasesRequest.newBuilder()
              .setTenantId(A.toString())
              .setContext(wire("listSettlementCases"))
              .build();
      assertEquals(
          io.grpc.Status.Code.UNAUTHENTICATED,
          assertThrows(io.grpc.StatusRuntimeException.class, () -> stub.listSettlementCases(list))
              .getStatus()
              .getCode());
      var reader =
          stub.withInterceptors(
              io.grpc.stub.MetadataUtils.newAttachHeadersInterceptor(
                  BillingCatalogIntegrationTest.signed(
                      sender,
                      list,
                      new ru.taska.security.tenant.RpcContextSecurity.Policy(true, false),
                      SettlementCasesServiceGrpc.getListSettlementCasesMethod()
                          .getFullMethodName())));
      var v = reader.listSettlementCases(list).getItems(0);
      var request = cmd(v, CLAIM).setContext(wire("manageSettlementCase")).build();
      var writer =
          stub.withInterceptors(
              io.grpc.stub.MetadataUtils.newAttachHeadersInterceptor(
                  BillingCatalogIntegrationTest.signed(
                      sender,
                      request,
                      new ru.taska.security.tenant.RpcContextSecurity.Policy(true, true),
                      SettlementCasesServiceGrpc.getManageSettlementCaseMethod()
                          .getFullMethodName())));
      assertEquals(ADMIN.toString(), writer.manageSettlementCase(request).getAssignedTo());
      assertEquals(
          io.grpc.Status.Code.UNAUTHENTICATED,
          assertThrows(
                  io.grpc.StatusRuntimeException.class, () -> writer.manageSettlementCase(request))
              .getStatus()
              .getCode());
      assertThrows(
          io.grpc.StatusRuntimeException.class,
          () -> reader.listSettlementCases(list.toBuilder().setTenantId(B.toString()).build()));
      online.set(false);
      assertThrows(io.grpc.StatusRuntimeException.class, () -> reader.listSettlementCases(list));
      assertEquals(1, p.count("settlement_case_commands"));
    } finally {
      channel.shutdownNow().awaitTermination(10, TimeUnit.SECONDS);
      server.shutdownNow().awaitTermination(10, TimeUnit.SECONDS);
    }
  }

  @Test
  void competingEvidenceOnlyOneDecisionAndNoDoubleAllocation() {
    var proof = p.proof(p.movement(2500, "wire", Method.WIRE, NOW, NOW));
    p.apply(proof).block(WAIT);
    var v = verify(claim());
    var competing = p.proof(p.movement(2000, "second", Method.WIRE, NOW, NOW));
    var results =
        Flux.merge(
                as(ADMIN, cmd(v, APPLY_INVOICE).build())
                    .map(x -> "APPLIED")
                    .onErrorReturn(DomainException.class, "REVIEW")
                    .subscribeOn(Schedulers.parallel()),
                p.apply(competing)
                    .map(
                        x ->
                            x.getOutcome() == PaymentSettlementResult.Outcome.OUTCOME_APPLIED
                                ? "APPLIED"
                                : "REVIEW")
                    .subscribeOn(Schedulers.parallel()))
            .collectList()
            .block(WAIT);
    assertEquals(List.of("APPLIED", "REVIEW"), results.stream().sorted().toList());
    assertEquals(1, p.count("payment_allocations"));
    assertEquals(1, p.count("subscription_periods"));
    assertEquals(2, p.count("payment_facts"));
    assertEquals(1, p.deliveries.get());
  }

  @Test
  void staleDebitDoesNotRevokeAnotherPeriod() {
    prepare(Method.PSP);
    var payment = UUID.fromString(p.paid().getFinancialFactId());
    var allocation = UUID.fromString(p.column("payment_allocations", "id"));
    var end = p.instantColumn("ends_at");
    p.f.f.time.set(end.plusSeconds(5));
    outgoing(payment, allocation, Kind.CHARGEBACK, 400, "expired", Method.PSP);
    var claim = claim();
    run(evidence(claim, CONFIRM_FINAL_LOSS));
    assertEquals("GRANTED", p.column("subscription_periods", "status"));
    assertEquals(0, p.count("refunds"));
  }

  @Test
  void severalDebitsRequireOrderedSingleFactReconciliationEvenForEqualAmounts() {
    var payment = movement(p.movement(1200, "unmatched", Method.WIRE, NOW, NOW));
    var approved = run(cmd(run(reserve(claim())), APPROVE_RETURN));
    var firstDebit = outgoing(payment.id(), null, Kind.CHARGEBACK, 400, "first", Method.WIRE);
    var second = outgoing(payment.id(), null, Kind.CHARGEBACK, 400, "second", Method.WIRE);
    assertThrows(DomainException.class,
        () -> run(cmd(approved, RECONCILE).setOutgoingFactId(second.id().toString())));
    assertThrows(org.springframework.dao.DataIntegrityViolationException.class,
        () -> sql("UPDATE taska.refunds SET offset_minor=800,adjustment_fact_id='"
            + firstDebit.id() + "' WHERE tenant_id='" + A + "'"));
    var reconcile = cmd(approved, RECONCILE).setOutgoingFactId(firstDebit.id().toString());
    var adjusted = run(reconcile);
    assertEquals(800, adjusted.getRefund().getPrincipalMinor());
    assertEquals(400, adjusted.getUnallocatedMinor());
    assertThrows(DomainException.class,
        () -> run(cmd(adjusted, RECORD_SUBMISSION).setSubmissionReferenceSha256(hash("early"))));
    assertThrows(DomainException.class,
        () -> run(cmd(adjusted, RECONCILE).setOutgoingFactId(firstDebit.id().toString())));
    var next = run(cmd(adjusted, RECONCILE).setOutgoingFactId(second.id().toString()));
    assertEquals(400, next.getRefund().getPrincipalMinor());
    assertEquals(adjusted, run(reconcile));
    var third = outgoing(payment.id(), null, Kind.CHARGEBACK, 400, "third", Method.WIRE);
    assertThrows(DomainException.class,
        () -> run(cmd(next, RECONCILE).setOutgoingFactId(firstDebit.id().toString())));
    var closed = run(cmd(next, RECONCILE).setOutgoingFactId(third.id().toString()));
    assertEquals("EXTERNAL_DEBIT", closed.getOutcome());
    assertEquals(0, closed.getRefund().getPrincipalMinor());
    assertEquals(4, p.count("payment_facts"));
  }

  @Test
  void debitSmallerThanFreeBalanceOnlyOffsetsItsOwnAmount() {
    var payment = movement(p.movement(1200, "unmatched", Method.WIRE, NOW, NOW));
    var reserved = run(reserve(claim()));
    var debit = outgoing(payment.id(), null, Kind.CHARGEBACK, 300, "partial", Method.WIRE);
    var next = outgoing(payment.id(), null, Kind.CHARGEBACK, 150, "next", Method.WIRE);
    var after = run(cmd(reserved, RECONCILE).setOutgoingFactId(debit.id().toString()));
    assertEquals(750, after.getUnallocatedMinor());
    assertEquals(900, after.getRefund().getPrincipalMinor());
    assertEquals("300", p.column("refunds", "offset_minor"));
    var complete = run(cmd(after, RECONCILE).setOutgoingFactId(next.id().toString()));
    assertEquals(750, complete.getRefund().getPrincipalMinor());
    assertEquals("450", p.column("refunds", "offset_minor"));
  }

  @Test
  void maximumPrincipalAndStaleDebitDoNotOverflowBalanceCheck() {
    var payment = movement(p.movement(Long.MAX_VALUE, "largest", Method.WIRE, NOW, NOW));
    var reserved = run(reserve(claim()));
    var debit = outgoing(payment.id(), null, Kind.CHARGEBACK, Long.MAX_VALUE - 1, "almost", Method.WIRE);
    var next = run(cmd(reserved, RECONCILE).setOutgoingFactId(debit.id().toString()));
    assertEquals(1, next.getRefund().getPrincipalMinor());
    var error = assertThrows(DomainException.class,
        () -> run(cmd(next, RECONCILE).setOutgoingFactId(debit.id().toString())));
    assertEquals("SETTLEMENT_CASE_CONFLICT", error.getMessage());
    assertEquals(next.getVersion(), first().getVersion());
    var last = outgoing(payment.id(), null, Kind.CHARGEBACK, 1, "final", Method.WIRE);
    var closed = run(cmd(next, RECONCILE).setOutgoingFactId(last.id().toString()));
    assertEquals("EXTERNAL_DEBIT", closed.getOutcome());
    assertEquals(Long.toString(Long.MAX_VALUE), p.column("refunds", "offset_minor"));
  }

  @Test
  void reversedDebitCannotStandInForNewDebitAtSamePosition() {
    var payment = movement(p.movement(1200, "unmatched", Method.WIRE, NOW, NOW));
    var reserved = run(reserve(claim()));
    var debit = outgoing(payment.id(), null, Kind.CHARGEBACK, 300, "reversed", Method.WIRE);
    outgoing(debit.id(), null, Kind.CHARGEBACK_REVERSAL, 300, "restore", Method.WIRE);
    var replacement = outgoing(payment.id(), null, Kind.CHARGEBACK, 300, "actual", Method.WIRE);
    assertThrows(DomainException.class,
        () -> run(cmd(reserved, RECONCILE).setOutgoingFactId(debit.id().toString())));
    assertEquals(reserved.getVersion(), first().getVersion());
    var result = run(cmd(reserved, RECONCILE).setOutgoingFactId(replacement.id().toString()));
    assertEquals(900, result.getRefund().getPrincipalMinor());
  }

  @Test
  void externalDebitAgainstApprovedIntentRequiresReconciliationBeforeSubmission() {
    var fact = movement(p.movement(1200, "unmatched", Method.WIRE, NOW, NOW));
    var r = run(reserve(claim()));
    var approved = run(cmd(r, APPROVE_RETURN));
    var debit = outgoing(fact.id(), null, Kind.CHARGEBACK, 400, "debit", Method.WIRE);
    assertThrows(
        DomainException.class,
        () -> run(cmd(approved, RECORD_SUBMISSION).setSubmissionReferenceSha256(hash("outgoing"))));
    var adjusted = run(cmd(approved, RECONCILE).setOutgoingFactId(debit.id().toString()));
    assertEquals(800, adjusted.getRefund().getPrincipalMinor());
    assertEquals(
        approved.getRefund().getSlaSnapshotHash(), adjusted.getRefund().getSlaSnapshotHash());
    var last = outgoing(fact.id(), null, Kind.CHARGEBACK, 800, "final", Method.WIRE);
    var closed = run(cmd(adjusted, RECONCILE).setOutgoingFactId(last.id().toString()));
    assertEquals("EXTERNAL_DEBIT", closed.getOutcome());
    assertEquals(0, closed.getUnallocatedMinor());
    assertEquals(3, p.count("payment_facts"));
    assertEquals(1, p.count("refunds"));
  }
}
