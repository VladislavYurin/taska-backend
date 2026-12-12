package ru.taska.billing;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;
import static ru.taska.api.b2b.v1.Refund.StateValue.*;
import static ru.taska.billing.SubscriptionIntegrationTest.*;

import java.time.*;
import java.util.*;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.*;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.billing.FinancialLedgerDependencies.Method;
import ru.taska.billing.commercial.CommercialDependencies.ConfigurationSource;
import ru.taska.billing.payment.PaymentProvider;
import ru.taska.billing.payment.PaymentProviderRegistry;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.security.tenant.RegistryTestContext;

@Testcontainers
@Timeout(90)
class SubscriptionRefundsIntegrationTest {
  @Container static final PostgreSQLContainer<?> database = SubscriptionIntegrationTest.pg;
  final PaymentSettlementIntegrationTest pay = new PaymentSettlementIntegrationTest();
  final PaymentProvider provider = mock(PaymentProvider.class);
  final AtomicReference<MerchantConfigurationSnapshot> config = new AtomicReference<>();
  SubscriptionRefunds refunds;
  FinancialLedger ledger;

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
    pay.cleanScope();
  }

  private void init(Method method) {
    pay.prepare(method);
    var f = pay.f.f;
    ledger =
        new FinancialLedger(
            f.transactions,
            f.readers,
            (db, t, e) -> Mono.empty(),
            (db, t, i, m) -> Mono.empty(),
            f.clock);
    var merchant = new PaymentProvider.Merchant("test-account", PaymentProvider.Environment.TEST);
    var registry =
        new PaymentProviderRegistry(
            Map.of(
                new PaymentProviderRegistry.Identity("TEST_PSP", merchant),
                new PaymentProviderRegistry.Registration(provider, Set.of("v1"))));
    var calendar =
        new ConfigurationSource() {
          public Mono<MerchantConfigurationSnapshot> current() {
            return Mono.justOrEmpty(config.get());
          }

          public Mono<MerchantConfigurationSnapshot> version(String v) {
            return current();
          }
        };
    refunds =
        new SubscriptionRefunds(
            f.transactions,
            f.readers,
            ledger,
            f.store,
            calendar,
            registry,
            new PeriodCursor(Base64.getEncoder().encodeToString(new byte[32]), f.clock),
            f.clock,
            null);
    if (method == Method.WIRE) {
      splitWireInvoice();
      return;
    }
    var applied = pay.apply(pay.proof(pay.movement(2000, "paid", method, NOW, NOW))).block(WAIT);
    assertEquals(PaymentSettlementResult.Outcome.OUTCOME_APPLIED, applied.getOutcome());
  }

  private void splitWireInvoice() {
    var fixture = pay.f.f;
    var operation = UUID.randomUUID();
    var work =
        fixture.transactions.execute(
            db ->
                reactor.core.publisher.Flux.just(1200L, 800L)
                    .concatMap(
                        amount ->
                            ledger
                                .recordConfirmed(
                                    db,
                                    A,
                                    pay.movement(amount, "wire-" + amount, Method.WIRE, NOW, NOW))
                                .flatMap(
                                    fact -> ledger.matchConfirmed(db, A, fact.id(), pay.invoice))
                                .flatMap(
                                    match ->
                                        ledger
                                            .allocateConfirmed(db, A, match)
                                            .thenReturn(match.paymentId())))
                    .collectList()
                    .flatMap(
                        ids -> {
                          var period =
                              new SubscriptionDependencies.CoverageEvidence(
                                  A,
                                  pay.invoice,
                                  ids.getFirst(),
                                  PAID,
                                  operation,
                                  NOW,
                                  SubscriptionCalendar.initial(NOW).endsAt(),
                                  31,
                                  NOW.atOffset(ZoneOffset.UTC).toLocalTime(),
                                  NOW,
                                  SubscriptionDependencies.PaymentSource.WIRE,
                                  List.of());
                          return fixture
                              .store
                              .grantConfirmed(db, A, period)
                              .then(
                                  db.sql(
                                          """
                                          INSERT INTO taska.payment_settlements(id,tenant_id,invoice_id,financial_fact_id,coverage_id,occurred_at,
                                          invoice_deadline,plan_version_id,outcome,reason_code,response)
                                          SELECT gen_random_uuid(),tenant_id,id,:fact,:period,issued_at,payable_until,plan_version_id,
                                            'APPLIED','WIRE_SPLIT','fixture' FROM taska.invoices WHERE tenant_id=:t AND id=:i
                                          """)
                                      .bind("fact", ids.getFirst())
                                      .bind("period", operation)
                                      .bind("t", A)
                                      .bind("i", pay.invoice)
                                      .then())
                              .then(
                                  db.sql(
                                          "UPDATE taska.invoices SET state='PAID' WHERE"
                                              + " tenant_id=:t AND id=:i")
                                      .bind("t", A)
                                      .bind("i", pay.invoice)
                                      .then())
                              .thenReturn(true);
                        }));
    assertTrue(RegistryTestContext.withClaims(pay.worker(), work).block(WAIT));
  }

  @Test
  void priorChargebackPreventsSubmissionWithoutChangingApprovedRefund() {
    init(Method.PSP);
    var first = create(request()).block(WAIT);
    var approved = admin("decideRefund", refunds.decideRefund(decision(first, 1)));
    UUID allocation =
        operator
            .sql("SELECT id FROM taska.payment_allocations WHERE tenant_id=:t")
            .bind("t", A)
            .map((row, meta) -> row.get("id", UUID.class))
            .one()
            .block(WAIT);
    var adjustment =
        new FinancialLedgerDependencies.Movement(
            A,
            new FinancialLedgerDependencies.Source(
                "TEST_PSP",
                "test-account",
                FinancialLedgerDependencies.Environment.SANDBOX,
                "chargeback",
                Method.PSP),
            FinancialLedgerDependencies.Kind.CHARGEBACK,
            UUID.fromString(first.getPaymentId()),
            allocation,
            100,
            FinancialLedgerDependencies.Currency.EUR,
            new FinancialLedgerDependencies.Occurrence(
                FinancialLedgerDependencies.Precision.EXACT, NOW, null, null),
            NOW,
            NOW,
            null,
            null,
            "external-proof",
            "ab".repeat(32));
    RegistryTestContext.withClaims(
            pay.worker(),
            pay.f.f.transactions.execute(db -> ledger.recordConfirmed(db, A, adjustment)))
        .block(WAIT);
    assertThrows(DomainException.class, () -> submit(approved));
    assertEquals(approved, get(first));
    verifyNoInteractions(provider);
  }

  private <T> T admin(String action, Mono<T> work) {
    var session = UUID.randomUUID().toString();
    var claims =
        pay.f.human(action).toBuilder()
            .setActorUserId(ADMIN.toString())
            .setCredentialKind(CredentialKind.CREDENTIAL_KIND_WEB_GLOBAL)
            .setCredentialId(session)
            .setSessionId(session)
            .clearMembershipGeneration()
            .setAdministrativeLevel(AdminGrant.LevelValue.LEVEL_MODIFY)
            .setAdministrativeScope(
                AdminScope.newBuilder()
                    .setKind(AdminScope.KindValue.KIND_TENANT_SET)
                    .addTenantIds(A.toString()))
            .build();
    return RegistryTestContext.withClaims(claims, work).block(WAIT);
  }

  private MutationOptions key(String version) {
    var m = MutationOptions.newBuilder().setIdempotencyKey(UUID.randomUUID().toString());
    if (!version.isEmpty()) m.setExpectedVersion(version);
    return m.build();
  }

  private RequestFullSubscriptionRefundRpcRequest request() {
    return RequestFullSubscriptionRefundRpcRequest.newBuilder()
        .setTenantId(A.toString())
        .setMutation(key(""))
        .setPayload(
            RefundRequest.newBuilder()
                .setInvoiceId(pay.invoice.toString())
                .setConfirmed(true)
                .setReason("Service outage")
                .setReasonCodeValue(2))
        .build();
  }

  private Mono<Refund> create(RequestFullSubscriptionRefundRpcRequest r) {
    return pay.f.as("requestFullSubscriptionRefund", refunds.requestFullSubscriptionRefund(r));
  }

  private Refund get(Refund r) {
    return pay.f
        .as(
            "getRefund",
            refunds.getRefund(
                GetRefundRpcRequest.newBuilder()
                    .setTenantId(A.toString())
                    .setRefundId(r.getId())
                    .build()))
        .block(WAIT);
  }

  private DecideRefundRpcRequest decision(Refund r, int decision) {
    var p =
        RefundDecisionRequest.newBuilder()
            .setReason("Checked")
            .setDecisionValue(decision)
            .setConfirmed(true);
    if (decision == 3) p.setEvidenceReference("owned-evidence");
    return DecideRefundRpcRequest.newBuilder()
        .setTenantId(A.toString())
        .setRefundId(r.getId())
        .setMutation(key(r.getVersion()))
        .setPayload(p)
        .build();
  }

  private Refund submit(Refund r) {
    return admin(
        "submitRefund",
        refunds.submitRefund(
            SubmitRefundRpcRequest.newBuilder()
                .setTenantId(A.toString())
                .setRefundId(r.getId())
                .setMutation(key(r.getVersion()))
                .setPayload(
                    RefundSubmissionRequest.newBuilder()
                        .setConfirmed(true)
                        .setExternalReference("return-id")
                        .setEvidenceReference("send-proof"))
                .build()));
  }

  private ConfirmRefundRpcRequest confirmation(Refund r) {
    return ConfirmRefundRpcRequest.newBuilder()
        .setTenantId(A.toString())
        .setRefundId(r.getId())
        .setMutation(key(r.getVersion()))
        .setPayload(
            RefundConfirmationRequest.newBuilder()
                .setConfirmed(true)
                .setConfirmedAt(pay.f.f.clock.instant().toString())
                .setExternalReference("return-id")
                .setEvidenceReference("received-proof"))
        .build();
  }

  @Test
  void ownerOnlyReceiptAndOperatorDecision() {
    init(Method.PSP);
    var req = request();
    pay.f.rejects(
        DomainStatus.PERMISSION_DENIED,
        "OWNER_REQUIRED",
        RegistryTestContext.withClaims(
            pay.f.human("requestFullSubscriptionRefund").toBuilder()
                .setActorUserId(OTHER.toString())
                .build(),
            refunds.requestFullSubscriptionRefund(req)));
    pay.f.rejects(
        DomainStatus.FAILED_PRECONDITION,
        "CONFIRMATION_REQUIRED",
        create(
            req.toBuilder().setPayload(req.getPayload().toBuilder().setConfirmed(false)).build()));
    var first = create(req).block(WAIT);
    assertEquals(STATE_REQUESTED, first.getState());
    assertEquals(first, create(req).block(WAIT));
    pay.f.rejects(
        DomainStatus.ALREADY_EXISTS,
        "IDEMPOTENCY_CONFLICT",
        create(
            req.toBuilder().setPayload(req.getPayload().toBuilder().setReason("Other")).build()));
    assertEquals(first, create(request()).block(WAIT));
    assertEquals(1, pay.count("invoice_refund_requests"));
    pay.f.rejects(
        DomainStatus.PERMISSION_DENIED,
        "SCOPE_DENIED",
        pay.f.as("decideRefund", refunds.decideRefund(decision(first, 2))));
    var rejected = admin("decideRefund", refunds.decideRefund(decision(first, 2)));
    assertEquals(STATE_REJECTED, rejected.getState());
    assertEquals(first, create(req).block(WAIT));
    assertEquals(rejected, get(first));
    var list =
        pay.f
            .as(
                "listRefunds",
                refunds.listRefunds(
                    ListRefundsRpcRequest.newBuilder()
                        .setTenantId(A.toString())
                        .setInvoiceId(pay.invoice.toString())
                        .build()))
            .block(WAIT);
    assertEquals(List.of(rejected), list.getItemsList());
    verifyNoInteractions(provider);
  }

  private void activeMandate() {
    var method = UUID.randomUUID();
    sql(
        """
        INSERT INTO taska.payment_methods(id,tenant_id,owner_id,provider,provider_customer_ref,provider_method_ref,status,created_at)
        VALUES('%1$s','%2$s','%3$s','TEST_PSP','customer','method','ACTIVE',now());
        INSERT INTO taska.autopay_mandates(id,tenant_id,owner_id,owner_version,payment_method_id,provider,merchant_account,
            provider_environment,merchant_profile_version,state,consent_version,created_subscription_version,consented_at,
            revocation_barrier,consent_terms_version,consent_text,configuration_version,consent_channel,consent_snapshot)
        VALUES(gen_random_uuid(),'%2$s','%3$s',1,'%1$s','TEST_PSP','test-account','TEST','v1','ACTIVE',1,1,now(),
            'owned','1','Consent','1','WEB','{}');
        UPDATE taska.subscriptions SET autopay_state='CONSENTED' WHERE tenant_id='%2$s';
        """
            .formatted(method, A, OWNER_A));
  }

  @Test
  void wireCalendarFrozenAndOnlyConfirmationRevokesPaidPeriod() {
    init(Method.WIRE);
    activeMandate();
    var first = create(request()).block(WAIT);
    assertTrue(first.getAwaitingEvidence());
    assertEquals(RefundSlaSnapshot.FeeBearerValue.FEE_BEARER_TASKA, first.getFeeBearer());
    assertFalse(first.hasSendDueAt());
    var evidence = decision(first, 3);
    assertThrows(
        DomainException.class, () -> admin("decideRefund", refunds.decideRefund(evidence)));
    LocalDate start = LocalDate.parse("2026-01-01"), end = LocalDate.parse("2026-12-31");
    String digest = WireRefundCalendar.digest(start, end, Set.of(LocalDate.parse("2026-02-02")));
    sql(
        "INSERT INTO taska.wire_refund_calendars VALUES('test-v1','SANDBOX','"
            + digest
            + "','2026-01-01','2026-12-31',ARRAY['2026-02-02'::date]) ON CONFLICT DO NOTHING");
    var profile = CommercialFixtures.profile();
    config.set(
        MerchantConfigurationSnapshot.newBuilder()
            .setConfiguration(
                profile.toBuilder()
                    .setEnvironment(CommercialEnvironment.COMMERCIAL_ENVIRONMENT_SANDBOX)
                    .setBank(
                        profile.getBank().toBuilder()
                            .setCalendarDigest(digest)
                            .setFixtureCalendar(true)))
            .build());
    var ready = admin("decideRefund", refunds.decideRefund(evidence));
    assertEquals("2026-02-09T12:34:56Z", ready.getSendDueAt());
    assertEquals(ready.getSendDueAt(), ready.getDecisionDueAt());
    config.set(null);
    assertEquals(ready, admin("decideRefund", refunds.decideRefund(evidence)));
    pay.f.f.time.set(NOW.plus(Duration.ofDays(10)));
    assertTrue(get(ready).getOverdue());
    assertEquals(1, pay.count("overdue_wire_refunds"));
    var approved = admin("decideRefund", refunds.decideRefund(decision(ready, 1)));
    assertEquals(ready.getEvidenceCompletedAt(), approved.getEvidenceCompletedAt());
    var sent = submit(approved);
    assertEquals(STATE_SUBMITTING, sent.getState());
    assertEquals(2, pay.count("payment_facts"));
    assertEquals(2, sent.getPaymentIdsCount());
    assertEquals("2000", sent.getAmount().getAmountMinor());
    assertEquals("GRANTED", pay.column("subscription_periods", "status"));
    assertEquals("ACTIVE", pay.column("autopay_mandates", "state"));
    assertEquals(0, pay.count("overdue_wire_refunds"));
    var q = confirmation(sent);
    assertThrows(
        DomainException.class,
        () ->
            admin(
                "confirmRefund",
                refunds.confirmRefund(
                    q.toBuilder()
                        .setPayload(q.getPayload().toBuilder().setConfirmedAt(NOW.toString()))
                        .build())));
    assertEquals(sent, get(sent));
    var complete = admin("confirmRefund", refunds.confirmRefund(q));
    assertEquals(STATE_CONFIRMED, complete.getState());
    assertEquals(complete, admin("confirmRefund", refunds.confirmRefund(q)));
    assertEquals(4, pay.count("payment_facts"));
    assertEquals("REVOKED", pay.column("subscription_periods", "status"));
    assertFalse(pay.f.f.get(OWNER_A, A).hasPaidThrough());
    assertEquals("DISABLED", pay.column("subscriptions", "autopay_state"));
    assertEquals("REVOKED", pay.column("autopay_mandates", "state"));
    assertEquals(sent.getSubmittedAt(), complete.getSubmittedAt());
    assertEquals(approved.getDecidedAt(), complete.getDecidedAt());
    assertEquals(ready.getSendDueAt(), complete.getSendDueAt());
    verifyNoInteractions(provider);
  }

  @Test
  void oldPaymentDoesNotInvalidateAnIndependentOverlappingPeriodOrItsMandate() {
    init(Method.PSP);
    var f = pay.f.f;
    f.time.set(NOW.plusSeconds(3600));
    var other = f.proof(A, f.time.get(), Instant.parse("2026-02-28T13:34:56Z"));
    var current = f.grant(A, other, "second-payment").block(WAIT);
    activeMandate();
    var first = create(request()).block(WAIT);
    var approved = admin("decideRefund", refunds.decideRefund(decision(first, 1)));
    var result =
        new PaymentProvider.Refund(
            "return-id",
            "paid",
            new PaymentProvider.Money(2000, "EUR"),
            PaymentProvider.RefundState.SUCCEEDED,
            "refund-" + first.getId());
    when(provider.refund(any(), anyString(), any(), any(), anyString()))
        .thenReturn(Mono.just(result));
    when(provider.fetchRefund(any(), eq("paid"), eq("return-id"))).thenReturn(Mono.just(result));
    var sent = get(submit(approved));
    var complete = admin("confirmRefund", refunds.confirmRefund(confirmation(sent)));
    assertEquals(STATE_CONFIRMED, complete.getState());
    assertEquals(current.getCurrentPeriodId(), f.get(OWNER_A, A).getCurrentPeriodId());
    assertEquals("ACTIVE", pay.column("autopay_mandates", "state"));
    assertEquals("CONSENTED", pay.column("subscriptions", "autopay_state"));
  }

  @Test
  void rejectedProviderDispatchNeverRevokesCoverageAndRemainsObservable() {
    init(Method.PSP);
    var first = create(request()).block(WAIT);
    var approved = admin("decideRefund", refunds.decideRefund(decision(first, 1)));
    when(provider.refund(any(), anyString(), any(), any(), anyString()))
        .thenReturn(
            Mono.just(
                new PaymentProvider.Refund(
                    "refused",
                    "paid",
                    new PaymentProvider.Money(2000, "EUR"),
                    PaymentProvider.RefundState.DECLINED,
                    "refund-" + first.getId())));
    var receipt = submit(approved);
    assertEquals(STATE_SUBMITTING, receipt.getState());
    assertEquals(STATE_FAILED, get(receipt).getState());
    assertEquals("GRANTED", pay.column("subscription_periods", "status"));
    assertEquals(1, pay.count("payment_facts"));
  }

  @Test
  void unknownPspRequiresVerifiedProviderOutcome() {
    init(Method.PSP);
    when(provider.refund(any(), anyString(), any(), any(), anyString()))
        .thenReturn(Mono.error(new RuntimeException()));
    var first = create(request()).block(WAIT);
    var approved = admin("decideRefund", refunds.decideRefund(decision(first, 1)));
    var sent = submit(approved);
    var unknown = get(sent);
    assertEquals(STATE_UNKNOWN, unknown.getState());
    assertFalse(unknown.hasSlaSnapshot());
    assertEquals(1, pay.count("payment_facts"));
    var money = new PaymentProvider.Money(2000, "EUR");
    when(provider.fetchRefund(any(), eq("paid"), eq("return-id")))
        .thenReturn(
            Mono.just(
                new PaymentProvider.Refund(
                    "return-id", "wrong", money, PaymentProvider.RefundState.SUCCEEDED, "")),
            Mono.just(
                new PaymentProvider.Refund(
                    "return-id", "paid", money, PaymentProvider.RefundState.SUCCEEDED, "")));
    var stillUnknown = admin("confirmRefund", refunds.confirmRefund(confirmation(unknown)));
    assertEquals(STATE_UNKNOWN, stillUnknown.getState());
    assertEquals(1, pay.count("payment_facts"));
    var result = admin("confirmRefund", refunds.confirmRefund(confirmation(stillUnknown)));
    assertEquals(STATE_CONFIRMED, result.getState());
    assertEquals(2, pay.count("payment_facts"));
    verify(provider)
        .refund(
            any(),
            eq("paid"),
            eq(money),
            eq(UUID.fromString(first.getId())),
            eq("refund-" + first.getId()));
  }

  @Test
  void businessDeadlinesCrossBothClockChangesAndExcludeEvidenceDate() {
    var from = LocalDate.parse("2026-01-01");
    var until = LocalDate.parse("2026-12-31");
    // Friday 11:15 Madrid. Skip that day, the weekend and the following Monday.
    var spring = Instant.parse("2026-03-27T10:15:00Z");
    var due = WireRefundCalendar.deadline(spring, from, until, Set.of(LocalDate.parse("2026-03-30")));
    assertEquals(Instant.parse("2026-04-06T09:15:00Z"), due);
    var autumn = Instant.parse("2026-10-23T09:15:00Z");
    assertEquals(Instant.parse("2026-10-30T10:15:00Z"),
        WireRefundCalendar.deadline(autumn, from, until, Set.of()));
    assertThrows(DomainException.class,
        () -> WireRefundCalendar.deadline(autumn, from, LocalDate.parse("2026-10-29"), Set.of()));
  }

  @Test
  void madridClockResolvesSkippedAndAmbiguousTimes() {
    assertEquals(
        Instant.parse("2026-03-29T01:00:00Z"),
        WireRefundCalendar.resolve(LocalDateTime.parse("2026-03-29T02:30:00")));
    assertEquals(
        Instant.parse("2026-10-25T01:30:00Z"),
        WireRefundCalendar.resolve(LocalDateTime.parse("2026-10-25T02:30:00")));
  }
}
