package ru.taska.billing;

import static org.junit.jupiter.api.Assertions.*;
import static ru.taska.billing.SubscriptionIntegrationTest.*;

import java.time.*;
import java.util.*;
import org.junit.jupiter.api.*;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.*;
import reactor.core.publisher.*;
import reactor.core.scheduler.Schedulers;
import ru.taska.api.b2b.v1.*;
import ru.taska.security.tenant.RegistryTestContext;

@Testcontainers
@Timeout(120)
class PlanTermsStoreIntegrationTest {
  @Container static final PostgreSQLContainer<?> database = SubscriptionIntegrationTest.pg;
  final SubscriptionIntegrationTest f = new SubscriptionIntegrationTest();
  PlanTermsStore terms;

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
    f.reset();
    terms = new PlanTermsStore(f.store, f.clock, 30);
  }

  @AfterEach
  void noLeak() {
    f.scopeDoesNotLeak();
  }

  <T> T run(UUID tenant, Mono<T> work) {
    return RegistryTestContext.withClaims(
            f.worker(tenant, "runTenantPlanTerms", "billing-service"), work)
        .block(WAIT);
  }

  void initialize(UUID tenant, UUID plan) {
    f.init(tenant, plan, "init").block(WAIT);
    sql(
        "UPDATE taska.subscriptions SET created_at='"
            + NOW.minusSeconds(86400)
            + "' WHERE tenant_id='"
            + tenant
            + "'");
  }

  UUID publish(UUID previous, int version) {
    return publish(previous, version, null);
  }

  UUID publish(UUID previous, int version, Long price) {
    UUID next = UUID.randomUUID();
    sql(
        "INSERT INTO taska.catalog_plan_versions SELECT"
            + " (jsonb_populate_record(NULL::taska.catalog_plan_versions,to_jsonb(p)||jsonb_build_object('id','"
            + next
            + "','version',"
            + version
            + ",'price_minor',"
            + (price == null ? "p.price_minor" : price.toString())
            + ",'max_tasks_per_project',20,'published_at','"
            + NOW
            + "'))).* FROM taska.catalog_plan_versions p WHERE p.id='"
            + previous
            + "'");
    return next;
  }

  UUID publishSwitchedCode() {
    UUID next = UUID.randomUUID();
    sql(
        "INSERT INTO taska.catalog_plans SELECT"
            + " (jsonb_populate_record(NULL::taska.catalog_plans,to_jsonb(p)||jsonb_build_object('plan_code','SWITCHED'))).*"
            + " FROM taska.catalog_plans p WHERE p.plan_code=(SELECT plan_code FROM"
            + " taska.catalog_plan_versions WHERE id='"
            + PAID
            + "')");
    sql(
        "INSERT INTO taska.catalog_plan_versions SELECT"
            + " (jsonb_populate_record(NULL::taska.catalog_plan_versions,to_jsonb(p)||jsonb_build_object('id','"
            + next
            + "','plan_code','SWITCHED','version',1,'published_at','"
            + NOW
            + "'))).* FROM taska.catalog_plan_versions p WHERE p.id='"
            + PAID
            + "'");
    return next;
  }

  NotificationAdmission receipt(PlanTermsStore.Pending pending) {
    return NotificationAdmission.newBuilder()
        .setEventId(pending.id().toString())
        .setInboxCreated(1)
        .setDeliveryRequestsCreated(1)
        .setMandatoryInboxId(UUID.randomUUID().toString())
        .setInboxCreatedAt(NOW.toString())
        .setAcceptedAt(NOW.plusSeconds(5).toString())
        .build();
  }

  String financialHistory() {
    return operator
        .sql(
            "SELECT md5(jsonb_build_array((SELECT jsonb_agg(to_jsonb(p) ORDER BY id) FROM"
                + " taska.subscription_periods p WHERE tenant_id=:t),(SELECT jsonb_agg(to_jsonb(i)"
                + " ORDER BY id) FROM taska.invoices i WHERE tenant_id=:t))::text)")
        .bind("t", A)
        .map((r, m) -> r.get(0, String.class))
        .one()
        .block(WAIT);
  }

  String state(UUID tenant) {
    return operator
        .sql(
            "SELECT selected_plan_version_id||'|'||version FROM taska.subscriptions WHERE"
                + " tenant_id=:t")
        .bind("t", tenant)
        .map((r, m) -> r.get(0, String.class))
        .one()
        .block(WAIT);
  }

  long eventCount(UUID tenant) {
    return operator
        .sql(
            "SELECT count(*) n FROM taska.outbox_events WHERE tenant_id=:t AND"
                + " event_type='SubscriptionPlanTermsChanged'")
        .bind("t", tenant)
        .map((r, m) -> r.get("n", Long.class))
        .one()
        .block(WAIT);
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
  void anOlderDueNoticeCannotDowngradeAnAlreadyPurchasedNewerPaidPeriod(boolean differentCode) {
    initialize(A, PAID);
    f.grant(A, f.proof(A, NOW, Instant.parse("2026-02-28T12:34:56Z")), "first").block(WAIT);
    terms = new PlanTermsStore(f.store, f.clock, 1);
    UUID second = publish(PAID, 2);
    var pending = run(A, terms.prepare(A)).getFirst();
    run(A, terms.receipt(pending, receipt(pending)));
    UUID third = differentCode ? publishSwitchedCode() : publish(second, 3),
        invoice = UUID.randomUUID(),
        fact = UUID.randomUUID(),
        evidence = UUID.randomUUID();
    Instant boundary = Instant.parse("2026-02-28T12:34:56Z");
    InvoiceTestFixtures.ensure(operator, A, invoice, third);
    f.confirmed.put(
        evidence,
        new SubscriptionDependencies.CoverageEvidence(
            A,
            invoice,
            fact,
            third,
            UUID.randomUUID(),
            boundary,
            Instant.parse("2026-03-31T12:34:56Z"),
            31,
            LocalTime.of(12, 34, 56),
            NOW,
            SubscriptionDependencies.PaymentSource.PSP,
            List.of()));
    f.grant(A, evidence, "prepaid").block(WAIT);
    sql(
        "UPDATE taska.subscriptions SET next_plan_version_id='"
            + third
            + "',next_effective_at='"
            + boundary
            + "' WHERE tenant_id='"
            + A
            + "'");
    String financial = financialHistory();
    f.time.set(boundary);
    run(A, terms.refresh(A));
    var current = f.get(OWNER_A, A);
    assertEquals(third.toString(), current.getPlanVersionId());
    assertEquals(third.toString(), current.getCurrentTerms().getId());
    assertTrue(state(A).startsWith(third + "|"));
    assertEquals(
        "SUPERSEDED",
        operator
            .sql("SELECT state FROM taska.change_notices WHERE id=:id")
            .bind("id", pending.id())
            .map((r, m) -> r.get(0, String.class))
            .one()
            .block(WAIT));
    assertEquals(0, eventCount(A));
    assertFalse(current.hasScheduledPlanVersionId());
    assertEquals(third, header(A).get("next_plan_version_id"));
    assertEquals(2L, count("subscription_periods"));
    assertEquals(financial, financialHistory());
  }

  @Test
  void aNewerUnconfirmedNoticeCannotHideTheNextConfirmedEffectiveDate() {
    initialize(A, FREE);
    UUID second = publish(FREE, 2);
    var pending = run(A, terms.prepare(A)).getFirst();
    run(A, terms.receipt(pending, receipt(pending)));
    publish(second, 3);
    assertEquals(1, run(A, terms.prepare(A)).size());
    assertEquals(second.toString(), f.get(OWNER_A, A).getAnnouncedTerms().getPlan().getId());
    assertTrue(f.get(OWNER_A, A).getAnnouncedTerms().hasEffectiveAt());
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
  void firstPaidAnchorResolvesPendingDateWithoutInventingEarlierPaidCoverage(boolean multiple) {
    initialize(A, PAID);
    UUID next = publish(PAID, 2);
    var pending = run(A, terms.prepare(A)).getFirst();
    run(A, terms.receipt(pending, receipt(pending)));
    assertFalse(f.get(OWNER_A, A).getAnnouncedTerms().hasEffectiveAt());
    if (multiple) {
      next = publish(next, 3);
      var another = run(A, terms.prepare(A)).getFirst();
      run(A, terms.receipt(another, receipt(another)));
      assertFalse(f.get(OWNER_A, A).getAnnouncedTerms().hasEffectiveAt());
    }
    Instant first = Instant.parse("2026-05-31T12:34:56Z");
    f.time.set(first);
    UUID evidence = f.proof(A, first, Instant.parse("2026-06-30T12:34:56Z"));
    f.grant(A, evidence, "first-paid").block(WAIT);
    run(A, terms.refresh(A));
    assertEquals(next.toString(), f.get(OWNER_A, A).getPlanVersionId());
    assertEquals(
        first,
        operator
            .sql(
                "SELECT effective_at FROM taska.change_notices WHERE tenant_id=:t AND"
                    + " new_plan_version_id=:plan")
            .bind("t", A)
            .bind("plan", next)
            .map((r, m) -> r.get(0, OffsetDateTime.class).toInstant())
            .one()
            .block(WAIT));
    assertEquals(
        PAID,
        operator
            .sql("SELECT plan_version_id FROM taska.subscription_periods WHERE tenant_id=:t")
            .bind("t", A)
            .map((r, m) -> r.get(0, UUID.class))
            .one()
            .block(WAIT));
    assertEquals("2026-06-30T12:34:56Z", f.get(OWNER_A, A).getPaidThrough());
    assertEquals(1, eventCount(A));
  }

  @Test
  void freeClockStartsAtActualInboxAndAppliesOnceExactlyAtBoundary() {
    initialize(A, FREE);
    UUID next = publish(FREE, 2);
    var pending = run(A, terms.prepare(A));
    assertEquals(1, pending.size());
    assertEquals(pending, run(A, terms.prepare(A)));
    var receipt = receipt(pending.getFirst());
    run(A, terms.receipt(pending.getFirst(), receipt));
    Instant effective = NOW.plusSeconds(30 * 86400L);
    assertEquals(
        effective,
        operator
            .sql("SELECT effective_at FROM taska.change_notices WHERE tenant_id=:t")
            .bind("t", A)
            .map((r, m) -> r.get("effective_at", OffsetDateTime.class).toInstant())
            .one()
            .block(WAIT));
    String before = state(A);
    f.time.set(effective.minusNanos(1000));
    run(A, terms.refresh(A));
    assertEquals(before, state(A));
    f.time.set(effective);
    run(A, terms.refresh(A));
    assertTrue(state(A).startsWith(next + "|"));
    assertEquals(1, eventCount(A));
    String applied = state(A);
    run(A, terms.receipt(pending.getFirst(), receipt));
    run(A, terms.refresh(A));
    assertEquals(applied, state(A));
    assertEquals(1, eventCount(A));
    assertEquals(
        20L,
        operator
            .sql(
                "SELECT max_tasks_per_project FROM taska.entitlement_snapshots WHERE tenant_id=:t"
                    + " ORDER BY version DESC LIMIT 1")
            .bind("t", A)
            .map((r, m) -> r.get(0, Long.class))
            .one()
            .block(WAIT));
  }

  @Test
  void missingOrConflictingReceiptNeverMovesClockAndOtherTenantCannotCompleteIt() {
    initialize(A, FREE);
    initialize(B, FREE);
    publish(FREE, 2);
    var pending = run(A, terms.prepare(A)).getFirst();
    String before = state(A);
    f.time.set(NOW.plusSeconds(100 * 86400L));
    run(A, terms.refresh(A));
    assertEquals(before, state(A));
    assertEquals(0, eventCount(A));
    var valid = receipt(pending);
    assertThrows(
        Exception.class,
        () -> run(A, terms.receipt(pending, valid.toBuilder().clearMandatoryInboxId().build())));
    assertThrows(Exception.class, () -> run(B, terms.receipt(pending, valid)));
    f.time.set(NOW);
    run(A, terms.receipt(pending, valid));
    assertThrows(
        Exception.class,
        () ->
            run(
                A,
                terms.receipt(
                    pending,
                    valid.toBuilder().setMandatoryInboxId(UUID.randomUUID().toString()).build())));
    assertEquals(before, state(A));
    assertEquals(0, eventCount(A));
    assertTrue(state(B).startsWith(FREE + "|"));
  }

  @Test
  void concurrentWorkersCommitOneTransitionAndOneEntitlementSnapshot() {
    initialize(A, FREE);
    publish(FREE, 2);
    var pending = run(A, terms.prepare(A)).getFirst();
    run(A, terms.receipt(pending, receipt(pending)));
    f.time.set(NOW.plusSeconds(30 * 86400L));
    Flux.range(0, 8)
        .flatMap(
            i ->
                Mono.fromRunnable(() -> run(A, terms.refresh(A)))
                    .subscribeOn(Schedulers.boundedElastic()),
            8)
        .then()
        .block(WAIT);
    assertEquals(1, eventCount(A));
    assertEquals(
        1L,
        operator
            .sql(
                "SELECT count(*) n FROM taska.change_notices WHERE tenant_id=:t AND"
                    + " state='APPLIED'")
            .bind("t", A)
            .map((r, m) -> r.get("n", Long.class))
            .one()
            .block(WAIT));
    assertEquals(
        3L,
        operator
            .sql("SELECT count(*) n FROM taska.entitlement_snapshots WHERE tenant_id=:t")
            .bind("t", A)
            .map((r, m) -> r.get("n", Long.class))
            .one()
            .block(WAIT));
  }

  @Test
  void voluntaryDifferentPlanSupersedesNoticeWithoutChangingScheduledSelection() {
    initialize(A, FREE);
    publish(FREE, 2);
    var pending = run(A, terms.prepare(A)).getFirst();
    run(A, terms.receipt(pending, receipt(pending)));
    sql(
        "UPDATE taska.subscriptions SET selected_plan_version_id='"
            + PAID
            + "',mode='AWAITING_PAYMENT',next_plan_version_id='"
            + PAID
            + "',next_effective_at='"
            + NOW.plusSeconds(90 * 86400L)
            + "' WHERE tenant_id='"
            + A
            + "'");
    f.time.set(NOW.plusSeconds(40 * 86400L));
    run(A, terms.refresh(A));
    assertTrue(state(A).startsWith(PAID + "|"));
    assertEquals(0, eventCount(A));
    assertEquals(
        "SUPERSEDED",
        operator
            .sql("SELECT state FROM taska.change_notices WHERE tenant_id=:t")
            .bind("t", A)
            .map((r, m) -> r.get("state", String.class))
            .one()
            .block(WAIT));
    assertEquals(
        PAID,
        operator
            .sql("SELECT next_plan_version_id FROM taska.subscriptions WHERE tenant_id=:t")
            .bind("t", A)
            .map((r, m) -> r.get(0, UUID.class))
            .one()
            .block(WAIT));
  }
}
