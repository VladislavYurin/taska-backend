package ru.taska.jobs;

import static io.r2dbc.spi.ConnectionFactoryOptions.*;
import static org.junit.jupiter.api.Assertions.*;

import io.r2dbc.spi.*;
import java.nio.charset.StandardCharsets;
import java.time.*;
import java.util.*;
import org.junit.jupiter.api.*;
import org.springframework.r2dbc.connection.R2dbcTransactionManager;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.transaction.reactive.TransactionalOperator;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import reactor.core.publisher.*;

@Testcontainers
@Timeout(60)
class TenantWorkSchedulerIntegrationTest {
  @Container static final PostgreSQLContainer<?> pg = new PostgreSQLContainer<>("postgres:16");
  static DatabaseClient db;
  static TransactionalOperator tx;
  static TenantWorkScheduler queue;
  static final UUID A = UUID.randomUUID(), B = UUID.randomUUID();
  static final Duration WAIT = Duration.ofSeconds(10);

  @BeforeAll
  static void start() throws Exception {
    var factory =
        ConnectionFactories.get(
            ConnectionFactoryOptions.builder()
                .option(DRIVER, "postgresql")
                .option(HOST, pg.getHost())
                .option(PORT, pg.getMappedPort(5432))
                .option(DATABASE, pg.getDatabaseName())
                .option(USER, pg.getUsername())
                .option(PASSWORD, pg.getPassword())
                .build());
    db = DatabaseClient.create(factory);
    tx = TransactionalOperator.create(new R2dbcTransactionManager(factory));
    queue = new TenantWorkScheduler(db, "OUTBOX");
    try (var input =
            TenantWorkScheduler.class.getResourceAsStream("/db/tenant/0090-tenant-work.sql");
        var metrics =
            TenantWorkScheduler.class.getResourceAsStream("/db/tenant/0091-work-monitoring.sql")) {
      String install =
          """
          BEGIN;
          CREATE SCHEMA taska;
          CREATE TABLE taska.outbox_events(id uuid PRIMARY KEY DEFAULT gen_random_uuid(),tenant_id uuid,
            event_type text NOT NULL DEFAULT 'IssueAssigned',
            status text NOT NULL DEFAULT 'NEW',created_at timestamptz NOT NULL DEFAULT now(),processing_started_at timestamptz,
            published_at timestamptz,attempts integer NOT NULL DEFAULT 0,last_error_message text);
          SELECT set_config('taska.work_service','project',true),set_config('taska.work_native','false',true);
          """
              + new String(input.readAllBytes(), StandardCharsets.UTF_8)
              + new String(metrics.readAllBytes(), StandardCharsets.UTF_8)
              + """

                CREATE TABLE taska.tenant_export_dispatch(tenant_id uuid NOT NULL,id uuid NOT NULL DEFAULT gen_random_uuid(),
                 due_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY(tenant_id,id));
                SELECT taska.attach_export_dispatch();
                  COMMIT;
              """;
      var result =
          pg.execInContainer(
              "psql",
              "-X",
              "-qAt",
              "-v",
              "ON_ERROR_STOP=1",
              "-U",
              pg.getUsername(),
              "-d",
              pg.getDatabaseName(),
              "-c",
              install);
      assertEquals(0, result.getExitCode(), result.getStderr());
    }
  }

  @BeforeEach
  void clean() {
    db.sql(
            "TRUNCATE taska.work_quarantine_markers,taska.outbox_events,"
                + " taska.tenant_export_dispatch,"
                + " taska.tenant_work_signals,taska.tenant_work_partitions")
        .then()
        .block(WAIT);
  }

  static Mono<Void> add(UUID tenant, int count) {
    return db.sql(
            "INSERT INTO taska.outbox_events(tenant_id) SELECT :tenant FROM"
                + " generate_series(1,:count)")
        .bind("tenant", tenant)
        .bind("count", count)
        .then();
  }

  static TenantWorkScheduler.Lease take() {
    return queue.claim(1, null).block(WAIT).getFirst();
  }

  @Test
  void boundedTurnsSurviveDenseBacklogAndArrivalDuringAck() {
    add(A, 350).then(add(B, 1)).block(WAIT);
    var a = take();
    assertEquals(A, a.tenantId());
    a.again();
    a.release().block(WAIT);
    var b = take();
    assertEquals(B, b.tenantId());
    add(B, 1).then(b.release()).block(WAIT);
    var tenants = queue.claim(2, null).block(WAIT);
    assertEquals(Set.of(A, B), Set.of(tenants.getFirst().tenantId(), tenants.getLast().tenantId()));
    assertTrue(queue.claim(2, null).block(WAIT).isEmpty());
  }

  @Test
  void competingClaimsAndStaleReleaseAreFenced() {
    add(A, 1).block(WAIT);
    var owners =
        Flux.range(0, 4)
            .flatMap(i -> queue.claim(1, null))
            .flatMapIterable(list -> list)
            .collectList()
            .block(WAIT);
    assertEquals(1, owners.size());
    var first = owners.getFirst();
    first.fence(db).as(tx::transactional).then(first.renew()).block(WAIT);
    db.sql(
            "UPDATE taska.tenant_work_partitions SET lease_expires_at=clock_timestamp()-interval '1"
                + " second'")
        .then()
        .block(WAIT);
    var next = take();
    assertEquals(A, next.tenantId());
    assertTrue(next.version() > first.version());
    assertThrows(
        TenantWorkScheduler.LeaseLost.class,
        () -> first.fence(db).as(tx::transactional).block(WAIT));
    assertThrows(TenantWorkScheduler.LeaseLost.class, () -> first.renew().block(WAIT));
    assertThrows(TenantWorkScheduler.LeaseLost.class, () -> first.release().block(WAIT));
    next.fence(db).as(tx::transactional).then(next.release()).block(WAIT);
    assertTrue(queue.claim(1, null).block(WAIT).isEmpty());
  }

  @Test
  void queueWakeupRollsBackAndDifferentPurposesDoNotConsumeEachOther() {
    assertThrows(
        IllegalStateException.class,
        () ->
            add(A, 1)
                .then(Mono.error(new IllegalStateException()))
                .as(tx::transactional)
                .block(WAIT));
    assertTrue(queue.claim(1, null).block(WAIT).isEmpty());
    db.sql("INSERT INTO taska.tenant_export_dispatch(tenant_id) VALUES(:tenant)")
        .bind("tenant", A)
        .then()
        .block(WAIT);
    add(A, 1).block(WAIT);
    var lease = take();
    var exports = new TenantWorkScheduler(db, "EXPORT");
    assertTrue(exports.claim(1, null).block(WAIT).isEmpty());
    lease.release().block(WAIT);
    assertTrue(exports.claim(1, List.of(B)).block(WAIT).isEmpty());
    assertEquals(
        1,
        exports
            .run(
                1,
                List.of(A),
                job -> {
                  assertEquals(A, job.tenantId());
                  assertEquals("EXPORT", job.purpose());
                  return job.fence(db)
                      .then(
                          db.sql("DELETE FROM taska.tenant_export_dispatch WHERE tenant_id=:tenant")
                              .bind("tenant", job.tenantId())
                              .then())
                      .as(tx::transactional);
                })
            .block(WAIT));
    assertTrue(exports.claim(1, null).block(WAIT).isEmpty());
  }

  @Test
  void workerFailurePreservesItsChosenDeadlineAndConcurrentWakeup() {
    add(A, 1).block(WAIT);
    Instant scheduled = Instant.now().truncatedTo(java.time.temporal.ChronoUnit.SECONDS).plusSeconds(120);
    assertThrows(
        IllegalStateException.class,
        () -> queue.run(1, lease -> {
          lease.next(scheduled);
          return Mono.error(new IllegalStateException("after scheduling"));
        }).block(WAIT));
    assertEquals(
        scheduled,
        db.sql("SELECT due_at FROM taska.tenant_work_signals WHERE tenant_id=:a")
            .bind("a", A)
            .map((r, m) -> r.get("due_at", OffsetDateTime.class).toInstant())
            .one()
            .block(WAIT));
    assertTrue(queue.claim(1, null).block(WAIT).isEmpty());

    add(A, 1).block(WAIT);
    assertThrows(
        IllegalStateException.class,
        () -> queue.run(1, lease -> {
          lease.next(scheduled);
          return add(A, 1).then(Mono.error(new IllegalStateException("after another arrival")));
        }).block(WAIT));
    assertEquals(A, take().tenantId());
  }

  @Test
  void limitsAndTimingAreBounded() {
    assertThrows(IllegalArgumentException.class, () -> queue.claim(101, null).block(WAIT));
    for (int failure = 1; failure <= 30; failure++) {
      long delay = TenantWorkScheduler.backoff(failure).toMillis();
      assertTrue(delay >= 0 && delay <= Math.min(300000L, 1000L << Math.min(9, failure - 1)));
    }
    assertEquals(Duration.ofSeconds(60), TenantWorkScheduler.LEASE);
    assertEquals(Duration.ofSeconds(20), TenantWorkScheduler.HEARTBEAT);
    assertEquals(10, TenantWorkScheduler.MAX_FAILURES);
  }

  @Test
  void boundedOutboxPreservesOriginAndRecoversAfterPublisherCrash() {
    add(A, 350).then(add(B, 1)).block(WAIT);
    record Delivery(UUID tenant, UUID event) {}
    var sent = new ArrayList<Delivery>();
    var worker =
        new TenantOutboxWorker<Delivery>(
            db,
            (r, m) -> new Delivery(r.get("tenant_id", UUID.class), r.get("id", UUID.class)),
            item -> Mono.fromRunnable(() -> sent.add(item)),
            false);
    worker.run(1).then(worker.run(1)).block(WAIT);
    assertEquals(List.of(A, B), sent.stream().map(Delivery::tenant).toList());
    var first = sent.getFirst();
    assertEquals(2L, count("PUBLISHED"));
    assertEquals(349L, count("NEW"));
    assertNotEquals(first.event(), sent.getLast().event());
    // Simulate process death after job claim and before publication. A replay uses the same ID.
    var holder = take();
    var pending =
        db.sql(
                """
                UPDATE taska.outbox_events SET status='PROCESSING',work_epoch=:epoch
                WHERE id=(SELECT id FROM taska.outbox_events WHERE tenant_id=:tenant AND status='NEW'
                          ORDER BY created_at,id LIMIT 1) RETURNING id
                """)
            .bind("epoch", holder.version())
            .bind("tenant", A)
            .map((r, m) -> r.get("id", UUID.class))
            .one()
            .block(WAIT);
    db.sql(
            "UPDATE taska.tenant_work_partitions SET lease_expires_at=clock_timestamp()-interval '1"
                + " second' WHERE tenant_id=:tenant")
        .bind("tenant", A)
        .then()
        .block(WAIT);
    worker.run(1).block(WAIT);
    assertEquals(new Delivery(A, pending), sent.getLast());
    assertEquals(3L, count("PUBLISHED"));
  }

  @Test
  void notificationRoutePreservesKafkaEventsUntilRouteIsEnabled() {
    add(A, 1).block(WAIT);
    db.sql("""
            INSERT INTO taska.outbox_events(tenant_id,event_type)
            VALUES (:tenant,:type), (:tenant,:type)
            """)
        .bind("tenant", A)
        .bind("type", TenantNotificationTransport.PREFIX + "IssueAssigned")
        .then()
        .block(WAIT);
    var sent = new ArrayList<String>();
    var worker =
        new TenantOutboxWorker<>(
            db,
            (r, m) -> r.get("event_type", String.class),
            type -> Mono.fromRunnable(() -> sent.add(type)),
            false,
            TenantOutboxWorker.Route.NOTIFICATIONS);
    worker.run(1).then(worker.run(1)).block(WAIT);
    assertEquals(List.of("notification:IssueAssigned", "notification:IssueAssigned"), sent);
    assertEquals(2L, count("PUBLISHED"));
    assertEquals(1L, count("NEW"));
    assertEquals(0, worker.run(1).block(WAIT));
    var parked = db.sql("""
            UPDATE taska.tenant_work_signals SET due_at=clock_timestamp()
            WHERE tenant_id=:tenant AND purpose='OUTBOX' AND due_at>clock_timestamp()
            RETURNING tenant_id
            """)
        .bind("tenant", A)
        .map((r, m) -> r.get("tenant_id", UUID.class))
        .one()
        .block(WAIT);
    assertEquals(A, parked);
    var combined = new TenantOutboxWorker<>(
        db,
        (r, m) -> r.get("event_type", String.class),
        type -> Mono.fromRunnable(() -> sent.add(type)),
        false);
    assertEquals(1, combined.run(1).block(WAIT));
    assertEquals("IssueAssigned", sent.getLast());
    assertEquals(3L, count("PUBLISHED"));
  }

  @Test
  void businessRefusalStopsImmediatelyAndTenthFailureQuarantines() {
    add(A, 1).then(add(B, 1)).block(WAIT);
    db.sql("UPDATE taska.outbox_events SET attempts=9 WHERE tenant_id=:tenant")
        .bind("tenant", B)
        .then()
        .block(WAIT);
    var worker =
        new TenantOutboxWorker<UUID>(
            db,
            (r, m) -> r.get("tenant_id", UUID.class),
            tenant ->
                Mono.error(
                    tenant.equals(A)
                        ? new IllegalArgumentException("private")
                        : new IllegalStateException("private")),
            false);
    assertEquals(2, worker.run(2).block(WAIT));
    assertEquals(2L, count("FAILED"));
    assertEquals(
        Set.of("PERMANENT", "QUARANTINED"),
        Set.copyOf(
            db.sql("SELECT last_error_message FROM taska.outbox_events")
                .map((r, m) -> r.get("last_error_message", String.class))
                .all()
                .collectList()
                .block(WAIT)));
    assertEquals(0, worker.run(2).block(WAIT));
  }

  @Test
  void invalidEventCannotBlockTheRestOfItsTenant() {
    add(A, 2).block(WAIT);
    var calls = new java.util.concurrent.atomic.AtomicInteger();
    var worker =
        new TenantOutboxWorker<UUID>(
            db,
            (r, m) -> {
              if (calls.getAndIncrement() == 0)
                throw new IllegalArgumentException("restricted content");
              return r.get("id", UUID.class);
            },
            id -> Mono.empty(),
            false);
    worker.run(1).then(worker.run(1)).block(WAIT);
    assertEquals(1L, count("PUBLISHED"));
    assertEquals(1L, count("FAILED"));
    assertEquals(
        "PERMANENT",
        db.sql("SELECT last_error_message FROM taska.outbox_events WHERE status='FAILED'")
            .map((r, m) -> r.get("last_error_message", String.class))
            .one()
            .block(WAIT));
  }

  @Test
  void operatorCanFindASanitizedFailureAndWatchTheQueueRecover() {
    add(A, 1).block(WAIT);
    db.sql("UPDATE taska.tenant_work_signals SET due_at=now()-interval '10 minutes'")
        .then()
        .block(WAIT);
    var registry = new io.micrometer.core.instrument.simple.SimpleMeterRegistry();
    try {
      var log = new ArrayList<String>();
      var observed =
          new TenantWorkScheduler(db, "OUTBOX", new TenantWorkMetrics(registry, log::add));
      assertThrows(
          IllegalStateException.class,
          () ->
              observed
                  .run(
                      1,
                      job ->
                          Mono.error(
                              new IllegalStateException(
                                  "private bearer test@example.invalid raw bank payload")))
                  .block(WAIT));
      assertEquals(1, log.size());
      var ref = registry.get("taska.work.failure.reference").gauge().value();
      assertTrue(log.getFirst().contains("\"correlation_id\":\"" + (long) ref + "\""));
      assertTrue(log.getFirst().contains(A.toString()));
      assertFalse(log.getFirst().contains("private"));
      assertFalse(log.getFirst().contains("@"));
      assertTrue(registry.get("taska.work.oldest.seconds").gauge().value() >= 600);
      assertEquals(1.0, registry.get("taska.work.failures").counter().count());
      db.sql("UPDATE taska.outbox_events SET status='FAILED',last_error_message='QUARANTINED'")
          .then()
          .block(WAIT);
      assertEquals(1L, depth());
      db.sql("UPDATE taska.outbox_events SET status='NEW',last_error_message=NULL")
          .then()
          .block(WAIT);
      assertEquals(0L, depth());
      assertEquals(1, observed.run(1, lease -> Mono.empty()).block(WAIT));
    } finally {
      registry.close();
    }
  }

  static long depth() {
    return db.sql("SELECT coalesce(sum(depth),0)::bigint n FROM taska.work_quarantine_depth")
        .map((r, m) -> r.get("n", Long.class))
        .one()
        .block(WAIT);
  }

  @Test
  void metricCardinalityDoesNotGrowWithTenantAndOperationIds() {
    var registry = new io.micrometer.core.instrument.simple.SimpleMeterRegistry();
    try {
      var metrics = new TenantWorkMetrics(registry, value -> {});
      var lane = TenantWorkMetrics.Lane.EMAIL;
      metrics.failed(lane, TenantWorkMetrics.Failure.AMBIGUOUS, A, UUID.randomUUID());
      int fixed = registry.getMeters().size();
      for (int i = 0; i < 1000; i++)
        metrics.failed(
            lane, TenantWorkMetrics.Failure.AMBIGUOUS, UUID.randomUUID(), UUID.randomUUID());
      assertEquals(fixed, registry.getMeters().size());
      assertEquals(1001.0, registry.get("taska.work.failures").counter().count());
      for (var meter : registry.getMeters())
        for (var tag : meter.getId().getTags()) {
          assertTrue(Set.of("purpose", "reason").contains(tag.getKey()));
          assertTrue(Set.of("EMAIL", "AMBIGUOUS").contains(tag.getValue()));
        }
    } finally {
      registry.close();
    }
  }

  static long count(String status) {
    return db.sql("SELECT count(*) n FROM taska.outbox_events WHERE status=:status")
        .bind("status", status)
        .map((r, m) -> r.get("n", Long.class))
        .one()
        .block(WAIT);
  }
}
