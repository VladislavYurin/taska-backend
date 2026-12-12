package ru.taska.jobs;

import java.time.*;
import java.util.*;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.transaction.reactive.TransactionSynchronizationManager;
import reactor.core.publisher.*;

/**
 * Fair work admission. This dispatcher sees scheduling metadata only; the worker must still
 * authorize its exact purpose and tenant and check the item generation inside the owner database.
 */
public final class TenantWorkScheduler {
  public static final Duration LEASE = Duration.ofSeconds(60), HEARTBEAT = Duration.ofSeconds(20);
  public static final int MAX_FAILURES = 10;
  private static final Set<String> PURPOSES = Set.of("OUTBOX", "EMAIL", "INVITATION", "EXPORT");
  private final DatabaseClient db;
  private final String purpose;
  private final TenantWorkMetrics.Lane lane;
  private final TenantWorkMetrics metrics;

  public TenantWorkScheduler(DatabaseClient db, String purpose) {
    this(db, purpose, TenantWorkMetrics.current());
  }

  TenantWorkScheduler(DatabaseClient db, String purpose, TenantWorkMetrics metrics) {
    this.db = Objects.requireNonNull(db);
    this.metrics = Objects.requireNonNull(metrics);
    this.lane = TenantWorkMetrics.Lane.valueOf(purpose);
    if (!PURPOSES.contains(purpose)) throw new IllegalArgumentException("Invalid work purpose");
    this.purpose = purpose;
  }

  public static Duration backoff(int failure) {
    if (failure < 1) throw new IllegalArgumentException("Expected a positive failure count");
    long bound = Math.min(300000L, 1000L << Math.min(9, failure - 1));
    return Duration.ofMillis(ThreadLocalRandom.current().nextLong(bound + 1));
  }

  // Claimed rows keep their old wakeup until fenced completion. A crash requires no state
  // reconstruction. Generation changes preserve arrivals during work, including a concurrent retry.
  private static final String CLAIM =
      """
      WITH pick AS MATERIALIZED (
        SELECT p.tenant_id FROM taska.tenant_work_partitions p JOIN taska.tenant_work_signals s USING (tenant_id)
         WHERE s.purpose=:purpose AND s.due_at<=statement_timestamp()
          AND (p.lease_expires_at IS NULL OR p.lease_expires_at<=statement_timestamp())
          AND (:all OR p.tenant_id=ANY(CAST(:allowed AS uuid[])))
         ORDER BY s.served_at,s.due_at,s.tenant_id
         LIMIT :bound FOR UPDATE OF p SKIP LOCKED
      ), leased AS (
        UPDATE taska.tenant_work_partitions p SET version=p.version+1, lease_owner=:owner,
               lease_expires_at=clock_timestamp()+interval '60 seconds'
          FROM pick WHERE p.tenant_id=pick.tenant_id
           AND (p.lease_expires_at IS NULL OR p.lease_expires_at<=clock_timestamp())
          RETURNING p.tenant_id,p.version
      )
      UPDATE taska.tenant_work_signals s SET served_at=clock_timestamp()
        FROM leased l WHERE l.tenant_id=s.tenant_id AND s.purpose=:purpose
        RETURNING s.tenant_id,l.version,s.generation
      """;
  private static final String HELD =
      """
         tenant_id=:tenant AND version=:version AND lease_owner=:owner AND lease_expires_at>clock_timestamp()
      """;
  private static final String RELEASE =
      """
      WITH locked AS MATERIALIZED (
         SELECT tenant_id FROM taska.tenant_work_partitions WHERE
      """
          + HELD
          + """
             FOR UPDATE
          ), rescheduled AS (
             UPDATE taska.tenant_work_signals s
                SET due_at=CASE WHEN generation=:observed THEN CAST(:due AS timestamptz)
                                ELSE least(due_at,CAST(:due AS timestamptz)) END
               FROM locked l WHERE l.tenant_id=s.tenant_id AND s.purpose=:purpose
               RETURNING s.due_at
          )
          UPDATE taska.tenant_work_partitions p SET lease_owner=NULL,lease_expires_at=NULL,
            next_due_at=least(r.due_at,(SELECT min(due_at) FROM taska.tenant_work_signals s
                                      WHERE s.tenant_id=p.tenant_id AND s.purpose<>:purpose))
            FROM rescheduled r WHERE p.tenant_id=:tenant AND p.version=:version AND p.lease_owner=:owner
          """;

  public final class Lease {
    private final UUID tenant;
    private final long version, observed;
    private final String owner;
    private final AtomicReference<Instant> due = new AtomicReference<>();
    private volatile boolean failed;

    public void failure(TenantWorkMetrics.Failure reason, UUID operation) {
      failed = true;
      metrics.failed(lane, reason, tenant, operation);
    }

    private Lease(UUID tenant, long version, long observed, String owner) {
      this.tenant = tenant;
      this.version = version;
      this.observed = observed;
      this.owner = owner;
    }

    public UUID tenantId() {
      return tenant;
    }

    public String purpose() {
      return purpose;
    }

    public long version() {
      return version;
    }

    public void next(Instant time) {
      due.set(time);
    }

    public void again() {
      next(Instant.EPOCH);
    }

    private DatabaseClient.GenericExecuteSpec bound(DatabaseClient client, String query) {
      return client.sql(query).bind("tenant", tenant).bind("version", version).bind("owner", owner);
    }

    public Mono<Void> fence(DatabaseClient transaction) {
      return TransactionSynchronizationManager.forCurrentTransaction()
          .filter(TransactionSynchronizationManager::isActualTransactionActive)
          .switchIfEmpty(Mono.error(new IllegalStateException("Work fence needs a transaction")))
          .flatMap(
              manager ->
                  bound(
                          transaction,
                          "SELECT version,set_config('app.work_lease',lease_owner,true) FROM"
                              + " taska.tenant_work_partitions WHERE "
                              + HELD
                              + " FOR UPDATE")
                      .fetch()
                      .one()
                      .switchIfEmpty(Mono.error(new LeaseLost())))
          .then();
    }

    Mono<Void> renew() {
      return check(
          bound(
              db,
              "UPDATE taska.tenant_work_partitions SET lease_expires_at=clock_timestamp()+interval"
                  + " '60 seconds' WHERE "
                  + HELD));
    }

    Mono<Void> release() {
      return Mono.defer(
          () -> {
            var sql = bound(db, RELEASE).bind("observed", observed).bind("purpose", purpose);
            Instant scheduled = due.get();
            return check(
                scheduled == null
                    ? sql.bindNull("due", OffsetDateTime.class)
                    : sql.bind("due", scheduled.atOffset(ZoneOffset.UTC)));
          });
    }
  }

  private static Mono<Void> check(DatabaseClient.GenericExecuteSpec sql) {
    return sql.fetch()
        .rowsUpdated()
        .filter(n -> n == 1L)
        .switchIfEmpty(Mono.error(new LeaseLost()))
        .then();
  }

  public static final class LeaseLost extends IllegalStateException {
    LeaseLost() {
      super("Tenant work lease expired");
    }
  }

  Mono<List<Lease>> claim(int concurrency, List<UUID> allowlist) {
    if (concurrency < 1 || concurrency > 100 || allowlist != null && allowlist.size() > 100)
      return Mono.error(new IllegalArgumentException("Invalid bounded work selection"));
    return Mono.defer(
        () -> {
          String owner = purpose + "/" + UUID.randomUUID();
          return db.sql(CLAIM)
              .bind("owner", owner)
              .bind("purpose", purpose)
              .bind("bound", concurrency)
              .bind("all", allowlist == null)
              .bind("allowed", allowlist == null ? new UUID[0] : allowlist.toArray(UUID[]::new))
              .map(
                  (r, m) ->
                      new Lease(
                          r.get("tenant_id", UUID.class),
                          r.get("version", Long.class),
                          r.get("generation", Long.class),
                          owner))
              .all()
              .collectList();
        });
  }

  public Mono<Integer> run(int concurrency, Function<Lease, Mono<Void>> worker) {
    return run(concurrency, null, worker);
  }

  public Mono<Integer> run(
      int concurrency, List<UUID> allowlist, Function<Lease, Mono<Void>> worker) {
    return metrics
        .sample(db, lane)
        .then(claim(concurrency, allowlist))
        .doOnError(e -> metrics.failed(lane, TenantWorkMetrics.Failure.UNAVAILABLE, null, null))
        .flatMapMany(Flux::fromIterable)
        .flatMapDelayError(
            lease -> process(lease, worker).thenReturn(1),
            Math.max(1, Math.min(concurrency, 100)),
            1)
        .reduce(0, Integer::sum);
  }

  private Mono<Void> process(Lease lease, Function<Lease, Mono<Void>> worker) {
    long started = System.nanoTime();
    var heartbeat =
        Flux.interval(HEARTBEAT)
            .concatMap(tick -> lease.renew().timeout(Duration.ofSeconds(10)))
            .then();
    var work = Mono.defer(() -> worker.apply(lease)).timeout(Duration.ofMinutes(5));
    return Mono.firstWithSignal(work, heartbeat)
        .onErrorResume(
            error -> {
              // The owner handles durable item retries. An admission/authority outage must not
              // discard a wakeup or prevent the other leases in this batch from completing.
              if (error instanceof LeaseLost) return Mono.error(error);
              // A worker may already have read the authoritative next deadline.
              lease.due.compareAndSet(null, Instant.now().plusSeconds(5));
              return lease.release().then(Mono.error(error));
            })
        .then(lease.release())
        .doOnError(
            error ->
                lease.failure(
                    error instanceof LeaseLost
                        ? TenantWorkMetrics.Failure.LEASE_LOST
                        : TenantWorkMetrics.Failure.UNAVAILABLE,
                    null))
        .doFinally(
            signal ->
                metrics.latency(
                    lane,
                    !lease.failed && signal == reactor.core.publisher.SignalType.ON_COMPLETE,
                    Duration.ofNanos(System.nanoTime() - started)));
  }
}
