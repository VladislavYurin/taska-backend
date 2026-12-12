package ru.taska.jobs;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Metrics;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import org.slf4j.LoggerFactory;
import org.springframework.r2dbc.core.DatabaseClient;
import reactor.core.publisher.Mono;

/** Only enums may become labels. A correlation reference is a value, never a label. */
public final class TenantWorkMetrics {
  public enum Lane {
    OUTBOX,
    INVITATION,
    EMAIL,
    EXPORT,
    PERMISSION,
    COMMAND,
    RECONCILIATION
  }

  public enum Failure {
    RETRY,
    PERMANENT,
    QUARANTINED,
    INVALID_ENVELOPE,
    LEASE_LOST,
    UNAVAILABLE,
    AMBIGUOUS,
    FAIL_CLOSED,
    DUPLICATE
  }

  private record Key(Lane lane, Failure failure) {}

  private static final TenantWorkMetrics DEFAULT =
      new TenantWorkMetrics(
          Metrics.globalRegistry,
          event ->
              LoggerFactory.getLogger("ru.taska.private.operations")
                  .warn(org.slf4j.MarkerFactory.getMarker("PRIVATE_OPERATIONS"), event));
  private final MeterRegistry meters;
  private final Consumer<String> privateLog;
  private final ConcurrentHashMap<Key, LastFailure> last = new ConcurrentHashMap<>();
  private final ConcurrentHashMap<Lane, Backlog> queue = new ConcurrentHashMap<>();

  public static TenantWorkMetrics current() {
    return DEFAULT;
  }

  TenantWorkMetrics(MeterRegistry meters, Consumer<String> privateLog) {
    this.meters = meters;
    this.privateLog = privateLog;
  }

  private final class LastFailure {
    final AtomicLong reference = new AtomicLong(), time = new AtomicLong();

    LastFailure(Key key) {
      String[] tags = {"purpose", key.lane().name(), "reason", key.failure().name()};
      Gauge.builder("taska.work.failure.reference", reference, AtomicLong::doubleValue)
          .tags(tags)
          .register(meters);
      Gauge.builder("taska.work.failure.timestamp.seconds", time, AtomicLong::doubleValue)
          .tags(tags)
          .register(meters);
    }
  }

  public void failed(Lane lane, Failure failure, UUID tenant, UUID operation) {
    // All numbers are smaller than 2^53 and round-trip exactly through Prometheus.
    long reference = ThreadLocalRandom.current().nextLong(100000000000000L, 1000000000000000L);
    var sample = last.computeIfAbsent(new Key(lane, failure), LastFailure::new);
    meters
        .counter("taska.work.failures", "purpose", lane.name(), "reason", failure.name())
        .increment();
    privateLog.accept(
        "{\"event\":\"tenant_work_failure\",\"purpose\":\""
            + lane.name()
            + "\",\"reason\":\""
            + failure.name()
            + "\",\"correlation_id\":\""
            + reference
            + "\",\"tenant_id\":"
            + id(tenant)
            + ",\"operation_id\":"
            + id(operation)
            + "}");
    sample.reference.set(reference);
    sample.time.set(System.currentTimeMillis() / 1000);
  }

  private static String id(UUID value) {
    return value == null ? "null" : "\"" + value + "\"";
  }

  void latency(Lane lane, boolean success, Duration elapsed) {
    meters
        .timer(
            "taska.work.duration",
            "purpose",
            lane.name(),
            "outcome",
            success ? "COMPLETED" : "FAILED")
        .record(elapsed);
  }

  private final class Backlog {
    final AtomicLong age = new AtomicLong(),
        expired = new AtomicLong(),
        quarantine = new AtomicLong(),
        lastSample = new AtomicLong(),
        nextPoll = new AtomicLong();

    Backlog(Lane lane) {
      var label = lane.name();
      Gauge.builder("taska.work.oldest.seconds", age, AtomicLong::doubleValue)
          .tag("purpose", label)
          .register(meters);
      Gauge.builder("taska.work.expired.leases", expired, AtomicLong::doubleValue)
          .tag("purpose", label)
          .register(meters);
      Gauge.builder("taska.work.quarantine", quarantine, AtomicLong::doubleValue)
          .tag("purpose", label)
          .register(meters);
      Gauge.builder("taska.work.sample.timestamp.seconds", lastSample, AtomicLong::doubleValue)
          .tag("purpose", label)
          .register(meters);
    }
  }

  // Snapshot aggregate metadata only. Failure or timeout of diagnostics cannot fail a task.
  Mono<Void> sample(DatabaseClient db, Lane lane) {
    return Mono.defer(
            () -> {
              var state = queue.computeIfAbsent(lane, Backlog::new);
              long now = System.currentTimeMillis(), next = state.nextPoll.get();
              if (next > now || !state.nextPoll.compareAndSet(next, now + 15000))
                return Mono.empty();
              return db.sql(
                      """
                      SELECT greatest(0,extract(epoch FROM statement_timestamp()-min(
                             CASE WHEN s.due_at='epoch' THEN s.served_at ELSE s.due_at END)))::bigint AS age,
                             count(*) FILTER(WHERE p.lease_expires_at<=statement_timestamp()
                                 AND split_part(p.lease_owner,'/',1)=:lane) AS expired,
                             coalesce((SELECT depth FROM taska.work_quarantine_depth WHERE purpose=:lane),0)::bigint AS depth
                        FROM taska.tenant_work_signals s JOIN taska.tenant_work_partitions p USING(tenant_id)
                        WHERE s.purpose=:lane AND s.due_at<=statement_timestamp()
                      """)
                  .bind("lane", lane.name())
                  .map(
                      (r, m) -> {
                        state.age.set(r.get("age", Long.class));
                        state.expired.set(r.get("expired", Long.class));
                        state.quarantine.set(r.get("depth", Long.class));
                        state.lastSample.set(System.currentTimeMillis() / 1000);
                        return true;
                      })
                  .one()
                  .then();
            })
        .timeout(Duration.ofSeconds(2))
        .onErrorResume(error -> Mono.empty());
  }
}
