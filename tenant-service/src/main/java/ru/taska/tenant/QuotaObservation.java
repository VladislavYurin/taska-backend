package ru.taska.tenant;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Duration;
import java.util.EnumMap;
import java.util.concurrent.atomic.AtomicLong;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

/** Reads three resource aggregates and one readiness bit, never raw quota/flag records. */
@Component
final class QuotaObservation {
  private enum Kind {
    SEAT,
    PROJECT,
    STORAGE_BYTES
  }

  private record Sample(Kind kind, long age, long drift, boolean ready) {}

  private record Values(AtomicLong age, AtomicLong drift) {}

  private final EnumMap<Kind, Values> values = new EnumMap<>(Kind.class);
  private final AtomicLong ready = new AtomicLong(), last = new AtomicLong();
  private final DatabaseClient db;

  QuotaObservation(DatabaseClient db, MeterRegistry registry) {
    this.db = db;
    registry.gauge("taska.policy.ready", ready);
    registry.gauge("taska.quota.sample.timestamp.seconds", last);
    for (Kind kind : Kind.values()) {
      var pair = new Values(new AtomicLong(), new AtomicLong());
      values.put(kind, pair);
      Gauge.builder("taska.quota.reservation.oldest.seconds", pair.age(), AtomicLong::doubleValue)
          .tag("resource", kind.name())
          .register(registry);
      Gauge.builder("taska.quota.drift", pair.drift(), AtomicLong::doubleValue)
          .tag("resource", kind.name())
          .register(registry);
    }
  }

  @Scheduled(fixedDelayString = "${taska.tenant.observation-period:30s}")
  Mono<Void> poll() {
    return Mono.defer(
            () ->
                db.sql(
                        """
                        WITH policy AS (
                          SELECT count(*)>0 AND bool_and(EXISTS(
                            SELECT 1 FROM taska.platform_configuration_versions v
                            WHERE v.key=d.key AND v.value_type=d.value_type AND v.effective_at<=statement_timestamp()
                          )) AS ready FROM taska.platform_configuration_definitions d
                        )
                        SELECT resource,age,drift,ready FROM taska.quota_observation CROSS JOIN policy
                        """)
                    .map(
                        (r, m) ->
                            new Sample(
                                Kind.valueOf(r.get("resource", String.class)),
                                r.get("age", Long.class),
                                r.get("drift", Long.class),
                                r.get("ready", Boolean.class)))
                    .all()
                    .collectList()
                    .filter(list -> list.size() == Kind.values().length)
                    .switchIfEmpty(Mono.error(new IllegalStateException("Invalid aggregate size")))
                    .doOnNext(
                        rows -> {
                          for (var row : rows) {
                            var pair = values.get(row.kind());
                            pair.age().set(row.age());
                            pair.drift().set(row.drift());
                          }
                          ready.set(rows.getFirst().ready() ? 1 : 0);
                          last.set(System.currentTimeMillis() / 1000);
                        })
                    .then())
        .timeout(Duration.ofSeconds(4))
        .onErrorResume(
            error -> {
              ready.set(0);
              return Mono.empty();
            });
  }
}
