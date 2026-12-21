package ru.taska.jobs;

import io.r2dbc.spi.Row;
import io.r2dbc.spi.RowMetadata;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.Optional;
import java.util.UUID;
import java.util.function.BiFunction;
import java.util.function.Function;
import org.springframework.r2dbc.connection.R2dbcTransactionManager;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.publisher.Mono;

/**
 * One event per turn. The original source row remains authoritative, including its identity.
 * External publication is after the claim commits and before a separate, fenced ack.
 */
public final class TenantOutboxWorker<T> {
  private final DatabaseClient db;
  private final TransactionalOperator transactions;
  private final TenantWorkScheduler scheduler;
  private final BiFunction<Row, RowMetadata, T> mapping;
  private final Function<T, Mono<Void>> publish;
  private final String errorColumn;
  private final Route route;

  public enum Route {
    ALL,
    EVENTS,
    NOTIFICATIONS
  }

  private record Item<T>(UUID id, long epoch, int attempts, T value) {}

  private enum Outcome {
    DELIVERED,
    RETRY,
    PERMANENT,
    QUARANTINED
  }

  public TenantOutboxWorker(
      DatabaseClient db,
      BiFunction<Row, RowMetadata, T> mapping,
      Function<T, Mono<Void>> publish,
      boolean codeColumn) {
    this(db, mapping, publish, codeColumn, Route.ALL);
  }

  public TenantOutboxWorker(
      DatabaseClient db,
      BiFunction<Row, RowMetadata, T> mapping,
      Function<T, Mono<Void>> publish,
      boolean codeColumn,
      Route route) {
    this.db = db;
    this.route = route;
    this.transactions =
        TransactionalOperator.create(new R2dbcTransactionManager(db.getConnectionFactory()));
    this.scheduler = new TenantWorkScheduler(db, "OUTBOX");
    this.mapping = mapping;
    this.publish = publish;
    this.errorColumn = codeColumn ? "last_error_code" : "last_error_message";
  }

  public Mono<Integer> run(int concurrency) {
    return scheduler.run(
        concurrency,
        lease ->
            authorized(lease, claim(lease))
                .flatMap(
                    item ->
                        Mono.defer(
                                () ->
                                    item.value() == null
                                        ? Mono.<Void>error(
                                            new IllegalArgumentException("Invalid outbox row"))
                                        : publish.apply(item.value()))
                            .timeout(Duration.ofSeconds(30))
                            .thenReturn(Outcome.DELIVERED)
                            .onErrorResume(
                                error ->
                                    Mono.just(
                                        error instanceof IllegalArgumentException
                                            ? Outcome.PERMANENT
                                            : item.attempts() + 1
                                                    >= TenantWorkScheduler.MAX_FAILURES
                                                ? Outcome.QUARANTINED
                                                : Outcome.RETRY))
                            .flatMap(
                                result ->
                                    authorized(lease, ack(lease, item, result))
                                        .doOnSuccess(
                                            done -> {
                                              if (result != Outcome.DELIVERED)
                                                lease.failure(
                                                    switch (result) {
                                                      case RETRY -> TenantWorkMetrics.Failure.RETRY;
                                                      case PERMANENT ->
                                                          TenantWorkMetrics.Failure
                                                              .INVALID_ENVELOPE;
                                                      case QUARANTINED ->
                                                          TenantWorkMetrics.Failure.QUARANTINED;
                                                      default -> throw new IllegalStateException();
                                                    },
                                                    item.id());
                                            })))
                .then(authorized(lease, next(lease))));
  }

  private <R> Mono<R> authorized(TenantWorkScheduler.Lease lease, Mono<R> work) {
    return lease
        .fence(db)
        .then(
            db.sql(
                    "SELECT"
                        + " set_config('app.tenant_id',:tenant,true),set_config('app.actor_id','',true)")
                .bind("tenant", lease.tenantId().toString())
                .then())
        .then(work)
        .as(transactions::transactional);
  }

  private Mono<Item<T>> claim(TenantWorkScheduler.Lease lease) {
    return routed(db.sql(
            """
            WITH due AS (
              SELECT id FROM taska.outbox_events WHERE tenant_id=:tenant
               AND status IN ('NEW','PROCESSING') AND work_due_at<=clock_timestamp()
               AND ((:routeEvents AND NOT starts_with(event_type,:prefix))
                    OR (:routeNotifications AND starts_with(event_type,:prefix)))
               ORDER BY created_at,id LIMIT 1 FOR UPDATE SKIP LOCKED
            )
            UPDATE taska.outbox_events o SET status='PROCESSING', processing_started_at=clock_timestamp(),
               work_epoch=:version
            FROM due WHERE o.tenant_id=:tenant AND o.id=due.id RETURNING o.*
            """))
        .bind("tenant", lease.tenantId())
        .bind("version", lease.version())
        .map(
            (r, m) -> {
              UUID id = r.get("id", UUID.class);
              int attempts = r.get("attempts", Integer.class);
              T value;
              try {
                value = mapping.apply(r, m);
              } catch (IllegalArgumentException
                  | org.springframework.data.mapping.MappingException
                  | org.springframework.core.convert.ConversionException malformed) {
                // Never poison every later job or persist a decoder's payload-bearing exception.
                value = null;
              }
              return new Item<>(id, lease.version(), attempts, value);
            })
        .one();
  }

  private Mono<Void> ack(TenantWorkScheduler.Lease lease, Item<T> item, Outcome outcome) {
    long delay = outcome == Outcome.RETRY
        ? TenantWorkScheduler.backoff(item.attempts() + 1).toMillis()
        : 0L;
    var sql =
        db.sql(
                """
                UPDATE taska.outbox_events SET
                  status=CASE WHEN :done THEN 'PUBLISHED' WHEN :retry THEN 'NEW' ELSE 'FAILED' END,
                  published_at=CASE WHEN :done THEN clock_timestamp() ELSE NULL END,
                  processing_started_at=NULL,attempts=attempts+CASE WHEN :done THEN 0 ELSE 1 END,
                  work_due_at=CASE WHEN :retry THEN clock_timestamp()+:delay*interval '1 millisecond'
                                   ELSE work_due_at END,
                  %s=CASE WHEN :done THEN NULL ELSE :result END
                WHERE tenant_id=:tenant AND id=:item AND status='PROCESSING' AND work_epoch=:version
                """
                    .formatted(errorColumn))
            .bind("tenant", lease.tenantId())
            .bind("item", item.id())
            .bind("version", item.epoch())
            .bind("done", outcome == Outcome.DELIVERED)
            .bind("retry", outcome == Outcome.RETRY)
            .bind("delay", delay)
            .bind("result", outcome.name());
    return sql.fetch()
        .rowsUpdated()
        .filter(n -> n == 1L)
        .switchIfEmpty(Mono.error(new TenantWorkScheduler.LeaseLost()))
        .then();
  }

  private DatabaseClient.GenericExecuteSpec routed(DatabaseClient.GenericExecuteSpec query) {
    return query.bind("prefix", TenantNotificationTransport.PREFIX)
        .bind("routeEvents", route != Route.NOTIFICATIONS)
        .bind("routeNotifications", route != Route.EVENTS);
  }

  private Mono<Void> next(TenantWorkScheduler.Lease lease) {
    // У выключенного маршрута остаётся сигнал, чтобы его записи возобновились после включения.
    return routed(db.sql(
            """
            SELECT COALESCE(
              (SELECT work_due_at FROM taska.outbox_events
                WHERE tenant_id=:tenant AND status IN ('NEW','PROCESSING')
                  AND ((:routeEvents AND NOT starts_with(event_type,:prefix))
                       OR (:routeNotifications AND starts_with(event_type,:prefix)))
                ORDER BY work_due_at,created_at,id LIMIT 1),
              (SELECT GREATEST(work_due_at,clock_timestamp()+interval '5 minutes')
                 FROM taska.outbox_events WHERE tenant_id=:tenant AND status IN ('NEW','PROCESSING')
                ORDER BY work_due_at,created_at,id LIMIT 1)
            ) AS work_due_at
            """))
        .bind("tenant", lease.tenantId())
        .map((r, m) -> Optional.ofNullable(r.get("work_due_at", OffsetDateTime.class)))
        .one()
        .doOnNext(due -> due.ifPresent(value -> lease.next(value.toInstant())))
        .then();
  }
}
