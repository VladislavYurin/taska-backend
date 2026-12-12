package ru.taska.tenant;

import ru.taska.jobs.TenantWorkMetrics;
import ru.taska.jobs.TenantWorkMetrics.Lane;
import ru.taska.jobs.TenantWorkMetrics.Failure;
import java.time.OffsetDateTime;
import java.util.Set;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.r2dbc.connection.R2dbcTransactionManager;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.EnqueuePrivateDeliveryRequest;
import ru.taska.api.b2b.v1.NotificationDeliveryServiceGrpc;
import ru.taska.api.b2b.v1.PrivateDeliveryPurpose;
import ru.taska.api.b2b.v1.ReactorNotificationDeliveryServiceGrpc;
import ru.taska.api.b2b.v1.ReadTenantInvitationDeliveryRequest;
import ru.taska.capability.ManagedDomainReads;
import ru.taska.jobs.TenantWorkScheduler;

@Component
final class InvitationDeliveryWorker {
  private static final Logger LOG = LoggerFactory.getLogger(InvitationDeliveryWorker.class);
  private final DatabaseClient db;
  private final TenantWorkScheduler work;
  private final TransactionalOperator transactions;
  private final ObjectProvider<ManagedDomainReads> sources;

  private record Dispatch(
      UUID event,
      UUID tenant,
      UUID invitation,
      UUID secretRef,
      OffsetDateTime expires,
      boolean enqueued,
      int attempts) {}

  private record Result(boolean finished, OffsetDateTime sentAt) {}

  InvitationDeliveryWorker(DatabaseClient db, ObjectProvider<ManagedDomainReads> sources) {
    this.db = db;
    this.work = new TenantWorkScheduler(db, "INVITATION");
    this.transactions =
        TransactionalOperator.create(new R2dbcTransactionManager(db.getConnectionFactory()));
    this.sources = sources;
  }

  @Scheduled(fixedDelayString = "${taska.tenant.invitation-dispatch-millis:2000}")
  Mono<Void> poll() {
    return Mono.defer(
        () -> {
          var reads = sources.getIfAvailable();
          if (reads == null) return Mono.empty();
          return work.run(
                  8,
                  lease ->
                      lease
                          .fence(db)
                          .then(claim(lease))
                          .as(transactions::transactional)
                          .flatMap(
                              event ->
                                  (event.enqueued()
                                          ? updateDeliveryState(reads, event)
                                          : enqueue(reads, event))
                                      .timeout(java.time.Duration.ofSeconds(25))
                                      .switchIfEmpty(Mono.error(new IllegalStateException("Missing delivery receipt")))
                                      .materialize()
                                      .flatMap(
                                          signal -> {
                                            // A failed commit is not a second transport failure.
                                            var error = signal.getThrowable();
                                            if (error instanceof TenantWorkScheduler.LeaseLost)
                                              return Mono.error(error);
                                            return ack(lease, event, signal.get(), error);
                                          }))
                          .then(next(lease)))
              .then()
              .doOnError(error -> LOG.warn("Invitation work admission unavailable"));
        });
  }

  private static final String PENDING =
      """
      tenant_id=:tenant AND delivery_finished_at IS NULL AND work_failure IS NULL
      AND (expires_at>clock_timestamp() OR enqueued_at IS NOT NULL)
      """;

  private Mono<Dispatch> claim(TenantWorkScheduler.Lease lease) {
    return db.sql(
            """
            WITH due AS (
              SELECT event_id FROM taska.invitation_private_dispatch WHERE
            """
                + PENDING
                + """
                    AND next_attempt_at<=clock_timestamp()
                  ORDER BY next_attempt_at,event_id LIMIT 1 FOR UPDATE SKIP LOCKED
                )
                UPDATE taska.invitation_private_dispatch d SET work_epoch=:version
                FROM due WHERE d.event_id=due.event_id AND d.tenant_id=:tenant
                RETURNING d.event_id,d.tenant_id,d.invitation_id,d.secret_ref,d.expires_at,d.enqueued_at,d.technical_failures
                """)
        .bind("tenant", lease.tenantId())
        .bind("version", lease.version())
        .map(
            (row, metadata) ->
                new Dispatch(
                    row.get("event_id", UUID.class),
                    row.get("tenant_id", UUID.class),
                    row.get("invitation_id", UUID.class),
                    row.get("secret_ref", UUID.class),
                    row.get("expires_at", OffsetDateTime.class),
                    row.get("enqueued_at", OffsetDateTime.class) != null,
                    row.get("technical_failures", Integer.class)))
        .one();
  }

  private Mono<Void> next(TenantWorkScheduler.Lease lease) {
    return db.sql(
            "SELECT next_attempt_at FROM taska.invitation_private_dispatch WHERE "
                + PENDING
                + " ORDER BY next_attempt_at,event_id LIMIT 1")
        .bind("tenant", lease.tenantId())
        .map((r, m) -> r.get("next_attempt_at", OffsetDateTime.class).toInstant())
        .one()
        .doOnNext(lease::next)
        .then();
  }

  private Mono<Void> ack(
      TenantWorkScheduler.Lease lease, Dispatch event, Result result, Throwable error) {
    var failed = error != null;
    var refusal =
        failed
            && switch (io.grpc.Status.fromThrowable(error).getCode()) {
              case INVALID_ARGUMENT, PERMISSION_DENIED, FAILED_PRECONDITION, NOT_FOUND -> true;
              default -> false;
            };
    int failures = failed && !refusal ? event.attempts() + 1 : 0;
    var update =
        db.sql(
                """
                UPDATE taska.invitation_private_dispatch SET
                 enqueued_at=CASE WHEN :failed THEN enqueued_at ELSE COALESCE(enqueued_at,clock_timestamp()) END,
                 delivery_finished_at=CASE WHEN :finished THEN clock_timestamp() ELSE NULL END,
                 sent_at=:sent, technical_failures=CASE WHEN :refusal THEN technical_failures
                      WHEN :failed THEN technical_failures+1 ELSE 0 END,
                 work_failure=CASE WHEN :refusal THEN 'PERMANENT' WHEN :failures>=10 THEN 'QUARANTINED' ELSE NULL END,
                 next_attempt_at=clock_timestamp()+:delay*interval '1 millisecond'
                WHERE tenant_id=:tenant AND event_id=:event AND work_epoch=:version
                  AND technical_failures=:observed AND work_failure IS NULL AND delivery_finished_at IS NULL
                """)
            .bind("tenant", lease.tenantId())
            .bind("event", event.event())
            .bind("version", lease.version())
            .bind("failed", failed)
            .bind("finished", result != null && result.finished())
            .bind("observed", event.attempts())
            .bind("failures", failures)
            .bind("refusal", refusal)
            .bind("delay", failures > 0 ? TenantWorkScheduler.backoff(failures).toMillis() : 20000L);
    var complete =
        result == null || result.sentAt() == null
            ? update.bindNull("sent", OffsetDateTime.class)
            : update.bind("sent", result.sentAt());
    return lease.fence(db).then(complete.fetch().rowsUpdated()).as(transactions::transactional)
       .doOnNext(n->{
         if (n==1 && failed) lease.failure(refusal ? Failure.PERMANENT :
            failures >= TenantWorkScheduler.MAX_FAILURES ? Failure.QUARANTINED : Failure.RETRY,event.event());
       }).then();
  }

  private Mono<Result> enqueue(ManagedDomainReads reads, Dispatch d) {
    return reads
        .service(
            "NOTIFICATION_INGEST",
            "notification-service",
            NotificationDeliveryServiceGrpc.getEnqueueTenantPrivateMethod().getFullMethodName(),
            "enqueueTenantPrivateDelivery",
            d.tenant(),
            Set.of("notifications:publish"),
            c ->
                EnqueuePrivateDeliveryRequest.newBuilder()
                    .setContext(c)
                    .setEventId(d.event().toString())
                    .setIdentityId(d.invitation().toString())
                    .setSecretRef(d.secretRef().toString())
                    .setPurpose(PrivateDeliveryPurpose.TENANT_INVITATION)
                    .setExpiresAt(d.expires().toInstant().toString())
                    .build(),
            (q, auth) ->
                ReactorNotificationDeliveryServiceGrpc.newReactorStub(
                        reads.channel("notification-service"))
                    .withInterceptors(auth)
                    .enqueueTenantPrivate(q))
        .flatMap(
            receipt -> {
              if (!receipt.getEventId().equals(d.event().toString()))
                return Mono.error(
                    new IllegalStateException("Доставка вернула другой идентификатор события"));
              return Mono.just(new Result(false, null));
            });
  }

  private Mono<Result> updateDeliveryState(ManagedDomainReads reads, Dispatch d) {
    return reads
        .service(
            "NOTIFICATION_INGEST",
            "notification-service",
            NotificationDeliveryServiceGrpc.getReadTenantInvitationDeliveryMethod()
                .getFullMethodName(),
            "readTenantInvitationDelivery",
            d.tenant(),
            Set.of("notifications:receipt"),
            c ->
                ReadTenantInvitationDeliveryRequest.newBuilder()
                    .setContext(c)
                    .setEventId(d.event().toString())
                    .setIdentityId(d.invitation().toString())
                    .setSecretRef(d.secretRef().toString())
                    .build(),
            (q, auth) ->
                ReactorNotificationDeliveryServiceGrpc.newReactorStub(
                        reads.channel("notification-service"))
                    .withInterceptors(auth)
                    .readTenantInvitationDelivery(q))
        .flatMap(
            receipt ->
                switch (receipt.getState()) {
                  case PENDING -> Mono.just(new Result(false, null));
                  case TERMINATED -> Mono.just(new Result(true, null));
                  case DELIVERED -> {
                    var sent = OffsetDateTime.parse(receipt.getSentAt());
                    if (!sent.isBefore(d.expires())) {
                      LOG.warn(
                          "Получена квитанция отправки за пределами срока действия приглашения");
                      yield Mono.just(new Result(true, null));
                    }
                    yield Mono.just(new Result(true, sent));
                  }
                  default ->
                      Mono.error(
                          new IllegalStateException("Неизвестный результат доставки приглашения"));
                });
  }
}
