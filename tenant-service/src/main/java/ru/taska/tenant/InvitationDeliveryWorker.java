package ru.taska.tenant;

import java.time.OffsetDateTime;
import java.util.Set;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.EnqueuePrivateDeliveryRequest;
import ru.taska.api.b2b.v1.NotificationDeliveryServiceGrpc;
import ru.taska.api.b2b.v1.PrivateDeliveryPurpose;
import ru.taska.api.b2b.v1.ReactorNotificationDeliveryServiceGrpc;
import ru.taska.api.b2b.v1.ReadTenantInvitationDeliveryRequest;
import ru.taska.capability.ManagedDomainReads;

@Component
final class InvitationDeliveryWorker {
  private static final Logger LOG = LoggerFactory.getLogger(InvitationDeliveryWorker.class);
  private final DatabaseClient db;
  private final ObjectProvider<ManagedDomainReads> sources;

  private record Dispatch(
      UUID event, UUID tenant, UUID invitation, UUID secretRef, OffsetDateTime expires,
      boolean enqueued) {}

  InvitationDeliveryWorker(DatabaseClient db, ObjectProvider<ManagedDomainReads> sources) {
    this.db = db;
    this.sources = sources;
  }

  @Scheduled(fixedDelayString = "${taska.tenant.invitation-dispatch-millis:2000}")
  Mono<Void> poll() {
    return Mono.defer(() -> {
      var reads = sources.getIfAvailable();
      if (reads == null) return Mono.empty();
      return db.sql("""
              WITH due AS (
                SELECT event_id FROM taska.invitation_private_dispatch
                WHERE delivery_finished_at IS NULL
                    AND (expires_at>clock_timestamp() OR enqueued_at IS NOT NULL)
                    AND next_attempt_at<=clock_timestamp()
                ORDER BY next_attempt_at,event_id LIMIT 32 FOR UPDATE SKIP LOCKED
              )
              UPDATE taska.invitation_private_dispatch d
              SET next_attempt_at=clock_timestamp()+interval '20 seconds'
              FROM due WHERE d.event_id=due.event_id
              RETURNING d.event_id,d.tenant_id,d.invitation_id,d.secret_ref,d.expires_at,d.enqueued_at
              """).map((row, metadata) -> new Dispatch(row.get("event_id", UUID.class),
                  row.get("tenant_id", UUID.class), row.get("invitation_id", UUID.class),
                  row.get("secret_ref", UUID.class), row.get("expires_at", OffsetDateTime.class),
                  row.get("enqueued_at", OffsetDateTime.class) != null))
          .all().collectList()
          .flatMapMany(Flux::fromIterable)
          .flatMap(event -> (event.enqueued() ? updateDeliveryState(reads, event) : enqueue(reads, event))
              .doOnError(error -> LOG.warn("Проверка доставки приглашения будет повторена"))
              .onErrorComplete(), 8)
          .then();
    });
  }

  private Mono<Void> enqueue(ManagedDomainReads reads, Dispatch d) {
    return reads.service(
            "NOTIFICATION_INGEST", "notification-service",
            NotificationDeliveryServiceGrpc.getEnqueueTenantPrivateMethod().getFullMethodName(),
            "enqueueTenantPrivateDelivery", d.tenant(), Set.of("notifications:publish"),
            c -> EnqueuePrivateDeliveryRequest.newBuilder().setContext(c)
                .setEventId(d.event().toString()).setIdentityId(d.invitation().toString())
                .setSecretRef(d.secretRef().toString()).setPurpose(PrivateDeliveryPurpose.TENANT_INVITATION)
                .setExpiresAt(d.expires().toInstant().toString()).build(),
            (q, auth) -> ReactorNotificationDeliveryServiceGrpc
                .newReactorStub(reads.channel("notification-service"))
                .withInterceptors(auth).enqueueTenantPrivate(q))
        .flatMap(receipt -> {
          if (!receipt.getEventId().equals(d.event().toString()))
            return Mono.error(new IllegalStateException("Доставка вернула другой идентификатор события"));
          return db.sql("""
              UPDATE taska.invitation_private_dispatch SET enqueued_at=coalesce(enqueued_at,clock_timestamp())
              WHERE event_id=:event
              """).bind("event", d.event()).fetch().rowsUpdated().then();
        });
  }
  private Mono<Void> updateDeliveryState(ManagedDomainReads reads, Dispatch d) {
    return reads.service(
            "NOTIFICATION_INGEST", "notification-service",
            NotificationDeliveryServiceGrpc.getReadTenantInvitationDeliveryMethod().getFullMethodName(),
            "readTenantInvitationDelivery", d.tenant(), Set.of("notifications:receipt"),
            c -> ReadTenantInvitationDeliveryRequest.newBuilder().setContext(c)
                .setEventId(d.event().toString()).setIdentityId(d.invitation().toString())
                .setSecretRef(d.secretRef().toString()).build(),
            (q, auth) -> ReactorNotificationDeliveryServiceGrpc
                .newReactorStub(reads.channel("notification-service"))
                .withInterceptors(auth).readTenantInvitationDelivery(q))
        .flatMap(receipt -> switch (receipt.getState()) {
          case PENDING -> Mono.empty();
          case TERMINATED -> finish(d, null);
          case DELIVERED -> {
            var sent = OffsetDateTime.parse(receipt.getSentAt());
            if (!sent.isBefore(d.expires())) {
              LOG.warn("Получена квитанция отправки за пределами срока действия приглашения");
              yield finish(d, null);
            }
            yield finish(d, sent);
          }
          default -> Mono.error(new IllegalStateException("Неизвестный результат доставки приглашения"));
        });
  }

  private Mono<Void> finish(Dispatch d, OffsetDateTime sent) {
    var update = db.sql("""
        UPDATE taska.invitation_private_dispatch
        SET delivery_finished_at=clock_timestamp(),sent_at=:sent
        WHERE event_id=:event AND delivery_finished_at IS NULL
        """).bind("event", d.event());
    return (sent == null ? update.bindNull("sent", OffsetDateTime.class) : update.bind("sent", sent))
        .fetch().rowsUpdated().then();
  }

}
