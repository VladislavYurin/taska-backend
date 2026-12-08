package ru.taska.security.account;

import java.time.*;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.capability.ManagedDomainReads;

/** Leased local outbox; stable event/handle survives a lost remote admission response. */
@Component
@ConditionalOnProperty(name = "taska.b2b.sessions.enabled", havingValue = "true")
public class EmailChangeOutbox {
  private final DatabaseClient db;
  private final ObjectProvider<ManagedDomainReads> reads;
  private final AccountSecurityKeys secrets;
  private final boolean enabled;
  private final AtomicBoolean running = new AtomicBoolean();

  public EmailChangeOutbox(
      DatabaseClient db,
      ObjectProvider<ManagedDomainReads> reads,
      AccountSecurityKeys secrets,
      @Value("${taska.b2b.account-security.dispatch-enabled:false}") boolean enabled) {
    this.db = db;
    this.reads = reads;
    this.secrets = secrets;
    this.enabled = enabled;
  }

  public Mono<Integer> run() {
    return Mono.defer(
        () -> {
          var client = reads.getIfAvailable();
          if (client == null) return Mono.error(EmailChangeStore.error("DEPENDENCY_UNAVAILABLE"));
          UUID lease = UUID.randomUUID();
          return db.sql(
                  "WITH due AS (SELECT id FROM taska.email_change_outbox WHERE delivered_at IS"
                      + " NULL AND expires_at>now() AND next_attempt_at<=now() AND (lease_until IS"
                      + " NULL OR lease_until<now()) ORDER BY created_at,id LIMIT 10 FOR UPDATE"
                      + " SKIP LOCKED) UPDATE taska.email_change_outbox o SET"
                      + " lease_id=:lease,lease_until=now()+interval '60 seconds' FROM due WHERE"
                      + " o.id=due.id RETURNING o.*")
              .bind("lease", lease)
              .fetch()
              .all()
              .collectList()
              .flatMap(
                  rows ->
                      Flux.fromIterable(rows)
                          .concatMap(
                              row ->
                                  send(client, row)
                                      .then(finish(row, lease, true))
                                      .onErrorResume(error -> finish(row, lease, false)))
                          .then(Mono.just(rows.size())));
        });
  }

  private Mono<?> send(ManagedDomainReads client, Map<String, Object> row) {
    if (!"EMAIL_CHANGED".equals(row.get("kind"))) {
      String ref = row.get("secret_ref").toString();
      return client.service(
          "NOTIFICATION_INGEST",
          "notification-service",
          NotificationDeliveryServiceGrpc.getEnqueueAccountPrivateMethod().getFullMethodName(),
          "enqueueAccountPrivateDelivery",
          null,
          Set.of("notifications:publish"),
          c ->
              EnqueuePrivateDeliveryRequest.newBuilder()
                  .setContext(c)
                  .setEventId(row.get("id").toString())
                  .setIdentityId(ref)
                  .setSecretRef(ref)
                  .setPurpose(PrivateDeliveryPurpose.valueOf((String) row.get("kind")))
                  .setExpiresAt(
                      ((java.time.OffsetDateTime) row.get("expires_at")).toInstant().toString())
                  .build(),
          (q, auth) ->
              ReactorNotificationDeliveryServiceGrpc.newReactorStub(
                      client.channel("notification-service"))
                  .withDeadlineAfter(5, TimeUnit.SECONDS)
                  .withInterceptors(auth)
                  .enqueueAccountPrivate(q));
    }
    return client.service(
        "NOTIFICATION_INGEST",
        "notification-service",
        NotificationIngressServiceGrpc.getPublishAccountEventMethod().getFullMethodName(),
        "publishAccountNotificationEvent",
        null,
        Set.of("notifications:publish"),
        c ->
            NotificationEventRequest.newBuilder()
                .setContext(c)
                .setEventJson((String) row.get("event_json"))
                .build(),
        (q, auth) ->
            ReactorNotificationIngressServiceGrpc.newReactorStub(
                    client.channel("notification-service"))
                .withDeadlineAfter(5, TimeUnit.SECONDS)
                .withInterceptors(auth)
                .publishAccountEvent(q));
  }

  private Mono<Void> finish(Map<String, Object> row, UUID lease, boolean success) {
    return db.sql(
            success
                ? "UPDATE taska.email_change_outbox SET"
                    + " delivered_at=now(),lease_until=NULL,lease_id=NULL WHERE id=:id AND"
                    + " lease_id=:lease AND lease_until>now()"
                : "UPDATE taska.email_change_outbox SET"
                    + " attempts=attempts+1,next_attempt_at=now()+interval '1"
                    + " second'*least(300,5*(attempts+1)),lease_until=NULL,lease_id=NULL WHERE"
                    + " id=:id AND lease_id=:lease AND lease_until>now()")
        .bind("id", row.get("id"))
        .bind("lease", lease)
        .fetch()
        .rowsUpdated()
        .then();
  }

  @Scheduled(fixedDelayString = "${taska.b2b.account-security.dispatch-delay:30000}")
  public void scheduled() {
    if (!enabled || !secrets.configured() || !running.compareAndSet(false, true)) return;
    run()
        .timeout(Duration.ofSeconds(55))
        .doFinally(ignored -> running.set(false))
        .subscribe(
            ignored -> {},
            error ->
                org.slf4j.LoggerFactory.getLogger(EmailChangeOutbox.class)
                    .warn("Email change delivery unavailable"));
  }
}
