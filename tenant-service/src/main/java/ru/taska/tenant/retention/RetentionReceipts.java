package ru.taska.tenant.retention;

import java.time.OffsetDateTime;
import java.util.*;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.capability.ManagedDomainReads;

@Component
final class RetentionReceipts {
  private final DatabaseClient db;
  private final ObjectProvider<ManagedDomainReads> providers;
  private static final org.slf4j.Logger LOG =
      org.slf4j.LoggerFactory.getLogger(RetentionReceipts.class);

  RetentionReceipts(DatabaseClient db, ObjectProvider<ManagedDomainReads> providers) {
    this.db = db;
    this.providers = providers;
  }

  static RetentionReceipt receipt(Map<String, Object> r) {
    return RetentionReceipt.newBuilder()
        .setId(r.get("id").toString())
        .setCaseId(r.get("case_id").toString())
        .setDecisionId(r.get("decision_id").toString())
        .setEvent(r.get("action").toString())
        .setActorId(r.get("actor_id").toString())
        .setPolicyVersion((Long) r.get("policy_version"))
        .setSubjectId(r.get("subject_id").toString())
        .setOwner(r.get("owner_service").toString())
        .setDataset(r.get("dataset").toString())
        .setRecordId(r.get("record_id").toString())
        .setSourceVersion((Long) r.get("source_version"))
        .setStartEventAt(((OffsetDateTime) r.get("start_event_at")).toInstant().toString())
        .setEraseAfter(((OffsetDateTime) r.get("erase_after")).toInstant().toString())
        .addAllLegalBasis(List.of((String[]) r.get("legal_basis")))
        .setDisposition(r.get("disposition").toString())
        .build();
  }

  private Mono<Void> send(RetentionReceipt receipt) {
    return Mono.defer(
        () -> {
          var client = providers.getObject();
          return client
              .service(
                  "RETENTION",
                  "admin-service",
                  RetentionAuditServiceGrpc.getAppendMethod().getFullMethodName(),
                  "appendRetentionReceipt",
                  null,
                  Set.of("retention:audit"),
                  true,
                  c -> receipt.toBuilder().setContext(c).build(),
                  (q, headers) ->
                      ReactorRetentionAuditServiceGrpc.newReactorStub(
                              client.channel("admin-service"))
                          .withInterceptors(headers)
                          .append(q))
              .switchIfEmpty(
                  Mono.error(new IllegalStateException("Missing receipt acknowledgment")))
              .flatMap(
                  ack ->
                      db.sql(
                              "INSERT INTO taska.retention_deliveries(id) VALUES(:id) ON CONFLICT"
                                  + " DO NOTHING")
                          .bind("id", UUID.fromString(receipt.getId()))
                          .fetch()
                          .rowsUpdated())
              .then();
        });
  }

  Mono<Void> flush(UUID decision, String event) {
    return db.sql(
            """
            SELECT r.*,d.sent_at FROM taska.retention_receipts r LEFT JOIN taska.retention_deliveries d ON d.id=r.id
            WHERE decision_id=:decision AND action=:event
            """)
        .bind("decision", decision)
        .bind("event", event)
        .fetch()
        .one()
        .switchIfEmpty(Mono.error(new IllegalStateException("No local receipt")))
        .flatMap(r -> r.get("sent_at") == null ? send(receipt(r)) : Mono.empty());
  }

  @Scheduled(fixedDelayString = "${taska.retention.poll-interval:PT1M}")
  Mono<Void> drain() {
    return Mono.defer(
            () ->
                db.sql(
                        """
                        SELECT r.* FROM taska.retention_receipts r WHERE NOT EXISTS(
                          SELECT FROM taska.retention_deliveries d WHERE d.id=r.id)
                        ORDER BY r.created_at,r.id LIMIT 100
                        """)
                    .fetch()
                    .all()
                    .collectList()
                    .flatMapMany(reactor.core.publisher.Flux::fromIterable)
                    .concatMap(r -> send(receipt(r)))
                    .then())
        .onErrorResume(
            e -> {
              LOG.warn("Retention receipt delivery pending");
              return Mono.empty();
            });
  }

  @Scheduled(fixedDelayString = "P1D")
  Mono<Void> overdue() {
    return Mono.defer(
        () ->
            db.sql(
                    "SELECT count(*) AS n FROM taska.retention_holds WHERE state='ACTIVE' AND"
                        + " review_at<=now()")
                .map((r, m) -> r.get("n", Long.class))
                .one()
                .doOnNext(
                    n -> {
                      if (n > 0) LOG.warn("Retention case review overdue: {}", n);
                    })
                .then());
  }
}
