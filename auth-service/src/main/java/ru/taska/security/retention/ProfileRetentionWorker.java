package ru.taska.security.retention;

import io.r2dbc.spi.ConnectionFactory;
import java.time.*;
import java.util.*;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.r2dbc.connection.R2dbcTransactionManager;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.capability.ManagedDomainReads;

@Component
@ConditionalOnProperty(name = "taska.b2b.sessions.enabled", havingValue = "true")
final class ProfileRetentionWorker {
  private static final org.slf4j.Logger LOG =
      org.slf4j.LoggerFactory.getLogger(ProfileRetentionWorker.class);
  private final DatabaseClient db;
  private final TransactionalOperator tx;
  private final ObjectProvider<ManagedDomainReads> providers;

  ProfileRetentionWorker(ConnectionFactory factory, ObjectProvider<ManagedDomainReads> providers) {
    db = DatabaseClient.create(factory);
    tx = TransactionalOperator.create(new R2dbcTransactionManager(factory));
    this.providers = providers;
  }

  Mono<RetentionResult> request(RetentionStep step) {
    return Mono.defer(
        () -> {
          var client = providers.getObject();
          return client.service(
              "RETENTION",
              "tenant-service",
              RetentionControlServiceGrpc.getProcessMethod().getFullMethodName(),
              "processRetentionStep",
              null,
              Set.of("retention:process"),
              true,
              c -> step.toBuilder().setContext(c).build(),
              (q, h) ->
                  ReactorRetentionControlServiceGrpc.newReactorStub(
                          client.channel("tenant-service"))
                      .withInterceptors(h)
                      .process(q));
        });
  }

  @Scheduled(fixedDelayString = "${taska.retention.poll-interval:PT1M}")
  Mono<Void> poll() {
    // Retry leases are local. Never hold a row lock while contacting another database.
    return Mono.defer(
        () ->
            db.sql(
                    """
                    WITH due AS (
                      SELECT id FROM taska.account_deletion_operations WHERE access_closed_at IS NOT NULL
                        AND retention_confirmed_at IS NULL AND retention_next_at<=clock_timestamp()
                        AND (state IN ('REMOVING_MEMBERSHIPS','ANONYMIZING','POLICY_HOLD') OR retention_applied_at IS NOT NULL)
                      ORDER BY retention_next_at,id LIMIT 64 FOR UPDATE SKIP LOCKED
                    )
                    UPDATE taska.account_deletion_operations o SET retention_next_at=clock_timestamp()+interval '10 minutes'
                      FROM due WHERE o.id=due.id RETURNING o.id
                    """)
                .map((r, m) -> r.get("id", UUID.class))
                .all()
                .collectList()
                .flatMapMany(Flux::fromIterable)
                .flatMap(
                    id ->
                        process(id)
                            .onErrorResume(
                                e -> {
                                  LOG.warn("Profile retention pending");
                                  return Mono.empty();
                                }),
                    4)
                .then());
  }

  Mono<Void> process(UUID operation) {
    return db.sql(
            """
            SELECT o.*,u.profile_version,(o.retention_snapshot->>'sourceVersion')::bigint AS original_version
              FROM taska.account_deletion_operations o JOIN taska.users u ON o.user_id=u.id
              WHERE o.id=:operation AND o.access_closed_at=u.account_deleted_at AND u.status='BLOCKED'
                AND o.retention_confirmed_at IS NULL AND o.steps->>'access'='CLOSED'
            """)
        .bind("operation", operation)
        .fetch()
        .one()
        .flatMap(
            row -> {
              boolean applied = row.get("retention_applied_at") != null;
              String subject = row.get("user_id").toString();
              Instant start = ((OffsetDateTime) row.get("access_closed_at")).toInstant();
              var step =
                  RetentionStep.newBuilder()
                      .setCaseId(operation.toString())
                      .setSubjectId(subject)
                      .setRecordId(subject)
                      .setDataset("deleted_account_profile")
                      .setAnchor("ACCOUNT_TOMBSTONED_AT")
                      .setConfirmed(true)
                      .setStartEventAt(start.toString())
                      .setSourceVersion(
                          (Long) row.get(applied ? "original_version" : "profile_version"));
              if (applied)
                return confirm(
                    step.setDecisionId(row.get("retention_decision_id").toString())
                        .setPolicyVersion((Long) row.get("retention_policy_version"))
                        .setHoldVersion((Long) row.get("retention_hold_version"))
                        .build());
              var snapshot = step.setPhase(RetentionStep.Phase.SNAPSHOT).build();
              return request(snapshot)
                  .flatMap(
                      result -> {
                        boolean eligible =
                            "ANONYMIZING".equals(row.get("state"))
                                && "DUE".equals(result.getState());
                        if ("DUE".equals(result.getState()) && !eligible)
                          LOG.warn("Overdue profile waiting for membership cleanup");
                        return save(snapshot, result, eligible)
                            .flatMap(
                                saved -> {
                                  if (saved != 1 || !eligible) return Mono.empty();
                                  var command =
                                      step.setPhase(RetentionStep.Phase.ADMIT)
                                          .setPolicyVersion(result.getPolicyVersion())
                                          .setHoldVersion(result.getHoldVersion())
                                          .build();
                                  return request(command)
                                      .flatMap(
                                          grant -> {
                                            if (!"ADMITTED".equals(grant.getState()))
                                              return save(snapshot, grant, false).then();
                                            if (!"ANONYMIZE".equals(grant.getDisposition())
                                                || grant.getPolicyVersion()
                                                    != result.getPolicyVersion()
                                                || grant.getHoldVersion() != result.getHoldVersion()
                                                || !grant
                                                    .getDeadline()
                                                    .equals(result.getDeadline()))
                                              return Mono.error(
                                                  new IllegalStateException(
                                                      "Mismatched retention decision"));
                                            var authorized =
                                                command.toBuilder()
                                                    .setDecisionId(grant.getDecisionId())
                                                    .build();
                                            return apply(
                                                    authorized, Instant.parse(grant.getDeadline()))
                                                .then(Mono.defer(() -> confirm(authorized)));
                                          });
                                });
                      });
            });
  }

  private Mono<Long> save(RetentionStep step, RetentionResult result, boolean eligible) {
    return db.sql(
            """
            UPDATE taska.account_deletion_operations SET retention_policy_version=:policy, retention_hold_version=:generation,
              retention_snapshot=jsonb_build_object('dataset','deleted_account_profile','sourceVersion',:source::bigint,
                 'startEventAt',:start::text,'eraseAfter',:deadline::text,'reason',:reason::text,'state',:state::text),
              retention_next_at=CASE WHEN :eligible THEN clock_timestamp()+interval '10 minutes'
                WHEN :state='PENDING' THEN least(clock_timestamp()+interval '24 hours',CAST(NULLIF(:deadline,'') AS timestamptz))
                ELSE clock_timestamp()+interval '24 hours' END
            WHERE id=:operation AND user_id=:subject AND access_closed_at=:time AND retention_applied_at IS NULL
            """)
        .bind("source", step.getSourceVersion())
        .bind("start", step.getStartEventAt())
        .bind("deadline", result.getDeadline())
        .bind("reason", result.getReason())
        .bind("state", result.getState())
        .bind("eligible", eligible)
        .bind("policy", result.getPolicyVersion())
        .bind("generation", result.getHoldVersion())
        .bind("operation", UUID.fromString(step.getCaseId()))
        .bind("subject", UUID.fromString(step.getSubjectId()))
        .bind("time", Instant.parse(step.getStartEventAt()))
        .fetch()
        .rowsUpdated();
  }

  private Mono<Void> apply(RetentionStep step, Instant deadline) {
    UUID subject = UUID.fromString(step.getSubjectId());
    return tx.transactional(
        db.sql(
                """
                SELECT u.id FROM taska.users u JOIN taska.account_deletion_operations o ON u.id=o.user_id
                WHERE u.id=:subject AND o.id=:operation AND u.account_deleted_at=o.access_closed_at AND u.account_deleted_at=:start
                  AND u.status='BLOCKED' AND u.profile_version=:source AND o.retention_policy_version=:policy
                  AND o.retention_hold_version=:generation AND (o.retention_snapshot->>'sourceVersion')::bigint=:source
                  AND o.state='ANONYMIZING' AND o.steps->>'access'='CLOSED' AND o.retention_applied_at IS NULL
                  AND clock_timestamp()>=:deadline AND u.account_deleted_at+interval '720 hours'=:deadline
                FOR UPDATE OF u,o
                """)
            .bind("subject", subject)
            .bind("operation", UUID.fromString(step.getCaseId()))
            .bind("source", step.getSourceVersion())
            .bind("start", Instant.parse(step.getStartEventAt()))
            .bind("policy", step.getPolicyVersion())
            .bind("generation", step.getHoldVersion())
            .bind("deadline", deadline)
            .fetch()
            .one()
            .switchIfEmpty(Mono.error(new IllegalStateException("Stale profile")))
            .flatMap(
                row ->
                    db.sql("DELETE FROM taska.credentials WHERE user_id=:subject")
                        .bind("subject", subject)
                        .fetch()
                        .rowsUpdated())
            .then(
                db.sql(
                        """
                        UPDATE taska.users SET display_name='Удалённый пользователь',email=gen_random_uuid()::text||'@deleted.invalid',
                           email_verified_at=NULL,profile_version=profile_version+1,contact_version=contact_version+1,
                           auth_version=auth_version+1,updated_at=clock_timestamp() WHERE id=:subject AND status='BLOCKED'
                        """)
                    .bind("subject", subject)
                    .fetch()
                    .rowsUpdated())
            .flatMap(
                n ->
                    n == 1
                        ? db.sql(
                                """
                                UPDATE taska.account_deletion_operations SET retention_decision_id=:id,retention_applied_at=clock_timestamp(),
                                   steps=steps||'{"profileRetention":"ANONYMIZED"}'::jsonb WHERE id=:operation AND user_id=:subject
                                """)
                            .bind("id", UUID.fromString(step.getDecisionId()))
                            .bind("operation", UUID.fromString(step.getCaseId()))
                            .bind("subject", subject)
                            .fetch()
                            .rowsUpdated()
                        : Mono.just(0L))
            .flatMap(
                n ->
                    n == 1
                        ? Mono.<Void>empty()
                        : Mono.error(new IllegalStateException("Profile checkpoint missing"))));
  }

  private Mono<Void> confirm(RetentionStep step) {
    return request(step.toBuilder().setPhase(RetentionStep.Phase.CONFIRM).build())
        .filter(
            r -> "APPLIED".equals(r.getState()) && r.getDecisionId().equals(step.getDecisionId()))
        .switchIfEmpty(Mono.error(new IllegalStateException("Confirmation pending")))
        .flatMap(
            result ->
                db.sql(
                        """
                        UPDATE taska.account_deletion_operations SET retention_confirmed_at=clock_timestamp()
                        WHERE id=:operation AND user_id=:subject AND retention_decision_id=:id AND retention_confirmed_at IS NULL
                        """)
                    .bind("operation", UUID.fromString(step.getCaseId()))
                    .bind("subject", UUID.fromString(step.getSubjectId()))
                    .bind("id", UUID.fromString(step.getDecisionId()))
                    .fetch()
                    .rowsUpdated())
        .then();
  }
}
