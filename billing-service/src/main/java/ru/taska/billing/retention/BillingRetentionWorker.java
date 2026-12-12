package ru.taska.billing.retention;

import static ru.taska.billing.retention.AccountingEvidence.*;

import com.google.protobuf.InvalidProtocolBufferException;
import io.r2dbc.spi.ConnectionFactory;
import java.security.PublicKey;
import java.time.*;
import java.util.*;
import java.util.function.Function;
import org.springframework.r2dbc.connection.R2dbcTransactionManager;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.RetentionResult;
import ru.taska.api.b2b.v1.RetentionStep;

/** Holds a local row lock only during the final, version-checked owner transaction. */
final class BillingRetentionWorker {
  enum Outcome {
    HELD,
    PENDING,
    APPLIED
  }

  private final DatabaseClient db;
  private final TransactionalOperator tx;
  private final PublicKey authority;
  private final Function<RetentionStep, Mono<RetentionResult>> control;

  private record Row(
      Source source, UUID decision, byte[] checkpoint, boolean confirmed, Instant now) {}

  private static final String FIND =
      """
      SELECT source_version,evidence,signature,copy_hash,decision_id,checkpoint,confirmed_at,clock_timestamp() AS db_now
      FROM taska.billing_retention_archive
      WHERE tenant_id=:tenant AND dataset=:dataset AND record_id=:record AND case_id=:caseId
      """;

  BillingRetentionWorker(
      ConnectionFactory job,
      PublicKey authority,
      Function<RetentionStep, Mono<RetentionResult>> control) {
    this.db = DatabaseClient.create(job);
    this.tx = TransactionalOperator.create(new R2dbcTransactionManager(job));
    this.authority = authority;
    this.control = control;
  }

  private <T> Mono<T> scoped(Scope scope, Mono<T> work) {
    return tx.transactional(
        db.sql(
                """
                SELECT set_config('app.tenant_id',:tenant,true) AS scope
                WHERE current_user='taska_billing_job'
                """)
            .bind("tenant", scope.tenant().toString())
            .map((r, m) -> r.get("scope", String.class))
            .one()
            .filter(scope.tenant().toString()::equals)
            .switchIfEmpty(Mono.error(new IllegalStateException("Owner role required")))
            .then(work));
  }

  private DatabaseClient.GenericExecuteSpec query(String sql, Scope key) {
    return db.sql(sql)
        .bind("tenant", key.tenant())
        .bind("record", key.recordId())
        .bind("caseId", key.caseId())
        .bind("dataset", key.dataset());
  }

  private Mono<Row> read(Scope key, boolean lock) {
    return query(FIND + (lock ? " FOR UPDATE" : ""), key)
        .map(
            (r, m) ->
                new Row(
                    new Source(
                        key,
                        r.get("source_version", Long.class),
                        r.get("copy_hash", String.class),
                        r.get("evidence", String.class),
                        r.get("signature", byte[].class)),
                    r.get("decision_id", UUID.class),
                    r.get("checkpoint", byte[].class),
                    r.get("confirmed_at") != null,
                    r.get("db_now", OffsetDateTime.class).toInstant()))
        .one();
  }

  Mono<Outcome> process(Scope key) {
    return Mono.defer(() -> scoped(key, read(key, false)))
        .flatMap(
            row -> {
              if (row.confirmed) return Mono.just(Outcome.APPLIED);
              if (row.checkpoint != null) return confirm(key, row);
              var plan = verify(row.source, authority);
              if (plan.isEmpty()) return Mono.just(Outcome.HELD);
              return decide(key, row, plan.get());
            })
        .defaultIfEmpty(Outcome.HELD);
  }

  private Mono<Outcome> decide(Scope key, Row original, Plan expected) {
    return control
        .apply(expected.step())
        .flatMap(
            snapshot -> {
              if ("PENDING".equals(snapshot.getState())) return Mono.just(Outcome.PENDING);
              if (!"DUE".equals(snapshot.getState())
                  || !consistent(snapshot, expected)
                  || original.now.isBefore(expected.deadline())) return Mono.just(Outcome.HELD);
              var request =
                  expected.step().toBuilder()
                      .setPhase(RetentionStep.Phase.ADMIT)
                      .setPolicyVersion(snapshot.getPolicyVersion())
                      .setHoldVersion(snapshot.getHoldVersion())
                      .build();
              return control
                  .apply(request)
                  .flatMap(receipt -> admit(key, original, expected, request, receipt));
            });
  }

  private Mono<Outcome> admit(
      Scope key, Row original, Plan expected, RetentionStep request, RetentionResult receipt) {
    if (!"ADMITTED".equals(receipt.getState())
        || !consistent(receipt, expected)
        || receipt.getPolicyVersion() != request.getPolicyVersion()
        || receipt.getHoldVersion() != request.getHoldVersion()) return Mono.just(Outcome.HELD);
    var id = UUID.fromString(receipt.getDecisionId());
    var checkpoint =
        request.toBuilder()
            .setDecisionId(id.toString())
            .setPhase(RetentionStep.Phase.CONFIRM)
            .build();
    return scoped(
            key,
            read(key, true)
                .flatMap(
                    current -> {
                      if (current.checkpoint != null
                          || current.now.isBefore(expected.deadline())
                          || !Arrays.equals(current.source.message(), original.source.message())
                          || verify(current.source, authority).filter(expected::equals).isEmpty())
                        return Mono.empty();
                      return query(
                              """
                              UPDATE taska.billing_retention_archive SET sealed_copy=NULL, decision_id=:decision,
                                  checkpoint=:checkpoint, applied_at=clock_timestamp()
                              WHERE tenant_id=:tenant AND dataset=:dataset AND record_id=:record AND case_id=:caseId
                                  AND source_version=:version AND applied_at IS NULL AND clock_timestamp()>=:deadline
                              """,
                              key)
                          .bind("decision", id)
                          .bind("checkpoint", checkpoint.toByteArray())
                          .bind("version", request.getSourceVersion())
                          .bind("deadline", expected.deadline())
                          .fetch()
                          .rowsUpdated()
                          .filter(n -> n == 1)
                          .flatMap(n -> read(key, false));
                    }))
        .flatMap(row -> confirm(key, row));
  }

  private static boolean consistent(RetentionResult result, Plan plan) {
    return result.getPolicyVersion() > 0
        && result.getHoldVersion() >= 0
        && "ERASE".equals(result.getDisposition())
        && plan.deadline().toString().equals(result.getDeadline());
  }

  private Mono<Outcome> confirm(Scope key, Row row) {
    final RetentionStep saved;
    try {
      saved = RetentionStep.parseFrom(row.checkpoint);
    } catch (InvalidProtocolBufferException e) {
      return Mono.error(new IllegalStateException("Invalid checkpoint"));
    }
    if (saved.hasContext()
        || saved.getPhase() != RetentionStep.Phase.CONFIRM
        || !saved.getDecisionId().equals(row.decision.toString())
        || saved.getSourceVersion() != row.source.version()
        || !saved.getCaseId().equals(key.caseId().toString())
        || !saved.getDataset().equals(key.dataset())
        || !saved.getSubjectId().equals(key.tenant().toString())
        || !saved.getRecordId().equals(key.recordId().toString()))
      return Mono.error(new IllegalStateException("Mismatched checkpoint"));
    return control
        .apply(saved)
        .filter(
            r -> "APPLIED".equals(r.getState()) && saved.getDecisionId().equals(r.getDecisionId()))
        .switchIfEmpty(Mono.error(new IllegalStateException("Confirmation pending")))
        .flatMap(
            r ->
                scoped(
                    key,
                    query(
                            """
                            UPDATE taska.billing_retention_archive SET confirmed_at=clock_timestamp()
                            WHERE tenant_id=:tenant AND dataset=:dataset AND record_id=:record AND case_id=:caseId
                              AND source_version=:version AND decision_id=:decision AND confirmed_at IS NULL
                            """,
                            key)
                        .bind("version", saved.getSourceVersion())
                        .bind("decision", row.decision)
                        .fetch()
                        .rowsUpdated()
                        .filter(n -> n == 1)
                        .map(n -> Outcome.APPLIED)));
  }
}
