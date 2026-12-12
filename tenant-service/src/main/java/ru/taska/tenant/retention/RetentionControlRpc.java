package ru.taska.tenant.retention;

import io.r2dbc.spi.ConnectionFactory;
import java.time.Instant;
import java.util.*;
import org.springframework.grpc.server.service.GrpcService;
import org.springframework.r2dbc.connection.R2dbcTransactionManager;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.security.tenant.*;

@GrpcService
public final class RetentionControlRpc
    extends ReactorRetentionControlServiceGrpc.RetentionControlServiceImplBase {
  private static final Set<String> OWNERS =
      Set.of(
          "auth-service",
          "admin-service",
          "billing-service",
          "platform-operations",
          "security-operations",
          "observability",
          "legal-operations",
          "resource-owner-service");
  private final DatabaseClient db;
  private final TransactionalOperator tx;
  private final RetentionConfiguration config;
  private final RetentionReceipts receipts;

  public RetentionControlRpc(
      ConnectionFactory factory, RetentionConfiguration config, RetentionReceipts receipts) {
    db = DatabaseClient.create(factory);
    tx = TransactionalOperator.create(new R2dbcTransactionManager(factory));
    this.config = config;
    this.receipts = receipts;
  }

  @Override
  public Mono<RetentionResult> process(Mono<RetentionStep> request) {
    return RpcContextBridge.inbound(
            RetentionAuthority.issuer("processRetentionStep", "retention:process", OWNERS)
                .flatMap(owner -> request.flatMap(q -> process(owner, q))))
        .onErrorMap(
            e -> !(e instanceof io.grpc.StatusRuntimeException),
            e -> io.grpc.Status.FAILED_PRECONDITION.asRuntimeException());
  }

  private static RetentionResult held(String reason) {
    return RetentionResult.newBuilder().setState("HELD").setReason(reason).build();
  }

  private record Target(
      UUID subject,
      UUID record,
      UUID caseId,
      String owner,
      String dataset,
      long version,
      String hash,
      RetentionPolicy.Facts facts) {
    static Target parse(String owner, RetentionStep step) {
      if (!step.getUnknownFields().asMap().isEmpty()
          || step.getSourceVersion() < 1
          || step.getExtensionsCount() > 4
          || !Set.of(
                  RetentionStep.Phase.SNAPSHOT,
                  RetentionStep.Phase.ADMIT,
                  RetentionStep.Phase.CONFIRM)
              .contains(step.getPhase())) throw new IllegalArgumentException();
      UUID subject = UUID.fromString(step.getSubjectId()),
          record = UUID.fromString(step.getRecordId());
      if ("deleted_account_profile".equals(step.getDataset()) && !subject.equals(record))
        throw new IllegalArgumentException();
      var extensions = new TreeMap<String, Instant>();
      step.getExtensionsMap().forEach((key, value) -> extensions.put(key, Instant.parse(value)));
      var start = Instant.parse(step.getStartEventAt());
      var book =
          step.getBookId().isEmpty()
              ? null
              : new RetentionPolicy.Book(
                  UUID.fromString(step.getBookId()),
                  UUID.fromString(step.getFiscalPeriodId()),
                  step.getClosingRevision(),
                  start,
                  UUID.fromString(step.getSourceEvidenceRef()),
                  step.getBookClosed());
      var facts =
          new RetentionPolicy.Facts(
              owner,
              step.getDataset(),
              step.getAnchor(),
              start,
              step.getConfirmed(),
              step.getExtensionsVerified(),
              extensions,
              book,
              step.getLegalCase().isEmpty() ? null : UUID.fromString(step.getLegalCase()),
              step.getOssApplies());
      var normalized =
          step.toBuilder()
              .clearContext()
              .clearPhase()
              .clearDecisionId()
              .clearPolicyVersion()
              .clearHoldVersion()
              .clearExtensions()
              .putAllExtensions(new TreeMap<>(step.getExtensionsMap()))
              .build();
      try {
        String hash =
            HexFormat.of()
                .formatHex(
                    java.security.MessageDigest.getInstance("SHA-256")
                        .digest(normalized.toByteArray()));
        return new Target(
            subject,
            record,
            UUID.fromString(step.getCaseId()),
            owner,
            step.getDataset(),
            step.getSourceVersion(),
            hash,
            facts);
      } catch (java.security.NoSuchAlgorithmException e) {
        throw new IllegalStateException(e);
      }
    }
  }

  Mono<RetentionResult> process(String owner, RetentionStep step) {
    return Mono.defer(
        () -> {
          var target = Target.parse(owner, step);
          // A second statement observes a hold committed by the previous lock owner.
          return tx.transactional(
                  db.sql("SELECT pg_advisory_xact_lock(hashtextextended(:id,0))")
                      .bind("id", target.subject.toString())
                      .fetch()
                      .rowsUpdated()
                      .then(
                          Mono.defer(
                              () ->
                                  step.getPhase() == RetentionStep.Phase.CONFIRM
                                      ? confirm(target, step)
                                      : config.current().flatMap(v -> evaluate(target, step, v))))
                      .onErrorMap(IllegalStateException.class, e -> new MissingPolicy()))
              .onErrorReturn(MissingPolicy.class, held("POLICY_NOT_CONFIGURED"))
              .flatMap(
                  r -> {
                    if (r.getDecisionId().isBlank()) return Mono.just(r);
                    // Local commits precede external acknowledgement. A failed send is safely
                    // replayable.
                    String event =
                        r.getState().equals("APPLIED") ? "RETENTION_APPLIED" : "RETENTION_DECISION";
                    return receipts.flush(UUID.fromString(r.getDecisionId()), event).thenReturn(r);
                  });
        });
  }

  private static final class MissingPolicy extends RuntimeException {}

  private Mono<RetentionResult> evaluate(
      Target target, RetentionStep step, RetentionConfiguration.Version version) {
    var d = version.policy().evaluate(target.facts, version.now());
    if (d.deadline() == null) return Mono.just(held(d.reason()));
    return db.sql(
            """
            SELECT COALESCE(max(version),0) AS generation, COALESCE(bool_or(state='ACTIVE'),false) AS active
            FROM taska.retention_holds WHERE subject_id=:subject AND owner_service=:owner
              AND record_refs @> jsonb_build_array(jsonb_build_object('dataset',:dataset::text,'recordId',:record::text))
            """)
        .bind("subject", target.subject)
        .bind("owner", target.owner)
        .bind("dataset", target.dataset)
        .bind("record", target.record.toString())
        .fetch()
        .one()
        .flatMap(
            holds -> {
              long generation = (Long) holds.get("generation");
              var result =
                  RetentionResult.newBuilder()
                      .setDeadline(d.deadline().toString())
                      .setDisposition(d.action().name())
                      .setPolicyVersion(version.version())
                      .setHoldVersion(generation)
                      .setReason(d.reason());
              if (Boolean.TRUE.equals(holds.get("active")))
                return Mono.just(result.setState("HELD").setReason("LEGAL_HOLD").build());
              if (step.getPhase() == RetentionStep.Phase.SNAPSHOT || !d.due())
                return Mono.just(
                    result
                        .setState(
                            d.due() ? "DUE" : d.reason().equals("NOT_DUE") ? "PENDING" : "HELD")
                        .build());
              if (step.getPolicyVersion() != version.version()
                  || step.getHoldVersion() != generation)
                return Mono.just(result.setState("HELD").setReason("STALE_SNAPSHOT").build());
              Mono<Boolean> ready =
                  target.owner.equals("auth-service")
                      ? db.sql("SELECT taska.retention_account_ready(:subject,:caseId) AS ready")
                          .bind("subject", target.subject)
                          .bind("caseId", target.caseId)
                          .map((r, m) -> r.get("ready", Boolean.class))
                          .one()
                      : Mono.just(true);
              return ready.flatMap(
                  ok ->
                      ok
                          ? admit(target, version.version(), generation, d, result)
                          : Mono.just(
                              result.setState("HELD").setReason("OFFBOARDING_PENDING").build()));
            });
  }

  private Mono<RetentionResult> admit(
      Target t,
      long policy,
      long generation,
      RetentionPolicy.Decision d,
      RetentionResult.Builder result) {
    return db.sql(
            """
            INSERT INTO taska.retention_admissions(case_id,subject_id,owner_service,dataset,record_id,fact_hash,source_version,
                start_event_at,policy_version,hold_version,erase_after,disposition,legal_basis)
            SELECT :caseId,:subject,:owner,:dataset,:record,:hash,:source,:start,:policy,:generation,:deadline,:action,:basis
            WHERE :policy=(SELECT version FROM taska.platform_configuration_versions WHERE key='RETENTION_POLICY'
                 AND effective_at<=clock_timestamp() ORDER BY effective_at DESC,version DESC LIMIT 1)
            ON CONFLICT DO NOTHING
            """)
        .bind("caseId", t.caseId)
        .bind("subject", t.subject)
        .bind("owner", t.owner)
        .bind("dataset", t.dataset)
        .bind("record", t.record)
        .bind("hash", t.hash)
        .bind("source", t.version)
        .bind("start", t.facts.start())
        .bind("policy", policy)
        .bind("generation", generation)
        .bind("deadline", d.deadline())
        .bind("action", d.action().name())
        .bind("basis", d.legalBasis().toArray(String[]::new))
        .fetch()
        .rowsUpdated()
        .then(
            db.sql(
                    """
                    SELECT id,completed_at FROM taska.retention_admissions WHERE owner_service=:owner AND fact_hash=:hash
                       AND subject_id=:subject AND dataset=:dataset AND record_id=:record AND policy_version=:policy AND hold_version=:generation
                    """)
                .bind("owner", t.owner)
                .bind("hash", t.hash)
                .bind("subject", t.subject)
                .bind("dataset", t.dataset)
                .bind("record", t.record)
                .bind("policy", policy)
                .bind("generation", generation)
                .fetch()
                .one())
        .map(
            row ->
                result
                    .setDecisionId(row.get("id").toString())
                    .setState(row.get("completed_at") == null ? "ADMITTED" : "APPLIED")
                    .build())
        .defaultIfEmpty(held("SOURCE_CHANGED"));
  }

  private Mono<RetentionResult> confirm(Target t, RetentionStep step) {
    var id = UUID.fromString(step.getDecisionId());
    return db.sql(
            """
            SELECT id, completed_at FROM taska.retention_admissions WHERE id=:id AND owner_service=:owner AND fact_hash=:hash
              AND policy_version=:policy AND hold_version=:generation
            """)
        .bind("id", id)
        .bind("owner", t.owner)
        .bind("hash", t.hash)
        .bind("policy", step.getPolicyVersion())
        .bind("generation", step.getHoldVersion())
        .fetch()
        .one()
        .flatMap(
            row -> {
              var confirmed =
                  RetentionResult.newBuilder()
                      .setState("APPLIED")
                      .setDecisionId(id.toString())
                      .build();
              if (row.get("completed_at") != null) return Mono.just(confirmed);
              return db.sql(
                      "UPDATE taska.retention_admissions SET completed_at=clock_timestamp() WHERE"
                          + " id=:id AND completed_at IS NULL")
                  .bind("id", id)
                  .fetch()
                  .rowsUpdated()
                  .map(n -> n == 1 ? confirmed : held("SOURCE_CHANGED"));
            })
        .defaultIfEmpty(held("SOURCE_CHANGED"));
  }
}
