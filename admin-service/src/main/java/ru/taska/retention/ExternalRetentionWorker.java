package ru.taska.retention;

import static ru.taska.retention.ExternalRetentionProvider.*;

import io.r2dbc.spi.ConnectionFactory;
import io.r2dbc.spi.Row;
import java.time.*;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;
import org.springframework.r2dbc.core.DatabaseClient;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.capability.ManagedDomainReads;

/** One instance per provider and signed workload. This is never an end-user API. */
public final class ExternalRetentionWorker {
  private static final org.slf4j.Logger LOG =
      org.slf4j.LoggerFactory.getLogger(ExternalRetentionWorker.class);
  private final DatabaseClient db;
  private final ExternalRetentionProvider provider;
  private final UUID providerId;
  private final String owner;
  private final Function<RetentionStep, Mono<RetentionResult>> control;
  private final Clock clock;

  private record Pending(
      Version version, UUID decision, Long policy, Long hold, boolean applied, boolean confirmed) {}

  public ExternalRetentionWorker(
      ConnectionFactory factory, ExternalRetentionProvider provider, ManagedDomainReads client) {
    this(
        factory,
        provider,
        step ->
            client.service(
                "RETENTION",
                "tenant-service",
                RetentionControlServiceGrpc.getProcessMethod().getFullMethodName(),
                "processRetentionStep",
                null,
                Set.of("retention:process"),
                true,
                c -> {
                  if (!provider.owner().equals(c.getContext().getIssuerService())) throw blocked();
                  return step.toBuilder().setContext(c).build();
                },
                (q, h) ->
                    ReactorRetentionControlServiceGrpc.newReactorStub(
                            client.channel("tenant-service"))
                        .withInterceptors(h)
                        .withDeadlineAfter(10, java.util.concurrent.TimeUnit.SECONDS)
                        .process(q)),
        Clock.systemUTC());
  }

  ExternalRetentionWorker(
      ConnectionFactory factory,
      ExternalRetentionProvider provider,
      Function<RetentionStep, Mono<RetentionResult>> control,
      Clock clock) {
    this.db = DatabaseClient.create(factory);
    this.provider = Objects.requireNonNull(provider);
    this.providerId = Objects.requireNonNull(provider.id());
    this.owner = provider.owner();
    if (!Set.of("platform-operations", "observability", "security-operations").contains(owner))
      throw blocked();
    this.control = Objects.requireNonNull(control);
    this.clock = clock;
  }

  private static IllegalStateException blocked() {
    return new IllegalStateException("External retention not verified");
  }

  private static <T> Mono<T> required(Mono<T> result) {
    return result.switchIfEmpty(Mono.error(ExternalRetentionWorker::blocked));
  }

  /** The provider submits an individual inventory item only after reviewing its metadata. */
  public Mono<Void> register(Version version) {
    return verify(version)
        .flatMap(
            v -> {
              var query =
                  db.sql(
                          """
                          INSERT INTO taska.external_retention_inventory
                          (record_id,subject_id,provider_id,owner_service,object_id,source_version,dataset,anchor_at,copied_from,review,legal_decision)
                          VALUES (:record,:subject,:provider,:owner,:object,:version,:dataset,:anchor,:source,:review,:legal)
                          ON CONFLICT DO NOTHING
                          """)
                      .bind("record", v.record())
                      .bind("subject", v.subject())
                      .bind("provider", providerId)
                      .bind("owner", owner)
                      .bind("object", v.objectId())
                      .bind("version", v.generation())
                      .bind("dataset", v.dataset().name())
                      .bind("anchor", v.anchor())
                      .bind("review", v.review().name());
              query =
                  v.copiedFrom() == null
                      ? query.bindNull("source", UUID.class)
                      : query.bind("source", v.copiedFrom());
              query =
                  v.legalDecision() == null
                      ? query.bindNull("legal", UUID.class)
                      : query.bind("legal", v.legalDecision());
              return query
                  .fetch()
                  .rowsUpdated()
                  .then(required(read(v.record()).filter(p -> v.equals(p.version()))))
                  .then();
            });
  }

  private Mono<Version> verify(Version v) {
    return Mono.defer(
        () -> {
          if (!providerId.equals(v.provider())
              || !providerId.equals(provider.id())
              || !owner.equals(provider.owner())
              || !owner.equals(v.dataset().owner)
              || v.anchor().isAfter(clock.instant())) throw blocked();
          return required(provider.inspect(v).filter(v::equals));
        });
  }

  private Pending pending(Row row) {
    var v =
        new Version(
            row.get("record_id", UUID.class),
            row.get("subject_id", UUID.class),
            providerId,
            row.get("object_id", UUID.class),
            row.get("source_version", Long.class),
            Dataset.valueOf(row.get("dataset", String.class)),
            row.get("anchor_at", OffsetDateTime.class).toInstant(),
            row.get("copied_from", UUID.class),
            Review.valueOf(row.get("review", String.class)),
            row.get("legal_decision", UUID.class));
    return new Pending(
        v,
        row.get("decision_id", UUID.class),
        row.get("policy_version", Long.class),
        row.get("hold_version", Long.class),
        row.get("effect_at") != null,
        row.get("confirmed_at") != null);
  }

  private Mono<Pending> read(UUID record) {
    return db.sql(
            """
            SELECT i.*, w.decision_id,w.policy_version,w.hold_version,w.effect_at,w.confirmed_at
            FROM taska.external_retention_inventory i JOIN taska.external_retention_work w USING(record_id)
            WHERE i.record_id=:record AND i.provider_id=:provider AND i.owner_service=:owner
            """)
        .bind("record", record)
        .bind("owner", owner)
        .bind("provider", providerId)
        .map((r, m) -> pending(r))
        .one();
  }

  /** Bounded retries. A failed transfer or uncertain response leaves its own generation pending. */
  public Mono<Void> poll() {
    return db.sql(
            """
            WITH due AS (
               SELECT w.record_id FROM taska.external_retention_work w
               JOIN taska.external_retention_inventory i USING(record_id)
               WHERE i.provider_id=:provider AND i.owner_service=:owner AND w.confirmed_at IS NULL
                 AND w.next_at<=clock_timestamp()
               ORDER BY w.next_at,w.record_id LIMIT 32 FOR UPDATE OF w SKIP LOCKED)
            UPDATE taska.external_retention_work w SET next_at=clock_timestamp()+interval '10 minutes'
               FROM due WHERE w.record_id=due.record_id RETURNING w.record_id
            """)
        .bind("owner", owner)
        .bind("provider", providerId)
        .map((r, m) -> r.get(0, UUID.class))
        .all()
        .collectList()
        .flatMapMany(reactor.core.publisher.Flux::fromIterable)
        .flatMap(
            id ->
                process(id)
                    .timeout(Duration.ofSeconds(60))
                    .onErrorResume(
                        e -> {
                          LOG.warn("External retention pending for approved provider");
                          return Mono.empty();
                        }),
            2)
        .then();
  }

  Mono<Void> process(UUID record) {
    return required(read(record))
        .flatMap(
            p -> {
              if (p.confirmed()) return Mono.empty();
              if (!providerId.equals(provider.id()) || !owner.equals(provider.owner()))
                throw blocked();
              if (p.applied()) return confirm(p);
              if (clock.instant().isBefore(p.version().deadline())) return Mono.empty();
              if (p.decision() == null) return admit(p);
              return provider
                  .receipt(p.decision())
                  .flatMap(receipt -> applied(p, receipt).thenReturn(true))
                  .switchIfEmpty(Mono.defer(() -> admit(p).thenReturn(true)))
                  .then();
            });
  }

  private RetentionStep.Builder step(Version v, RetentionStep.Phase phase) {
    var q =
        RetentionStep.newBuilder()
            .setPhase(phase)
            .setDataset(v.dataset().name())
            .setSubjectId(v.subject().toString())
            .setRecordId(v.record().toString())
            .setCaseId(v.record().toString())
            .setAnchor(v.dataset().anchor())
            .setStartEventAt(v.anchor().toString())
            .setSourceVersion(v.generation())
            .setConfirmed(true);
    if (v.legalDecision() != null) q.setLegalCase(v.legalDecision().toString());
    return q;
  }

  private boolean current(Version v, RetentionResult r) {
    return r.getPolicyVersion() > 0
        && r.getHoldVersion() >= 0
        && "DUE".equals(r.getReason())
        && v.dataset().disposition().equals(r.getDisposition())
        && v.deadline().toString().equals(r.getDeadline());
  }

  private Mono<Void> admit(Pending p) {
    var v = p.version();
    return verify(v)
        .flatMap(ignored -> required(control.apply(step(v, RetentionStep.Phase.SNAPSHOT).build())))
        .flatMap(
            s -> {
              if (!"DUE".equals(s.getState()) || !current(v, s)) throw blocked();
              var request =
                  step(v, RetentionStep.Phase.ADMIT)
                      .setPolicyVersion(s.getPolicyVersion())
                      .setHoldVersion(s.getHoldVersion())
                      .build();
              return required(control.apply(request))
                  .flatMap(
                      a -> {
                        if (!"ADMITTED".equals(a.getState())
                            || !current(v, a)
                            || a.getPolicyVersion() != s.getPolicyVersion()
                            || a.getHoldVersion() != s.getHoldVersion()) throw blocked();
                        UUID decision = UUID.fromString(a.getDecisionId());
                        return required(
                                db.sql(
                                        """
                                        UPDATE taska.external_retention_work SET decision_id=:decision,policy_version=:policy,hold_version=:hold
                                         WHERE record_id=:record AND effect_at IS NULL
                                         AND (decision_id IS NULL OR (decision_id=:decision AND policy_version=:policy AND hold_version=:hold))
                                         RETURNING record_id
                                        """)
                                    .bind("record", v.record())
                                    .bind("decision", decision)
                                    .bind("policy", a.getPolicyVersion())
                                    .bind("hold", a.getHoldVersion())
                                    .map(
                                        (row, meta) ->
                                            new Pending(
                                                v,
                                                decision,
                                                a.getPolicyVersion(),
                                                a.getHoldVersion(),
                                                false,
                                                false))
                                    .one())
                            .flatMap(this::apply);
                      });
            });
  }

  private Mono<Void> apply(Pending p) {
    var v = p.version();
    return verify(v)
        .flatMap(
            current -> {
              if (v.review() != Review.BLOCKED_LEGAL)
                return Mono.just(new Effect(v, p.decision(), null));
              return required(provider.approvedBlock(v))
                  .map(
                      block -> {
                        Instant now = clock.instant();
                        if (block.startEventAt().isAfter(now) || !block.eraseAfter().isAfter(now))
                          throw blocked();
                        return new Effect(v, p.decision(), block);
                      });
            })
        .flatMap(
            effect -> {
              if (effect.block() == null) return Mono.just(effect);
              return required(provider.sealOnce(effect).filter(effect::equals));
            })
        .flatMap(effect -> required(provider.applyOnce(effect)))
        .flatMap(receipt -> applied(p, receipt));
  }

  private Mono<Void> applied(Pending p, Receipt receipt) {
    if (!p.version().equals(receipt.version()) || !p.decision().equals(receipt.decisionId()))
      throw blocked();
    return mark(p, "effect_at").then(Mono.defer(() -> confirm(p)));
  }

  private Mono<Void> confirm(Pending p) {
    var q =
        step(p.version(), RetentionStep.Phase.CONFIRM)
            .setPolicyVersion(p.policy())
            .setHoldVersion(p.hold())
            .setDecisionId(p.decision().toString())
            .build();
    return required(
            control
                .apply(q)
                .filter(
                    r ->
                        "APPLIED".equals(r.getState())
                            && q.getDecisionId().equals(r.getDecisionId())))
        .flatMap(r -> mark(p, "confirmed_at"));
  }

  private Mono<Void> mark(Pending p, String field) {
    return db.sql(
            "UPDATE taska.external_retention_work SET "
                + field
                + "=COALESCE("
                + field
                + ",clock_timestamp()) "
                + " WHERE record_id=:record AND decision_id=:decision")
        .bind("record", p.version().record())
        .bind("decision", p.decision())
        .fetch()
        .rowsUpdated()
        .flatMap(count -> count == 1 ? Mono.empty() : Mono.error(blocked()));
  }
}
