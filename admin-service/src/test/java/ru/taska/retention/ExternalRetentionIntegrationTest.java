package ru.taska.retention;

import static org.junit.jupiter.api.Assertions.*;
import static ru.taska.retention.ExternalRetentionProvider.*;

import io.r2dbc.spi.*;
import java.time.*;
import java.util.*;
import org.junit.jupiter.api.*;
import org.springframework.r2dbc.core.DatabaseClient;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.*;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;

@Testcontainers
@Timeout(90)
class ExternalRetentionIntegrationTest {
  @Container static final PostgreSQLContainer<?> PG = new PostgreSQLContainer<>("postgres:16");
  static DatabaseClient db;
  static ConnectionFactory factory;
  static final Duration WAIT = Duration.ofSeconds(15);

  @BeforeAll
  static void setup() throws Exception {
    try (var jdbc =
        java.sql.DriverManager.getConnection(PG.getJdbcUrl(), PG.getUsername(), PG.getPassword())) {
      new liquibase.Liquibase(
              "db/changelog/db.changelog-master.yaml",
              new liquibase.resource.ClassLoaderResourceAccessor(),
              new liquibase.database.jvm.JdbcConnection(jdbc))
          .update("");
    }
    var f =
        ConnectionFactories.get(
            ConnectionFactoryOptions.builder()
                .option(ConnectionFactoryOptions.DRIVER, "postgresql")
                .option(ConnectionFactoryOptions.HOST, PG.getHost())
                .option(ConnectionFactoryOptions.PORT, PG.getMappedPort(5432))
                .option(ConnectionFactoryOptions.DATABASE, PG.getDatabaseName())
                .option(ConnectionFactoryOptions.USER, PG.getUsername())
                .option(ConnectionFactoryOptions.PASSWORD, PG.getPassword())
                .build());
    db = DatabaseClient.create(f);
    factory = f;
  }

  static final Instant start = Instant.parse("2024-02-29T10:11:12Z");

  /** Isolated object store with a conditional tombstone and durable per-decision result. */
  static final class Local implements ExternalRetentionProvider {
    final UUID id = UUID.randomUUID();
    final String owner;
    final Map<UUID, Version> objects = new HashMap<>();
    final Map<UUID, Receipt> effects = new HashMap<>();
    final Map<UUID, LegalBlock> approvals = new HashMap<>();
    final Map<UUID, Map<String, String>> restricted = new HashMap<>();
    final Map<UUID, Map<String, String>> payloads = new HashMap<>();
    final Map<UUID, Effect> sealed = new HashMap<>();
    boolean loseSeal;

    boolean loseResponse;
    int applications;

    Local(Dataset dataset) {
      owner = dataset.owner;
    }

    public UUID id() {
      return id;
    }

    public String owner() {
      return owner;
    }

    Version seed(
        Dataset dataset,
        UUID subject,
        UUID object,
        long generation,
        UUID source,
        Instant timestamp,
        Review review) {
      var v =
          new Version(
              UUID.randomUUID(),
              subject,
              id,
              object,
              generation,
              dataset,
              timestamp,
              source,
              review,
              review == Review.BLOCKED_LEGAL ? UUID.randomUUID() : null);
      objects.put(v.record(), v);
      payloads.put(
          v.record(),
          Map.of("eventAt", timestamp.toString(), "actorRef", "opaque", "diagnostics", "excluded"));
      return v;
    }

    public Mono<Version> inspect(Version v) {
      return Mono.justOrEmpty(objects.get(v.record()));
    }

    public Mono<LegalBlock> approvedBlock(Version v) {
      return Mono.justOrEmpty(approvals.get(v.legalDecision()));
    }

    public Mono<Receipt> receipt(UUID decision) {
      return Mono.justOrEmpty(effects.get(decision));
    }

    public synchronized Mono<Effect> sealOnce(Effect e) {
      if (sealed.containsKey(e.decisionId())) return Mono.just(sealed.get(e.decisionId()));
      var v = e.version();
      assertEquals(v, objects.get(v.record()));
      assertEquals(approvals.get(v.legalDecision()), e.block());
      var onlyApproved = new HashMap<>(payloads.get(v.record()));
      onlyApproved.keySet().retainAll(e.block().fields());
      restricted.put(v.record(), Map.copyOf(onlyApproved));
      sealed.put(e.decisionId(), e);
      if (loseSeal) return Mono.error(new IllegalStateException("unknown vault commit"));
      return Mono.just(e);
    }

    public synchronized Mono<Receipt> applyOnce(Effect e) {
      applications++;
      if (effects.containsKey(e.decisionId())) return receipt(e.decisionId());
      var v = e.version();
      if (!v.equals(objects.get(v.record()))) return Mono.error(new IllegalStateException());
      if (e.block() != null) {
        assertEquals(approvals.get(v.legalDecision()), e.block());
        assertEquals(e, sealed.get(e.decisionId()));
      }
      objects.remove(v.record());
      payloads.remove(v.record());
      effects.put(e.decisionId(), new Receipt(v, e.decisionId()));
      if (loseResponse) return Mono.error(new IllegalStateException("unknown result"));
      return receipt(e.decisionId());
    }
  }

  final UUID subject = UUID.randomUUID();
  final Map<String, UUID> decisions = new HashMap<>();
  final List<String> confirmations = new ArrayList<>();
  boolean stale, loseAck;
  int snapshots;

  Mono<RetentionResult> process(RetentionStep step) {
    assertEquals(subject.toString(), step.getSubjectId());
    var dataset = Dataset.valueOf(step.getDataset());
    assertEquals(dataset.anchor(), step.getAnchor());
    assertEquals(start.toString(), step.getStartEventAt());
    var response =
        RetentionResult.newBuilder()
            .setReason("DUE")
            .setPolicyVersion(4)
            .setHoldVersion(0)
            .setDeadline(start.plus(Duration.ofDays(dataset.days)).toString())
            .setDisposition(dataset.disposition());
    if (step.getPhase() == RetentionStep.Phase.SNAPSHOT) {
      snapshots++;
      return Mono.just(response.setState("DUE").build());
    }
    var id = decisions.computeIfAbsent(step.getRecordId(), ignored -> UUID.randomUUID()).toString();
    if (step.getPhase() == RetentionStep.Phase.ADMIT)
      return Mono.just(response.setState(stale ? "HELD" : "ADMITTED").setDecisionId(id).build());
    assertEquals(RetentionStep.Phase.CONFIRM, step.getPhase());
    assertEquals(id, step.getDecisionId());
    confirmations.add(id);
    if (loseAck) return Mono.error(new IllegalStateException("unknown ack"));
    return Mono.just(response.setState("APPLIED").setDecisionId(id).build());
  }

  ExternalRetentionWorker worker(Local local, Instant now) {
    return new ExternalRetentionWorker(
        factory, local, this::process, Clock.fixed(now, ZoneOffset.UTC));
  }

  @Test
  void transferPreservesOriginalAnchorAndOnlyOneNamedGenerationIsRemoved() {
    var source = new Local(Dataset.database_backups);
    var copy = new Local(Dataset.backup_copies);
    var original =
        source.seed(
            Dataset.database_backups, subject, UUID.randomUUID(), 1, null, start, Review.BACKUP);
    var due = original.deadline();
    worker(source, due).register(original).block(WAIT);
    UUID object = UUID.randomUUID();
    var reset =
        copy.seed(
            Dataset.backup_copies,
            subject,
            object,
            3,
            original.record(),
            start.plusSeconds(5),
            Review.BACKUP);
    var w = worker(copy, due);
    assertThrows(Exception.class, () -> w.register(reset).block(WAIT));
    var other =
        copy.seed(
            Dataset.backup_copies, subject, object, 2, original.record(), start, Review.BACKUP);
    var chosen =
        copy.seed(
            Dataset.backup_copies, subject, object, 1, original.record(), start, Review.BACKUP);
    w.register(chosen).block(WAIT);
    w.register(chosen).block(WAIT);
    w.register(other).block(WAIT);
    worker(copy, due.minusNanos(1)).process(chosen.record()).block(WAIT);
    assertEquals(0, snapshots);
    assertEquals(0, copy.applications);
    assertThrows(Exception.class, () -> worker(source, due).process(chosen.record()).block(WAIT));
    w.process(chosen.record()).block(WAIT);
    assertEquals(1, copy.applications);
    assertFalse(copy.objects.containsKey(chosen.record()));
    assertEquals(other, copy.objects.get(other.record()));
    assertEquals(original, source.objects.get(original.record()));
    assertEquals(1, confirmations.size());
  }

  @Test
  void versionAndCurrentAdmissionAreMandatoryBeforeTheConditionalEffect() {
    var local = new Local(Dataset.object_backups);
    var v =
        local.seed(
            Dataset.object_backups, subject, UUID.randomUUID(), 4, null, start, Review.BACKUP);
    var w = worker(local, v.deadline());
    w.register(v).block(WAIT);
    stale = true;
    assertThrows(Exception.class, () -> w.process(v.record()).block(WAIT));
    stale = false;
    local.objects.put(
        v.record(),
        new Version(
            v.record(),
            v.subject(),
            v.provider(),
            v.objectId(),
            5,
            v.dataset(),
            start,
            null,
            v.review(),
            null));
    assertThrows(Exception.class, () -> w.process(v.record()).block(WAIT));
    assertEquals(0, local.applications);
    assertTrue(confirmations.isEmpty());
    assertThrows(
        Exception.class,
        () ->
            new Version(
                v.record(),
                subject,
                v.provider(),
                v.objectId(),
                0,
                v.dataset(),
                start,
                null,
                v.review(),
                null));
    assertThrows(
        Exception.class,
        () ->
            new Version(
                v.record(),
                subject,
                v.provider(),
                v.objectId(),
                4,
                v.dataset(),
                null,
                null,
                v.review(),
                null));
    assertThrows(
        Exception.class,
        () ->
            new Version(
                v.record(),
                subject,
                v.provider(),
                v.objectId(),
                4,
                v.dataset(),
                start,
                null,
                Review.BLOCKED_LEGAL,
                UUID.randomUUID()));
  }

  @Test
  void responseLossAndUncertainConfirmationRecoverTheSameReceiptAfterRestart() {
    var local = new Local(Dataset.general_technical_logs);
    var v =
        local.seed(
            Dataset.general_technical_logs,
            subject,
            UUID.randomUUID(),
            1,
            null,
            start,
            Review.NO_PERSONAL_EVIDENCE);
    assertEquals(start.plus(Duration.ofDays(30)), v.deadline());
    var w = worker(local, v.deadline());
    w.register(v).block(WAIT);
    worker(local, v.deadline().minusNanos(1)).process(v.record()).block(WAIT);
    assertEquals(0, snapshots);
    local.loseResponse = true;
    assertThrows(Exception.class, () -> w.process(v.record()).block(WAIT));
    assertTrue(local.objects.isEmpty());
    assertTrue(confirmations.isEmpty());
    var restart = worker(local, v.deadline());
    loseAck = true;
    assertThrows(Exception.class, () -> restart.process(v.record()).block(WAIT));
    loseAck = false;
    restart.process(v.record()).block(WAIT);
    restart.process(v.record()).block(WAIT);
    assertEquals(2, confirmations.size());
    assertEquals(confirmations.get(0), confirmations.get(1));
    assertEquals(1, local.applications);
    assertEquals(1, snapshots);
  }

  @Test
  void securityLogRequiresApprovedSubsetBeforeRemovingOrdinaryCopy() {
    var local = new Local(Dataset.operational_security_logs);
    var v =
        local.seed(
            Dataset.operational_security_logs,
            subject,
            UUID.randomUUID(),
            7,
            null,
            start,
            Review.BLOCKED_LEGAL);
    assertEquals(start.plus(Duration.ofDays(90)), v.deadline());
    var w = worker(local, v.deadline());
    w.register(v).block(WAIT);
    worker(local, v.deadline().minusNanos(1)).process(v.record()).block(WAIT);
    assertEquals(0, snapshots);
    assertThrows(Exception.class, () -> w.process(v.record()).block(WAIT));
    assertEquals(0, local.applications);
    var expiry = start.atOffset(ZoneOffset.UTC).plusYears(3).toInstant();
    assertThrows(
        IllegalArgumentException.class,
        () ->
            new LegalBlock(
                v.legalDecision(),
                v.record(),
                v.generation(),
                Set.of("*"),
                "LIABILITY",
                Set.of("GDPR_6_1_C"),
                start,
                expiry));
    var approval =
        new LegalBlock(
            v.legalDecision(),
            v.record(),
            v.generation(),
            Set.of("eventAt", "actorRef"),
            "LIABILITY",
            Set.of("GDPR_6_1_C"),
            start,
            expiry);
    local.approvals.put(v.legalDecision(), approval);
    local.loseSeal = true;
    assertThrows(Exception.class, () -> w.process(v.record()).block(WAIT));
    assertEquals(0, local.applications);
    assertTrue(local.payloads.containsKey(v.record()));
    w.poll().block(WAIT);
    assertEquals(1, local.sealed.size());
    assertEquals(approval.fields(), local.restricted.get(v.record()).keySet());
    assertTrue(local.payloads.isEmpty());
    assertTrue(local.objects.isEmpty());
    assertEquals(1, local.applications);
    assertEquals(1, confirmations.size());
    assertTrue(
        Arrays.stream(ExternalRetentionProvider.class.getMethods())
            .noneMatch(m -> m.getName().startsWith("read")));
  }
}
