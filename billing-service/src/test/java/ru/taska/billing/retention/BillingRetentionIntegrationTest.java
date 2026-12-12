package ru.taska.billing.retention;

import static org.junit.jupiter.api.Assertions.*;
import static ru.taska.billing.retention.AccountingEvidence.*;
import static ru.taska.billing.retention.AccountingEvidenceTest.*;
import static ru.taska.billing.retention.BillingRetentionWorker.Outcome.*;

import io.r2dbc.spi.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.atomic.*;
import org.junit.jupiter.api.*;
import org.springframework.r2dbc.core.DatabaseClient;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.MountableFile;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.RetentionResult;
import ru.taska.api.b2b.v1.RetentionStep;

@Testcontainers
@Timeout(60)
class BillingRetentionIntegrationTest {
  @Container static final PostgreSQLContainer<?> pg = new PostgreSQLContainer<>("postgres:16");
  static final Duration WAIT = Duration.ofSeconds(15);
  static DatabaseClient owner;
  static ConnectionFactory job;

  static ConnectionFactory factory(String user, String password) {
    return ConnectionFactories.get(
        ConnectionFactoryOptions.builder()
            .option(ConnectionFactoryOptions.DRIVER, "postgresql")
            .option(ConnectionFactoryOptions.HOST, pg.getHost())
            .option(ConnectionFactoryOptions.PORT, pg.getMappedPort(5432))
            .option(ConnectionFactoryOptions.DATABASE, pg.getDatabaseName())
            .option(ConnectionFactoryOptions.USER, user)
            .option(ConnectionFactoryOptions.PASSWORD, password)
            .build());
  }

  @BeforeAll
  static void migrate() throws Exception {
    for (String file :
        List.of(
            "tenant/bootstrap.psql",
            "tenant/bootstrap.sql",
            "changelog/0093-billing-retention.sql"))
      pg.copyFileToContainer(
          MountableFile.forClasspathResource("db/" + file),
          "/tmp/" + file.substring(file.indexOf('/') + 1));
    var result =
        pg.execInContainer(
            "psql",
            "-X",
            "-v",
            "ON_ERROR_STOP=1",
            "-U",
            pg.getUsername(),
            "-d",
            pg.getDatabaseName(),
            "-v",
            "service=billing",
            "-v",
            "schema=taska",
            "-f",
            "/tmp/bootstrap.psql");
    assertEquals(0, result.getExitCode(), result.getStderr());
    result =
        pg.execInContainer(
            "psql",
            "-X",
            "-1",
            "-v",
            "ON_ERROR_STOP=1",
            "-U",
            pg.getUsername(),
            "-d",
            pg.getDatabaseName(),
            "-f",
            "/tmp/0093-billing-retention.sql");
    assertEquals(0, result.getExitCode(), result.getStderr());
    owner = DatabaseClient.create(factory(pg.getUsername(), pg.getPassword()));
    String pass = UUID.randomUUID().toString();
    owner
        .sql("ALTER ROLE taska_billing_job PASSWORD '" + pass + "'")
        .fetch()
        .rowsUpdated()
        .block(WAIT);
    job = factory("taska_billing_job", pass);
  }

  private final UUID decision = UUID.randomUUID();
  private final List<RetentionStep> calls = new ArrayList<>();
  private final Map<String, Object> facts = facts();
  private final Scope target = scope("invoices");
  private final AtomicBoolean lost = new AtomicBoolean();
  private boolean hold;
  private boolean correction;

  void seed(Scope k) {
    var s = sign(k, 1, facts);
    owner
        .sql(
            """
            INSERT INTO taska.billing_retention_archive(tenant_id,dataset,record_id,case_id,source_version,
                evidence,signature,sealed_copy,copy_hash)
            VALUES (:tenant,:dataset,:record,:caseId,1,:evidence,:signature,:copy,:hash)
            """)
        .bind("tenant", k.tenant())
        .bind("record", k.recordId())
        .bind("dataset", k.dataset())
        .bind("caseId", k.caseId())
        .bind("evidence", s.evidence())
        .bind("signature", s.signature())
        .bind("copy", COPY)
        .bind("hash", s.hash())
        .fetch()
        .rowsUpdated()
        .block(WAIT);
  }

  boolean present(Scope key) {
    return owner
        .sql(
            "SELECT sealed_copy IS NOT NULL AS present FROM taska.billing_retention_archive WHERE"
                + " case_id=:id")
        .bind("id", key.caseId())
        .map((r, m) -> r.get("present", Boolean.class))
        .one()
        .block(WAIT);
  }

  Mono<RetentionResult> request(RetentionStep step) {
    calls.add(step);
    assertEquals(target.tenant().toString(), step.getSubjectId());
    assertEquals(target.caseId().toString(), step.getCaseId());
    var result =
        RetentionResult.newBuilder()
            .setPolicyVersion(4)
            .setHoldVersion(2)
            .setDisposition("ERASE")
            .setDeadline("2022-02-28T12:15:05.123456Z");
    if (step.getPhase() == RetentionStep.Phase.SNAPSHOT)
      return Mono.just(result.setState("DUE").build());
    if (step.getPhase() == RetentionStep.Phase.CONFIRM) {
      assertEquals(decision.toString(), step.getDecisionId());
      if (lost.getAndSet(false)) return Mono.error(new IllegalStateException("Lost response"));
      return Mono.just(result.setState("APPLIED").setDecisionId(decision.toString()).build());
    }
    assertEquals(4, step.getPolicyVersion());
    assertEquals(2, step.getHoldVersion());
    var grant =
        result.setState(hold ? "HELD" : "ADMITTED").setDecisionId(decision.toString()).build();
    if (!correction) return Mono.just(grant);
    facts.put("closingRevision", 2);
    facts.put("lastEntryAt", "2025-03-01T10:00:00Z");
    var next = sign(target, 2, facts);
    return owner
        .sql(
            """
            UPDATE taska.billing_retention_archive SET source_version=2,evidence=:evidence,signature=:signature
            WHERE case_id=:caseId
            """)
        .bind("evidence", next.evidence())
        .bind("signature", next.signature())
        .bind("caseId", target.caseId())
        .fetch()
        .rowsUpdated()
        .filter(n -> n == 1)
        .thenReturn(grant);
  }

  BillingRetentionWorker worker() {
    return new BillingRetentionWorker(job, SIGNER.getPublic(), this::request);
  }

  @Test
  void ownerCheckpointSurvivesLostResponseWithoutTouchingOtherTenant() {
    Scope foreign =
        new Scope(UUID.randomUUID(), target.dataset(), target.recordId(), UUID.randomUUID());
    seed(target);
    seed(foreign);
    lost.set(true);
    assertThrows(IllegalStateException.class, () -> worker().process(target).block(WAIT));
    assertFalse(present(target));
    assertTrue(present(foreign));
    assertEquals(
        HELD,
        worker()
            .process(
                new Scope(foreign.tenant(), target.dataset(), target.recordId(), target.caseId()))
            .block(WAIT));
    assertEquals(APPLIED, worker().process(target).block(WAIT));
    assertEquals(APPLIED, worker().process(target).block(WAIT));
    assertEquals(
        List.of("SNAPSHOT", "ADMIT", "CONFIRM", "CONFIRM"),
        calls.stream().map(s -> s.getPhase().name()).toList());
    assertEquals(calls.get(2), calls.get(3));
    assertTrue(present(foreign));
  }

  @Test
  void correctionDuringControlRequestPreventsOwnerErase() {
    correction = true;
    seed(target);
    assertEquals(HELD, worker().process(target).block(WAIT));
    assertTrue(present(target));
    assertEquals(2, calls.size());
    assertEquals(
        2L,
        owner
            .sql("SELECT source_version FROM taska.billing_retention_archive WHERE case_id=:caseId")
            .bind("caseId", target.caseId())
            .map((r, m) -> r.get("source_version", Long.class))
            .one()
            .block(WAIT));
  }

  @Test
  void activeHoldStopsBeforeOwnerAction() {
    hold = true;
    seed(target);
    assertEquals(HELD, worker().process(target).block(WAIT));
    assertTrue(present(target));
    assertEquals(2, calls.size());
  }

  @Test
  void blockedAndUnauthorizedRowsAreNotReadable() {
    facts.put("disposition", "BLOCKED_LEGAL");
    seed(target);
    assertEquals(HELD, worker().process(target).block(WAIT));
    assertTrue(calls.isEmpty());
    assertTrue(present(target));
    for (String role : List.of("taska_billing_app", "taska_billing_admin", "taska_billing_job")) {
      assertEquals(
          false,
          owner
              .sql(
                  """
                  SELECT has_column_privilege(CAST(:role AS name),'taska.billing_retention_archive','sealed_copy','SELECT') AS permitted
                  """)
              .bind("role", role)
              .map((r, m) -> r.get("permitted", Boolean.class))
              .one()
              .block(WAIT));
    }
  }

  @Test
  void wrongPeriodOrVersionCannotReplaceSource() {
    seed(target);
    var sameRevision = new TreeMap<>(facts);
    sameRevision.put("lastEntryAt", "2018-03-01T10:00:00Z");
    assertThrows(
        RuntimeException.class,
        () ->
            owner
                .sql(
                    """
                    UPDATE taska.billing_retention_archive SET source_version=2,evidence=:e
                    WHERE case_id=:id
                    """)
                .bind("id", target.caseId())
                .bind("e", sign(target, 2, sameRevision).evidence())
                .fetch()
                .rowsUpdated()
                .block(WAIT));
    assertThrows(
        RuntimeException.class,
        () ->
            owner
                .sql(
                    """
                    UPDATE taska.billing_retention_archive SET source_version=2,evidence=:e
                    WHERE case_id=:id
                    """)
                .bind("id", target.caseId())
                .bind("e", sign(target, 2, facts()).evidence())
                .fetch()
                .rowsUpdated()
                .block(WAIT));
    assertTrue(present(target));
    assertThrows(
        RuntimeException.class,
        () ->
            owner
                .sql(
                    """
                    UPDATE taska.billing_retention_archive SET source_version=1 WHERE case_id=:id
                    """)
                .bind("id", target.caseId())
                .fetch()
                .rowsUpdated()
                .block(WAIT));
  }
}
