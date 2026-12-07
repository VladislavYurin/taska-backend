package ru.taska.issuestorage;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static ru.taska.security.tenant.IssueStorageTestContext.as;

import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import ru.taska.api.b2b.v1.Capability;
import ru.taska.api.common.v1.Header;
import ru.taska.api.registry.v1.IssueTypeDeletionIntent;
import ru.taska.api.registry.v1.IssueTypeMoveOutcome;
import ru.taska.api.registry.v1.IssueTypeMoveState;
import ru.taska.api.registry.v1.SavedTypeOperationAuthority;
import ru.taska.capability.CapabilityEvaluator;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;

/** Настоящие app LOGIN/RLS и транзакции; авторизацию RPC отдельно проверяет owned E2E. */
@Testcontainers
@Timeout(120)
class TenantTypeMigrationIntegrationTest {
  @Container static final PostgreSQLContainer<?> pg = TenantIssueStorageIntegrationTest.pg;
  static final UUID A = TenantIssueStorageIntegrationTest.A,
      B = TenantIssueStorageIntegrationTest.B,
      ACTOR = TenantIssueStorageIntegrationTest.ACTOR,
      PROJECT = TenantIssueStorageIntegrationTest.PROJECT;
  static final java.time.Duration WAIT = java.time.Duration.ofSeconds(30);
  static final TenantIssueStorageIntegrationTest fixtures = new TenantIssueStorageIntegrationTest();
  static TenantTypeMigrationStore store;
  static final CapabilityEvaluator.Decision allowed =
      new CapabilityEvaluator.Decision(
          Capability.newBuilder().setAllowed(true).build(), false, false, Set.of());

  @BeforeAll
  static void setup() throws Exception {
    TenantIssueStorageIntegrationTest.setup();
    store =
        new TenantTypeMigrationStore(
            TenantIssueStorageIntegrationTest.tx,
            TenantIssueStorageIntegrationTest.json,
            Clock.systemUTC());
  }

  @AfterAll
  static void close() {
    TenantIssueStorageIntegrationTest.close();
  }

  @BeforeEach
  void reset() {
    fixtures.reset();
  }

  IssueTypeDeletionIntent intent(String target, Map<String, String> mappings) {
    String operation = UUID.randomUUID().toString();
    var q =
        IssueTypeDeletionIntent.newBuilder()
            .setProjectId(PROJECT.toString())
            .setOperationId(operation)
            .setSourceCode("TASK")
            .setSourceGeneration(UUID.randomUUID().toString())
            .setActorUserId(ACTOR.toString())
            .setState("PENDING")
            .setOriginalHeader(
                Header.newBuilder()
                    .setRequestId("type-migration-" + operation)
                    .setNodeId("owned-test"))
            .setSavedAuthority(
                SavedTypeOperationAuthority.newBuilder()
                    .setActorUserId(ACTOR.toString())
                    .setTenantId(A.toString())
                    .setProjectId(PROJECT.toString())
                    .setOperationId(operation)
                    .setActorAuthVersion("3")
                    .setMembershipVersion("5")
                    .setOperationFence(1))
            .putAllStatusMappings(mappings);
    if (target != null) q.setTargetCode(target).setTargetGeneration(UUID.randomUUID().toString());
    return q.build();
  }

  IssueTypeMoveOutcome apply(IssueTypeDeletionIntent q, List<String> valid) {
    return as(A, ACTOR, "apply", store.apply(q, valid, Instant.now().plusSeconds(60), allowed))
        .block(WAIT);
  }

  long count(String table, String predicate) {
    return TenantIssueStorageIntegrationTest.operator
        .sql("SELECT count(*) AS n FROM taska." + table + " WHERE " + predicate)
        .map((r, m) -> r.get("n", Long.class))
        .one()
        .block(WAIT);
  }

  void sql(String text) {
    TenantIssueStorageIntegrationTest.sql(text);
  }

  @Test
  void emptyAppliedReceiptSurvivesPendingCancelAndReleasesOnlyAfterOwnerTerminal() {
    var q = intent(null, Map.of());
    assertEquals(IssueTypeMoveState.ISSUE_TYPE_MOVE_STATE_APPLIED, apply(q, List.of()).getState());
    assertEquals(IssueTypeMoveState.ISSUE_TYPE_MOVE_STATE_APPLIED,
        ru.taska.security.tenant.IssueStorageTestContext.recovering(A, store.cancel(q)).block(WAIT).getState());
    assertEquals(1, count("type_migration_fences", "active"));
    assertThrows(DomainException.class, () -> fixtures.create(A, "during-cleanup"));
    ru.taska.security.tenant.IssueStorageTestContext.recovering(A,
        store.cancel(q.toBuilder().setState("COMPLETED").build())).block(WAIT);
    assertEquals(0, count("type_migration_fences", "active"));
    assertEquals(1, count("type_migration_receipts", "state='APPLIED' AND moved_count=0"));
    assertEquals(0, count("issue_history", "true"));
    assertEquals(0, count("outbox_events", "true"));
  }

  @Test
  void technicalCancellationCannotInventIntentOrAdmitNewApply() {
    var q = intent(null, Map.of());
    var error = assertThrows(DomainException.class, () ->
        ru.taska.security.tenant.IssueStorageTestContext.recovering(A, store.cancel(q)).block(WAIT));
    assertEquals(DomainStatus.ABORTED, error.getStatus());
    assertEquals(0, count("type_migration_receipts", "true"));
    assertThrows(DomainException.class, () ->
        ru.taska.security.tenant.IssueStorageTestContext.recovering(A,
            store.apply(q, List.of(), Instant.now().plusSeconds(60), allowed)).block(WAIT));
    assertEquals(0, count("type_migration_receipts", "true"));
    assertEquals(IssueTypeMoveState.ISSUE_TYPE_MOVE_STATE_CANCELLED,
        ru.taska.security.tenant.IssueStorageTestContext.recovering(A,
            store.cancel(q.toBuilder().setState("CANCELLING").build())).block(WAIT).getState());
    assertEquals(IssueTypeMoveState.ISSUE_TYPE_MOVE_STATE_CANCELLED, apply(q, List.of()).getState());
  }

  @Test
  void moveAndReplayKeepVersionsHistoryOutboxAndForeignRows() {
    var first = fixtures.create(A, "first");
    var second = fixtures.create(A, "second");
    var foreign = fixtures.create(B, "foreign");
    sql("UPDATE taska.issues SET status_key='CUSTOM' WHERE id='" + second.id() + "'");
    var q = intent("BUG", Map.of("CUSTOM", "TODO"));
    assertEquals(2, apply(q, List.of("TODO", "DONE")).getMovedCount());
    assertThrows(Exception.class,()->TenantIssueStorageIntegrationTest.operator.sql("INSERT INTO taska.type_migration_fences(tenant_id,project_id,issue_type,operation_id,generation,active) VALUES(:t,:p,'FOREIGN',:o,:g,true)")
        .bind("t",A).bind("p",UUID.randomUUID()).bind("o",UUID.fromString(q.getOperationId())).bind("g",UUID.randomUUID()).then().block(WAIT));
    assertEquals(2, apply(q, List.of("TODO", "DONE")).getMovedCount());
    assertEquals(
        2,
        count(
            "issues",
            "tenant_id='" + A + "' AND issue_type='BUG' AND status_key='TODO' AND version=2"));
    assertEquals(
        1, count("issues", "id='" + foreign.id() + "' AND issue_type='TASK' AND version=1"));
    assertEquals(2, count("issue_history", "tenant_id='" + A + "' AND event_type='UPDATED'"));
    assertEquals(
        2,
        count(
            "outbox_events",
            "operation_id='"
                + q.getOperationId()
                + "' AND event_type='IssueUpdated' AND aggregate_version=2"));
    var payload =
        TenantIssueStorageIntegrationTest.operator
            .sql(
                "SELECT payload::text AS p FROM taska.outbox_events WHERE operation_id=:o ORDER BY"
                    + " aggregate_id")
            .bind("o", UUID.fromString(q.getOperationId()))
            .map((r, m) -> r.get("p", String.class))
            .all()
            .collectList()
            .block(WAIT);
    assertFalse(payload.toString().contains("Private summary"));
    assertFalse(payload.toString().contains("private description"));
    assertEquals(
        DomainStatus.ABORTED,
        assertThrows(DomainException.class, () -> fixtures.create(A, "blocked")).getStatus());
    var terminal = q.toBuilder().setState("COMPLETED").build();
    as(A, ACTOR, "cancel", store.cancel(terminal)).block(WAIT);
    as(A, ACTOR, "cancel", store.cancel(terminal)).block(WAIT);
    assertEquals(0, count("type_migration_fences", "active"));
    assertEquals(2, apply(terminal, List.of()).getMovedCount());
    assertEquals(2, count("issue_history", "tenant_id='" + A + "' AND event_type='UPDATED'"));
    assertEquals(
        1,
        count(
            "issues",
            "id='"
                + first.id()
                + "' AND summary='Private summary' AND description='private description'"));
  }

  @Test
  void historyOrOutboxFailureRollsBackAllRowsReceiptAndFences() {
    fixtures.create(A, "first");
    fixtures.create(A, "second");
    var q = intent("BUG", Map.of());
    for (String table : List.of("issue_history", "outbox_events")) {
      sql(
          "ALTER TABLE taska."
              + table
              + " ADD CONSTRAINT owned_migration_failure CHECK(false) NOT VALID");
      try {
        assertThrows(Exception.class, () -> apply(q, List.of("TODO")));
      } finally {
        sql("ALTER TABLE taska." + table + " DROP CONSTRAINT owned_migration_failure");
      }
      assertEquals(2, count("issues", "issue_type='TASK' AND version=1"));
      assertEquals(2, count("issue_history", "true"));
      assertEquals(2, count("outbox_events", "true"));
      assertEquals(0, count("type_migration_receipts", "true"));
      assertEquals(0, count("type_migration_fences", "true"));
    }
    assertEquals(2, apply(q, List.of("TODO")).getMovedCount());
  }

  @Test
  void cancellationWinsAgainstLateApplyWithoutRetiringCurrentType() {
    fixtures.create(A, "first");
    var q = intent("BUG", Map.of());
    var cancelled =
        as(A, ACTOR, "cancel", store.cancel(q.toBuilder().setState("CANCELLING").build()))
            .block(WAIT);
    assertEquals(IssueTypeMoveState.ISSUE_TYPE_MOVE_STATE_CANCELLED, cancelled.getState());
    assertEquals(
        IssueTypeMoveState.ISSUE_TYPE_MOVE_STATE_CANCELLED, apply(q, List.of("TODO")).getState());
    assertEquals(1, count("issues", "issue_type='TASK' AND version=1"));
    assertEquals(0, count("type_migration_fences", "active"));
    assertEquals(2, fixtures.create(A, "after-cancel").number());
  }

  @Test
  void emptyOnlyDeletionAndMissingMappingsRefuseWithoutEffects() {
    var issue = fixtures.create(A, "first");
    var error = assertThrows(DomainException.class, () -> apply(intent(null, Map.of()), List.of()));
    assertEquals("1", error.getDetails().get("issueCount"));
    sql("UPDATE taska.issues SET status_key='CUSTOM' WHERE id='" + issue.id() + "'");
    error =
        assertThrows(DomainException.class, () -> apply(intent("BUG", Map.of()), List.of("TODO")));
    assertEquals("ISSUE_STATUSES_UNMAPPED", error.getDetails().get("reason"));
    assertEquals("CUSTOM", error.getDetails().get("statusKeys"));
    assertEquals(0, count("type_migration_receipts", "true"));
    assertEquals(1, count("issues", "issue_type='TASK' AND status_key='CUSTOM' AND version=1"));
    assertEquals(1, count("issue_history", "true"));
    assertEquals(1, count("outbox_events", "true"));
  }

  @Test
  void migrationLimitCountsAllLiveRowsBeforeAnyEffect() {
    var seed = fixtures.create(A, "limit-seed");
    TenantIssueStorageIntegrationTest.operator
        .sql(
            """
INSERT INTO taska.issues(tenant_id,id,project_id,issue_number,issue_key,issue_type,summary,description,status_key,priority,reporter_id,created_at,updated_at,version)
SELECT tenant_id,gen_random_uuid(),project_id,n,'ABC-'||n,issue_type,summary,description,status_key,priority,reporter_id,now(),now(),1
FROM taska.issues CROSS JOIN generate_series(2,5001) n WHERE id=:id
""")
        .bind("id", seed.id())
        .then()
        .block(WAIT);
    var error =
        assertThrows(DomainException.class, () -> apply(intent("BUG", Map.of()), List.of("TODO")));
    assertEquals("WORKFLOW_MIGRATION_LIMIT", error.getDetails().get("reason"));
    assertEquals(5001, count("issues", "issue_type='TASK' AND version=1"));
    assertEquals(0, count("type_migration_receipts", "true"));
    assertEquals(0, count("type_migration_fences", "true"));
    assertEquals(1, count("issue_history", "true"));
    assertEquals(1, count("outbox_events", "true"));
  }

  @Test
  void applyAndCancelRaceHasOnePermanentOutcomeInEitherLockOrder() throws Exception {
    for (boolean applyFirst : List.of(true, false)) {
      fixtures.reset();
      fixtures.create(A, "race-issue");
      var q = intent("BUG", Map.of());
      var ready = Sinks.<Void>empty();
      var release = Sinks.<Void>empty();
      Mono<IssueTypeMoveOutcome> first =
          applyFirst
              ? store.apply(q, List.of("TODO"), Instant.now().plusSeconds(60), allowed)
              : store.cancel(q.toBuilder().setState("CANCELLING").build());
      var winner =
          as(
                  A,
                  ACTOR,
                  "apply",
                  TenantIssueStorageIntegrationTest.tx.execute(
                      db ->
                          first
                              .doOnNext(ignored -> ready.tryEmitEmpty())
                              .delayUntil(ignored -> release.asMono())))
              .toFuture();
      ready.asMono().block(WAIT);
      var follower =
          as(
                  A,
                  ACTOR,
                  "apply",
                  applyFirst
                      ? store.cancel(q.toBuilder().setState("CANCELLING").build())
                      : store.apply(q, List.of("TODO"), Instant.now().plusSeconds(60), allowed))
              .toFuture();
      try {
        var blocked =
            TenantIssueStorageIntegrationTest.operator
                .sql(
                    "SELECT count(*) AS n FROM pg_stat_activity WHERE wait_event_type='Lock' AND"
                        + " query LIKE '%project_counters%'")
                .map((r, m) -> r.get("n", Long.class))
                .one()
                .repeatWhen(done -> done.delayElements(java.time.Duration.ofMillis(25)))
                .filter(n -> n > 0)
                .next()
                .block(WAIT);
        org.junit.jupiter.api.Assertions.assertNotNull(blocked);
        assertFalse(follower.isDone());
      } finally {
        release.tryEmitEmpty();
      }
      var expected =
          applyFirst
              ? IssueTypeMoveState.ISSUE_TYPE_MOVE_STATE_APPLIED
              : IssueTypeMoveState.ISSUE_TYPE_MOVE_STATE_CANCELLED;
      assertEquals(expected, winner.get(20, TimeUnit.SECONDS).getState());
      assertEquals(expected, follower.get(20, TimeUnit.SECONDS).getState());
      assertEquals(1, count("type_migration_receipts", "true"));
      assertEquals(applyFirst ? 1 : 0, count("issue_history", "event_type='UPDATED'"));
      assertEquals(applyFirst ? 1 : 0, count("outbox_events", "event_type='IssueUpdated'"));
      assertEquals(
          1,
          count(
              "issues",
              applyFirst ? "issue_type='BUG' AND version=2" : "issue_type='TASK' AND version=1"));
    }
  }

  @Test
  void expiredAuthorityWrongTenantAndAlteredCommandCannotReuseReceipt() {
    fixtures.create(A, "first");
    fixtures.create(B, "foreign");
    var q = intent("BUG", Map.of());
    assertThrows(
        DomainException.class,
        () ->
            as(
                    A,
                    ACTOR,
                    "apply",
                    store.apply(q, List.of("TODO"), Instant.now().minusSeconds(1), allowed))
                .block(WAIT));
    assertThrows(
        DomainException.class,
        () ->
            as(
                    B,
                    ACTOR,
                    "apply",
                    store.apply(q, List.of("TODO"), Instant.now().plusSeconds(60), allowed))
                .block(WAIT));
    assertEquals(0, count("type_migration_receipts", "true"));
    assertEquals(1, apply(q, List.of("TODO")).getMovedCount());
    assertEquals(
        DomainStatus.DATA_LOSS,
        assertThrows(
                DomainException.class,
                () ->
                    apply(
                        q.toBuilder().putStatusMappings("TODO", "DONE").build(),
                        List.of("TODO", "DONE")))
            .getStatus());
    assertEquals(1, count("issues", "tenant_id='" + B + "' AND issue_type='TASK' AND version=1"));
    assertEquals(1, count("type_migration_receipts", "true"));
  }
}
