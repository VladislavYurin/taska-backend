package ru.taska.security.retention;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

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
class ProfileRetentionWorkerIT {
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

  private static long count(String sql) {
    return db.sql(sql).map((r, m) -> r.get(0, Long.class)).one().block(WAIT);
  }

  private static void sql(String sql) {
    db.sql(sql).fetch().rowsUpdated().block(WAIT);
  }

  UUID user = UUID.randomUUID(),
      other = UUID.randomUUID(),
      operation = UUID.randomUUID(),
      decision = UUID.randomUUID();
  ProfileRetentionWorker worker;
  RetentionResult.Builder result;

  @BeforeEach
  void setupCase() {
    sql(
        """
        INSERT INTO taska.users(id,email,display_name,status,account_deleted_at) VALUES
          ('%s','%s@example.invalid','Original','BLOCKED',now()-interval '31 days'),
          ('%s','%s@example.invalid','Other','ACTIVE',NULL)
        """
            .formatted(user, user, other, other));
    sql(
        """
        INSERT INTO taska.account_deletion_operations(id,user_id,session_id,challenge_id,state,steps,key_id,created_at,
          updated_at,access_closed_at,proof_expires_at)
        SELECT '%s',id,gen_random_uuid(),gen_random_uuid(),'ANONYMIZING','{"access":"CLOSED"}','test',now(),now(),account_deleted_at,now()
        FROM taska.users WHERE id='%s'
        """
            .formatted(operation, user));
    result =
        RetentionResult.newBuilder()
            .setState("DUE")
            .setPolicyVersion(1)
            .setHoldVersion(2)
            .setDisposition("ANONYMIZE");
    worker = spy(new ProfileRetentionWorker(factory, null));
    doAnswer(
            inv -> {
              var step = inv.getArgument(0, RetentionStep.class);
              assertEquals(user.toString(), step.getSubjectId());
              assertEquals(operation.toString(), step.getCaseId());
              String deadline =
                  Instant.parse(step.getStartEventAt()).plus(Duration.ofDays(30)).toString();
              return Mono.just(
                  switch (step.getPhase()) {
                    case SNAPSHOT -> result.setDeadline(deadline).build();
                    case ADMIT ->
                        result.setState("ADMITTED").setDecisionId(decision.toString()).build();
                    case CONFIRM -> result.setState("APPLIED").build();
                    default -> throw new AssertionError();
                  });
            })
        .when(worker)
        .request(any());
  }

  @Test
  void confirmedOnlyOnceAndLostAcknowledgmentCannotRecreateIdentity() {
    var first = new java.util.concurrent.atomic.AtomicBoolean(true);
    doAnswer(
            inv ->
                first.getAndSet(false)
                    ? Mono.error(new IllegalStateException("unknown result"))
                    : Mono.just(result.setState("APPLIED").build()))
        .when(worker)
        .request(argThat(q -> q.getPhase() == RetentionStep.Phase.CONFIRM));
    assertThrows(IllegalStateException.class, () -> worker.process(operation).block(WAIT));
    assertEquals(
        1,
        count(
            "SELECT count(*) FROM taska.account_deletion_operations WHERE id='"
                + operation
                + "' AND retention_applied_at IS NOT NULL AND retention_confirmed_at IS NULL"));
    worker.process(operation).block(WAIT);
    worker.process(operation).block(WAIT);
    assertEquals(
        1,
        count(
            "SELECT count(*) FROM taska.account_deletion_operations WHERE id='"
                + operation
                + "' AND retention_confirmed_at IS NOT NULL"));
    assertEquals(
        1,
        count(
            "SELECT count(*) FROM taska.users WHERE id='"
                + user
                + "' AND status='BLOCKED' AND account_deleted_at IS NOT NULL AND profile_version=2"
                + " AND email LIKE '%@deleted.invalid'"));
    assertEquals(
        1,
        count(
            "SELECT count(*) FROM taska.users WHERE id='"
                + other
                + "' AND profile_version=1 AND display_name='Other'"));
    verify(worker, times(2)).request(argThat(q -> q.getPhase() == RetentionStep.Phase.CONFIRM));
  }

  @Test
  void holdAndIncompleteMembershipsNeverAdmit() {
    result.setState("HELD").setReason("LEGAL_HOLD");
    worker.process(operation).block(WAIT);
    result.setState("DUE").setReason("DUE");
    sql(
        "UPDATE taska.account_deletion_operations SET state='REMOVING_MEMBERSHIPS' WHERE id='"
            + operation
            + "'");
    worker.process(operation).block(WAIT);
    verify(worker, never()).request(argThat(q -> q.getPhase() == RetentionStep.Phase.ADMIT));
    assertEquals(
        1, count("SELECT count(*) FROM taska.users WHERE id='" + user + "' AND profile_version=1"));
  }

  @Test
  void concurrentChangeDoesNotModifyProfile() {
    doAnswer(
            inv -> {
              sql(
                  "UPDATE taska.users SET profile_version=profile_version+1 WHERE id='"
                      + user
                      + "'");
              return Mono.just(
                  result.setState("ADMITTED").setDecisionId(decision.toString()).build());
            })
        .when(worker)
        .request(argThat(q -> q.getPhase() == RetentionStep.Phase.ADMIT));
    assertThrows(IllegalStateException.class, () -> worker.process(operation).block(WAIT));
    assertEquals(
        1,
        count(
            "SELECT count(*) FROM taska.users WHERE id='"
                + user
                + "' AND display_name='Original'"));
    assertEquals(
        0,
        count(
            "SELECT count(*) FROM taska.account_deletion_operations WHERE id='"
                + operation
                + "' AND retention_applied_at IS NOT NULL"));
  }
}
