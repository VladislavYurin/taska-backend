package ru.taska.service;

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
class RetentionAuditIT {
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

  private RetentionReceipt receipt() {
    var now = Instant.now();
    return RetentionReceipt.newBuilder()
        .setId(UUID.randomUUID().toString())
        .setCaseId(UUID.randomUUID().toString())
        .setDecisionId(UUID.randomUUID().toString())
        .setEvent("RETENTION_DECISION")
        .setActorId(UUID.randomUUID().toString())
        .setPolicyVersion(1)
        .setSubjectId(UUID.randomUUID().toString())
        .setOwner("auth-service")
        .setDataset("deleted_account_profile")
        .setRecordId(UUID.randomUUID().toString())
        .setSourceVersion(1)
        .setStartEventAt(now.minus(Duration.ofDays(30)).toString())
        .setEraseAfter(now.toString())
        .addLegalBasis("GDPR_17")
        .setDisposition("ANONYMIZE")
        .build();
  }

  @Test
  void exactReplayAndCollision() {
    var r = receipt();
    var writer = new RetentionAuditRpc(db);
    writer.record(r).block(WAIT);
    writer.record(r).block(WAIT);
    assertEquals(
        1,
        count(
            "SELECT count(*) FROM taska.admin_audit_log WHERE id='"
                + r.getId()
                + "' AND details_json->>'result'='RETENTION_DECISION'"));
    var collision = r.toBuilder().setSubjectId(UUID.randomUUID().toString()).build();
    assertThrows(io.grpc.StatusRuntimeException.class, () -> writer.record(collision).block(WAIT));
    assertThrows(
        Exception.class,
        () -> sql("DELETE FROM taska.admin_audit_log WHERE id='" + r.getId() + "'"));
  }

  @Test
  void unsignedAndPrivateInputRejected() {
    var writer = new RetentionAuditRpc(db);
    var r = receipt();
    assertThrows(
        io.grpc.StatusRuntimeException.class, () -> writer.append(Mono.just(r)).block(WAIT));
    assertThrows(
        io.grpc.StatusRuntimeException.class,
        () ->
            writer.record(r.toBuilder().setDataset("someone@example.invalid").build()).block(WAIT));
    assertEquals(
        0, count("SELECT count(*) FROM taska.admin_audit_log WHERE id='" + r.getId() + "'"));
  }
}
