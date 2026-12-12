package ru.taska.tenant.retention;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import io.r2dbc.spi.*;
import java.time.*;
import java.util.*;
import org.junit.jupiter.api.*;
import org.springframework.boot.health.contributor.Status;
import org.springframework.r2dbc.core.DatabaseClient;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.*;
import org.testcontainers.utility.MountableFile;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;

@Testcontainers
@Timeout(90)
class RetentionControlIT {
  @Container static final PostgreSQLContainer<?> pg = new PostgreSQLContainer<>("postgres:16");
  static final String APP_PASSWORD = UUID.randomUUID().toString(),
      DEPLOY_PASSWORD = UUID.randomUUID().toString();
  static final Duration WAIT = Duration.ofSeconds(15);
  static DatabaseClient operator, db;
  static ConnectionFactory app;
  static RetentionConfiguration config;

  static void sql(String sql) {
    operator.sql(sql).fetch().rowsUpdated().block(WAIT);
  }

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
  static void setup() throws Exception {
    for (String ext : List.of("sql", "psql"))
      pg.copyFileToContainer(
          MountableFile.forClasspathResource("db/tenant/bootstrap." + ext),
          "/tmp/bootstrap." + ext);
    var bootstrap =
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
            "service=tenant",
            "-v",
            "schema=taska",
            "-f",
            "/tmp/bootstrap.psql");
    assertEquals(0, bootstrap.getExitCode(), bootstrap.getStderr());
    operator = DatabaseClient.create(factory(pg.getUsername(), pg.getPassword()));
    sql("CREATE SCHEMA tenant_liquibase AUTHORIZATION taska_tenant_migrator");
    sql("REVOKE ALL ON SCHEMA tenant_liquibase FROM PUBLIC");
    sql("ALTER ROLE taska_tenant_app PASSWORD '" + APP_PASSWORD + "'");
    sql("ALTER ROLE taska_tenant_deployer PASSWORD '" + DEPLOY_PASSWORD + "'");

    try (var jdbc =
        java.sql.DriverManager.getConnection(
            pg.getJdbcUrl(), "taska_tenant_deployer", DEPLOY_PASSWORD)) {
      jdbc.createStatement().execute("SET ROLE taska_tenant_migrator");
      var database = new liquibase.database.core.PostgresDatabase();
      database.setConnection(new liquibase.database.jvm.JdbcConnection(jdbc));
      database.setLiquibaseSchemaName("tenant_liquibase");
      new liquibase.Liquibase(
              "db/changelog/db.changelog-master.yaml",
              new liquibase.resource.ClassLoaderResourceAccessor(),
              database)
          .update("");
    }
    app = factory("taska_tenant_app", APP_PASSWORD);
    db = DatabaseClient.create(app);
    config = new RetentionConfiguration(db);
  }

  private RetentionControlRpc control;
  private RetentionReceipts receipts;
  private UUID user = UUID.randomUUID(), caseId = UUID.randomUUID(), hold = UUID.randomUUID();
  private RetentionStep source;

  @BeforeEach
  void fixture() {
    receipts = mock(RetentionReceipts.class);
    when(receipts.flush(any(), anyString())).thenReturn(Mono.empty());
    control = new RetentionControlRpc(app, config, receipts);
    sql(
        "INSERT INTO taska.account_offboarding(user_id,operation_id,state) VALUES('"
            + user
            + "','"
            + caseId
            + "','COMPLETED')");
    source =
        RetentionStep.newBuilder()
            .setPhase(RetentionStep.Phase.SNAPSHOT)
            .setCaseId(caseId.toString())
            .setRecordId(user.toString())
            .setSubjectId(user.toString())
            .setDataset("deleted_account_profile")
            .setSourceVersion(1)
            .setAnchor("ACCOUNT_TOMBSTONED_AT")
            .setConfirmed(true)
            .setStartEventAt(Instant.now().minus(Duration.ofDays(31)).toString())
            .build();
  }

  private String register() {
    return """
    INSERT INTO taska.retention_holds(id,case_id,subject_kind,subject_id,owner_service,reason_code,policy_version,
        created_by,record_refs,legal_basis,case_owner_ref,review_at)
    SELECT '%s','%s','ACCOUNT','%s','auth-service','CLAIM',max(version),gen_random_uuid(),
      '[{"dataset":"deleted_account_profile","recordId":"%s"}]',ARRAY['GDPR_17'],'case-owner',now()+interval '1 day'
      FROM taska.platform_configuration_versions WHERE key='RETENTION_POLICY'
    """
        .formatted(hold, caseId, user, user);
  }

  private RetentionResult run(RetentionStep s) {
    return control.process("auth-service", s).block(WAIT);
  }

  private RetentionStep admit(RetentionResult snap) {
    return source.toBuilder()
        .setPhase(RetentionStep.Phase.ADMIT)
        .setPolicyVersion(snap.getPolicyVersion())
        .setHoldVersion(snap.getHoldVersion())
        .build();
  }

  private long count(String table, String predicate) {
    return db.sql("SELECT count(*) FROM taska." + table + " WHERE " + predicate)
        .map((r, m) -> r.get(0, Long.class))
        .one()
        .block(WAIT);
  }

  @Test
  void externalOwnersReceiveOnlyTheirCurrentGenerationAndBackupHoldsAreRejected() {
    assertThrows(
        Exception.class,
        () ->
            sql(
                register()
                    .replace("auth-service", "platform-operations")
                    .replace("deleted_account_profile", "database_backups")));
    for (var item :
        Map.of(
                "platform-operations",
                "backup_copies",
                "observability",
                "general_technical_logs",
                "security-operations",
                "operational_security_logs")
            .entrySet()) {
      String owner = item.getKey();
      int days = owner.equals("platform-operations") ? 35 : owner.equals("observability") ? 30 : 90;
      var anchor = Instant.parse("2024-02-29T04:05:06Z");
      var record = UUID.randomUUID().toString();
      var request =
          source.toBuilder()
              .setCaseId(record)
              .setRecordId(record)
              .setDataset(item.getValue())
              .setSourceVersion(2)
              .setAnchor(days == 35 ? "ORIGINAL_CAPTURED_AT" : "EVENT_AT")
              .setStartEventAt(anchor.toString())
              .build();
      assertEquals("HELD", control.process("admin-service", request).block(WAIT).getState());
      var snapshot = control.process(owner, request).block(WAIT);
      assertEquals("DUE", snapshot.getState());
      assertEquals("DUE", snapshot.getReason());
      assertEquals(anchor.plus(Duration.ofDays(days)).toString(), snapshot.getDeadline());
      assertEquals(days == 90 ? "RESTRICT" : "ERASE", snapshot.getDisposition());
      var exact =
          request.toBuilder()
              .setPhase(RetentionStep.Phase.ADMIT)
              .setPolicyVersion(snapshot.getPolicyVersion())
              .setHoldVersion(snapshot.getHoldVersion())
              .build();
      var admission = control.process(owner, exact).block(WAIT);
      assertEquals("ADMITTED", admission.getState());
      assertEquals("DUE", admission.getReason());
      var confirm =
          exact.toBuilder()
              .setPhase(RetentionStep.Phase.CONFIRM)
              .setDecisionId(admission.getDecisionId())
              .build();
      assertEquals(
          "HELD",
          control
              .process(owner, confirm.toBuilder().setSourceVersion(3).build())
              .block(WAIT)
              .getState());
      assertEquals("APPLIED", control.process(owner, confirm).block(WAIT).getState());
      assertEquals(
          admission.getDecisionId(), control.process(owner, confirm).block(WAIT).getDecisionId());
    }
  }

  @Test
  void scopedHoldAndReleaseKeepAnchorAndRequireNewSnapshot() {
    var first = run(source);
    assertEquals("DUE", first.getState());
    assertThrows(Exception.class, () -> db.sql(register()).fetch().rowsUpdated().block(WAIT));
    assertThrows(
        Exception.class, () -> sql(register().replace("interval '1 day'", "interval '91 days'")));
    assertThrows(Exception.class, () -> sql(register().replace("deleted_account_profile", "*")));
    sql(register());
    assertEquals("LEGAL_HOLD", run(admit(first)).getReason());
    var other = UUID.randomUUID().toString();
    assertEquals(
        "DUE", run(source.toBuilder().setRecordId(other).setSubjectId(other).build()).getState());
    assertThrows(
        Exception.class,
        () ->
            db.sql(
                    "UPDATE taska.retention_holds SET"
                        + " state='RESOLVED',resolved_by=gen_random_uuid()")
                .fetch()
                .rowsUpdated()
                .block(WAIT));
    sql(
        "UPDATE taska.retention_holds SET state='RESOLVED',resolved_by=gen_random_uuid() WHERE id='"
            + hold
            + "'");
    assertEquals("STALE_SNAPSHOT", run(admit(first)).getReason());
    var fresh = run(source);
    assertEquals(first.getDeadline(), fresh.getDeadline());
    assertEquals("ADMITTED", run(admit(fresh)).getState());
    assertEquals(
        1,
        count("retention_receipts", "decision_id='" + hold + "' AND action='RETENTION_RELEASE'"));
    assertThrows(
        Exception.class,
        () -> sql("DELETE FROM taska.retention_receipts WHERE decision_id='" + hold + "'"));
  }

  @Test
  void billingBookAndRecordAreBoundToOneAdmission() {
    var record = UUID.randomUUID();
    var financial =
        source.toBuilder()
            .setSubjectId(user.toString())
            .setRecordId(record.toString())
            .setDataset("invoices")
            .setAnchor("BOOK_LAST_ENTRY_AT")
            .setBookId(UUID.randomUUID().toString())
            .setFiscalPeriodId(UUID.randomUUID().toString())
            .setClosingRevision(3)
            .setBookClosed(true)
            .setSourceEvidenceRef(UUID.randomUUID().toString())
            .setExtensionsVerified(true)
            .setStartEventAt("2016-02-29T12:15:05.123456Z")
            .build();
    java.util.function.Function<RetentionStep, RetentionResult> billing =
        step -> control.process("billing-service", step).block(WAIT);
    assertEquals(
        "HELD", billing.apply(financial.toBuilder().setBookClosed(false).build()).getState());
    var first = billing.apply(financial);
    assertEquals("DUE", first.getState());
    assertEquals("2022-02-28T12:15:05.123456Z", first.getDeadline());
    sql(
        register()
            .replace("'ACCOUNT'", "'FINANCIAL_FACT'")
            .replace("auth-service", "billing-service")
            .replace("deleted_account_profile", "invoices")
            .replace("GDPR_17", "COMMERCIAL_ART_30"));
    var blocked = financial.toBuilder().setRecordId(user.toString()).build();
    assertEquals("LEGAL_HOLD", billing.apply(blocked).getReason());
    var command =
        financial.toBuilder()
            .setPhase(RetentionStep.Phase.ADMIT)
            .setPolicyVersion(first.getPolicyVersion())
            .setHoldVersion(first.getHoldVersion())
            .build();
    var decision = billing.apply(command);
    assertEquals("ADMITTED", decision.getState());
    assertEquals(decision, billing.apply(command));
    assertEquals(
        "SOURCE_CHANGED",
        billing.apply(command.toBuilder().setClosingRevision(4).build()).getReason());
    var confirm =
        command.toBuilder()
            .setDecisionId(decision.getDecisionId())
            .setPhase(RetentionStep.Phase.CONFIRM)
            .build();
    assertEquals(
        "HELD",
        billing
            .apply(confirm.toBuilder().setFiscalPeriodId(UUID.randomUUID().toString()).build())
            .getState());
    assertEquals("APPLIED", billing.apply(confirm).getState());
    assertEquals("APPLIED", billing.apply(confirm).getState());
    assertEquals(2, count("retention_receipts", "decision_id='" + decision.getDecisionId() + "'"));
  }

  @Test
  void lostAuditAckRetriesExactAdmissionOnlyAndHoldCannotResurrect() {
    var q = admit(run(source));
    when(receipts.flush(any(), eq("RETENTION_DECISION")))
        .thenReturn(Mono.error(new IllegalStateException("unknown")), Mono.empty());
    assertThrows(IllegalStateException.class, () -> run(q));
    var decision = run(q);
    assertEquals("ADMITTED", decision.getState());
    assertEquals(decision, run(q));
    assertEquals("SOURCE_CHANGED", run(q.toBuilder().setSourceVersion(2).build()).getReason());
    assertThrows(Exception.class, () -> sql(register()));
    var confirm =
        q.toBuilder()
            .setPhase(RetentionStep.Phase.CONFIRM)
            .setDecisionId(decision.getDecisionId())
            .build();
    assertEquals(
        "HELD",
        run(confirm.toBuilder().setCaseId(UUID.randomUUID().toString()).build()).getState());
    assertEquals("APPLIED", run(confirm).getState());
    assertEquals("APPLIED", run(confirm).getState());
    assertEquals(2, count("retention_receipts", "decision_id='" + decision.getDecisionId() + "'"));
  }

  @Test
  void missingCorruptPolicyAndStaleGenerationFailClosed() {
    var prior = run(source);
    assertEquals(Status.UP, config.health().block(WAIT).getStatus());
    sql(
        "ALTER TABLE taska.platform_configuration_versions DISABLE TRIGGER"
            + " validate_platform_configuration");
    try {
      sql(
          "INSERT INTO taska.platform_configuration_versions"
              + " VALUES('RETENTION_POLICY',2,'JSON','{}',now(),gen_random_uuid(),now())");
      assertEquals(Status.DOWN, config.health().block(WAIT).getStatus());
      assertEquals("POLICY_NOT_CONFIGURED", run(admit(prior)).getReason());
    } finally {
      sql(
          "ALTER TABLE taska.platform_configuration_versions ENABLE TRIGGER"
              + " validate_platform_configuration");
      sql(
          "INSERT INTO taska.platform_configuration_versions SELECT"
              + " key,3,value_type,default_value,now(),gen_random_uuid(),now() FROM"
              + " taska.platform_configuration_definitions WHERE key='RETENTION_POLICY'");
    }
    assertEquals("STALE_SNAPSHOT", run(admit(prior)).getReason());
    assertEquals(0, count("retention_admissions", "case_id='" + caseId + "'"));
  }

  @Test
  void admissionWaitsForConcurrentHoldAndRereadsOnFreshStatement() throws Exception {
    var command = admit(run(source));
    try (var connection =
            java.sql.DriverManager.getConnection(
                pg.getJdbcUrl(), pg.getUsername(), pg.getPassword());
        var statement = connection.createStatement()) {
      connection.setAutoCommit(false);
      statement.execute(register());
      var pending = control.process("auth-service", command).toFuture();
      long until = System.nanoTime() + Duration.ofSeconds(8).toNanos();
      boolean waiting = false;
      while (System.nanoTime() < until) {
        try (var result =
            statement.executeQuery(
                "SELECT EXISTS(SELECT FROM pg_locks WHERE NOT granted AND"
                    + " pg_backend_pid()=ANY(pg_blocking_pids(pid)))")) {
          result.next();
          if (result.getBoolean(1)) {
            waiting = true;
            break;
          }
        }
        Thread.sleep(25);
      }
      assertTrue(waiting);
      connection.commit();
      assertEquals(
          "LEGAL_HOLD", pending.get(10, java.util.concurrent.TimeUnit.SECONDS).getReason());
      assertEquals(0, count("retention_admissions", "case_id='" + caseId + "'"));
    }
  }

  @Test
  void futureVersionOnlyNeverFallsBackToDefault() {
    sql(
        "ALTER TABLE taska.platform_configuration_versions DISABLE TRIGGER"
            + " immutable_platform_configuration");
    try {
      sql(
          "UPDATE taska.platform_configuration_versions SET effective_at=now()+interval '1 day'"
              + " WHERE key='RETENTION_POLICY'");
      assertEquals(Status.DOWN, config.health().block(WAIT).getStatus());
      assertEquals("POLICY_NOT_CONFIGURED", run(source).getReason());
    } finally {
      sql(
          "UPDATE taska.platform_configuration_versions SET effective_at=created_at WHERE"
              + " key='RETENTION_POLICY'");
      sql(
          "ALTER TABLE taska.platform_configuration_versions ENABLE TRIGGER"
              + " immutable_platform_configuration");
    }
  }

  @Test
  void ordinaryCredentialsAndUnfinishedFreeRoutingCannotAdmit() {
    assertThrows(
        io.grpc.StatusRuntimeException.class, () -> control.process(Mono.just(source)).block(WAIT));
    sql(
        "INSERT INTO taska.free_admission_subjects(owner_id,tenant_id) VALUES('"
            + user
            + "',gen_random_uuid())");
    assertEquals("OFFBOARDING_PENDING", run(admit(run(source))).getReason());
    assertEquals(0, count("retention_admissions", "case_id='" + caseId + "'"));
  }
}
