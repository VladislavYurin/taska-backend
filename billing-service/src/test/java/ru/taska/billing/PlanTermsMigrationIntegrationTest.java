package ru.taska.billing;

import static org.junit.jupiter.api.Assertions.*;

import io.r2dbc.spi.*;
import java.time.*;
import java.util.*;
import org.junit.jupiter.api.*;
import org.springframework.r2dbc.core.DatabaseClient;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.*;
import org.testcontainers.utility.MountableFile;

@Testcontainers
@Timeout(120)
class PlanTermsMigrationIntegrationTest {
  @Container static final PostgreSQLContainer<?> pg = new PostgreSQLContainer<>("postgres:16");
  static final Duration WAIT = Duration.ofSeconds(20);
  static final UUID OLD = UUID.randomUUID();
  static final String APP_PASSWORD = UUID.randomUUID().toString(),
      DEPLOY_PASSWORD = UUID.randomUUID().toString();
  static DatabaseClient operator, app;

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

  static void sql(String query) {
    operator.sql(query).fetch().rowsUpdated().block(WAIT);
  }

  @BeforeAll
  static void migrateFromPreviousRelease() throws Exception {
    for (String ext : List.of("sql", "psql"))
      pg.copyFileToContainer(
          MountableFile.forClasspathResource("db/tenant/bootstrap." + ext),
          "/tmp/bootstrap." + ext);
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
    operator = DatabaseClient.create(factory(pg.getUsername(), pg.getPassword()));
    sql("CREATE SCHEMA billing_liquibase AUTHORIZATION taska_billing_migrator");
    sql("ALTER ROLE taska_billing_app PASSWORD '" + APP_PASSWORD + "'");
    sql("ALTER ROLE taska_billing_deployer PASSWORD '" + DEPLOY_PASSWORD + "'");
    // Use the canonical changelog path for both releases: checksums/identity are unchanged.
    var baseline =
        new BillingConfiguration()
            .registryLiquibase(pg.getJdbcUrl(), "taska_billing_deployer", DEPLOY_PASSWORD);
    try (var connection = Objects.requireNonNull(baseline.getDataSource()).getConnection()) {
      var database =
          liquibase.database.DatabaseFactory.getInstance()
              .findCorrectDatabaseImplementation(
                  new liquibase.database.jvm.JdbcConnection(connection));
      database.setLiquibaseSchemaName("billing_liquibase");
      try (var migration =
          new liquibase.Liquibase(
              "db/changelog/db.changelog-master.yaml",
              new liquibase.resource.ClassLoaderResourceAccessor(),
              database)) {
        migration.update(14, new liquibase.Contexts(), new liquibase.LabelExpression());
      }
    }
    assertEquals(
        14L,
        operator
            .sql("SELECT count(*) AS n FROM billing_liquibase.databasechangelog")
            .map((r, m) -> r.get("n", Long.class))
            .one()
            .block(WAIT));
    insert(OLD);
    new BillingConfiguration()
        .registryLiquibase(pg.getJdbcUrl(), "taska_billing_deployer", DEPLOY_PASSWORD)
        .afterPropertiesSet();
    new BillingConfiguration()
        .registryLiquibase(pg.getJdbcUrl(), "taska_billing_deployer", DEPLOY_PASSWORD)
        .afterPropertiesSet();
    app = DatabaseClient.create(factory("taska_billing_app", APP_PASSWORD));
    new BillingConfiguration()
        .safeRuntimeRole(factory("taska_billing_app", APP_PASSWORD))
        .afterPropertiesSet();
  }

  static void insert(UUID tenant) {
    sql(
        "INSERT INTO"
            + " taska.subscriptions(tenant_id,selected_plan_version_id,selected_terms_snapshot,mode)"
            + " VALUES('"
            + tenant
            + "','00000000-0000-8000-8000-000000000001','{}','FREE')");
  }

  @Test
  void previousSubscriptionIsBackfilledAndFinalRlsHasNoExtraPolicy() {
    assertEquals(
        1L,
        app.sql("SELECT count(*) AS n FROM taska.catalog_subscriber_routes WHERE tenant_id=:t")
            .bind("t", OLD)
            .map((r, m) -> r.get("n", Long.class))
            .one()
            .block(WAIT));
    assertTrue(
        Boolean.TRUE.equals(
            operator
                .sql(
                    "SELECT created_at='-infinity'::timestamptz AS old FROM taska.subscriptions"
                        + " WHERE tenant_id=:t")
                .bind("t", OLD)
                .map((r, m) -> r.get("old", Boolean.class))
                .one()
                .block(WAIT)));
    assertEquals(
        List.of("tenant_guard"),
        operator
            .sql(
                "SELECT policyname FROM pg_policies WHERE schemaname='taska' AND"
                    + " tablename='subscriptions' ORDER BY policyname")
            .map((r, m) -> r.get("policyname", String.class))
            .all()
            .collectList()
            .block(WAIT));
    assertEquals(
        0L,
        app.sql("SELECT count(*) AS n FROM taska.subscriptions")
            .map((r, m) -> r.get("n", Long.class))
            .one()
            .block(WAIT));
    assertEquals(
        0L,
        app.sql("SELECT count(*) AS n FROM taska.change_notices")
            .map((r, m) -> r.get("n", Long.class))
            .one()
            .block(WAIT));
  }

  @Test
  void insertRegistersRoutingUuidWithoutGrantingIndexDml() {
    UUID tenant = UUID.randomUUID();
    Instant before = Instant.now();
    insert(tenant);
    assertEquals(
        tenant,
        app.sql("SELECT tenant_id FROM taska.catalog_subscriber_routes WHERE tenant_id=:t")
            .bind("t", tenant)
            .map((r, m) -> r.get("tenant_id", UUID.class))
            .one()
            .block(WAIT));
    Instant created =
        operator
            .sql("SELECT created_at FROM taska.subscriptions WHERE tenant_id=:t")
            .bind("t", tenant)
            .map((r, m) -> r.get("created_at", OffsetDateTime.class).toInstant())
            .one()
            .block(WAIT);
    assertFalse(created.isBefore(before.minusSeconds(1)));
    assertFalse(created.isAfter(Instant.now()));
    assertThrows(
        Exception.class,
        () ->
            app.sql("DELETE FROM taska.catalog_subscriber_routes WHERE tenant_id=:t")
                .bind("t", tenant)
                .fetch()
                .rowsUpdated()
                .block(WAIT));
    assertThrows(
        Exception.class,
        () ->
            app.sql("INSERT INTO taska.catalog_subscriber_routes VALUES(:t)")
                .bind("t", UUID.randomUUID())
                .fetch()
                .rowsUpdated()
                .block(WAIT));
  }
}
