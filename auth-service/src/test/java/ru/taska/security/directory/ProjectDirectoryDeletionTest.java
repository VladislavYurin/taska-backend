package ru.taska.security.directory;

import static org.junit.jupiter.api.Assertions.*;

import io.r2dbc.spi.*;
import java.time.Duration;
import java.util.*;
import org.junit.jupiter.api.*;
import org.springframework.r2dbc.core.DatabaseClient;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.*;
import ru.taska.api.b2b.v1.*;

@Testcontainers
class ProjectDirectoryDeletionTest {
  @Container static final PostgreSQLContainer<?> PG = new PostgreSQLContainer<>("postgres:16");
  static final Duration WAIT = Duration.ofSeconds(15);
  static DatabaseClient db;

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
  }

  @Test
  void onlyTombstonesRenderAsDeletedRegardlessOfMembershipOrEmailReuse() {
    UUID former = UUID.randomUUID(),
        active = UUID.randomUUID(),
        suspended = UUID.randomUUID(),
        unknown = UUID.randomUUID();
    db.sql(
            "INSERT INTO taska.users(id,email,display_name,status,account_deleted_at) VALUES "
                + "(:former,'archive@example.invalid','Private old name','BLOCKED',now()),"
                + "(:active,'same@example.invalid','Удалённый пользователь','ACTIVE',null),"
                + "(:suspended,'hidden@example.invalid','Not visible','ACTIVE',null)")
        .bind("former", former)
        .bind("active", active)
        .bind("suspended", suspended)
        .then()
        .block(WAIT);
    var batch = MembershipValidationBatch.newBuilder();
    for (var user : List.of(former, active, suspended, unknown)) {
      var state =
          user.equals(former)
              ? Membership.StateValue.STATE_REMOVED
              : user.equals(suspended)
                  ? Membership.StateValue.STATE_SUSPENDED
                  : Membership.StateValue.STATE_ACTIVE;
      batch.addItems(
          MembershipValidation.newBuilder()
              .setUserId(user.toString())
              .setFound(true)
              .setMembership(
                  MembershipSnapshot.newBuilder().setState(state).setUserId(user.toString())));
    }
    var directory = new ProjectDirectoryRpc(db, null);
    var view =
        directory
            .resolve(batch.build(), Set.of(former, active, suspended, unknown), true)
            .block(WAIT);
    assertEquals(2, view.getItemsCount());
    var removed =
        view.getItemsList().stream()
            .filter(v -> v.getUserId().equals(former.toString()))
            .findFirst()
            .orElseThrow();
    assertEquals("Удалённый пользователь", removed.getDisplayName());
    assertTrue(removed.getDeleted());
    assertTrue(removed.getEmail().isEmpty());
    assertFalse(view.toString().contains("Private old name"));
    var history = directory.resolve(batch.build(), Set.of(active), false).block(WAIT);
    assertEquals(1, history.getItemsCount());
    assertEquals("Удалённый пользователь", history.getItems(0).getDisplayName());
    assertFalse(history.getItems(0).hasDeleted());
    assertTrue(history.getItems(0).getEmail().isEmpty());
  }
}
