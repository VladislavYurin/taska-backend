package ru.taska.security.grant;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

import io.r2dbc.spi.ConnectionFactories;
import io.r2dbc.spi.ConnectionFactory;
import io.r2dbc.spi.ConnectionFactoryOptions;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.r2dbc.connection.R2dbcTransactionManager;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.transaction.reactive.TransactionalOperator;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.AdminGrantCreated;
import ru.taska.api.b2b.v1.AdminGrantRequest;
import ru.taska.api.b2b.v1.AdminScope;
import ru.taska.api.b2b.v1.MutationOptions;
import ru.taska.api.b2b.v1.PageRequest;
import ru.taska.api.b2b.v1.TrustedTenantContext;
import ru.taska.exception.DomainException;
import ru.taska.security.grant.AdminGrantCommands.Actor;
import ru.taska.security.oauth.AdminGrantAuthority;
import ru.taska.security.oauth.OAuthIntrospectionClient;
import ru.taska.security.tenant.AdminIntegrationAccess;

@Testcontainers
@Timeout(90)
class AdminGrantStoreIT {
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
      session = UUID.randomUUID(),
      first = UUID.randomUUID(),
      second = UUID.randomUUID();
  Actor actor = new Actor(user, session, 1);
  AdminGrantStore store;
  AdminGrantAuthority authority;

  @BeforeEach
  void fixture() {
    sql(
        "INSERT INTO taska.users(id,email,display_name,status,global_role) VALUES('%s','%s@example.invalid','Owned','ACTIVE','GLOBAL_ADMIN')"
            .formatted(user, user));
    sql(
        "INSERT INTO taska.web_sessions(id,user_id,state,assurance,auth_version,created_at,expires_at) VALUES('%s','%s','ACTIVE','ADMIN_EMAIL_MFA',1,now(),now()+interval '1 hour')"
            .formatted(session, user));
    store =
        new AdminGrantStore(
            db,
            TransactionalOperator.create(new R2dbcTransactionManager(factory)),
            Base64.getEncoder().encodeToString(new byte[32]));
    authority = new AdminGrantAuthority(db, mock(OAuthIntrospectionClient.class));
  }

  MutationOptions key() {
    return MutationOptions.newBuilder().setIdempotencyKey(UUID.randomUUID().toString()).build();
  }

  AdminGrantRequest.Builder request() {
    return AdminGrantRequest.newBuilder()
        .setName("fixture")
        .setKind(AdminGrantRequest.KindValue.KIND_PAT)
        .setLevel(AdminGrantRequest.LevelValue.LEVEL_READ)
        .setExpiresInDays(2)
        .setScope(
            AdminScope.newBuilder()
                .setKind(AdminScope.KindValue.KIND_TENANT_SET)
                .addTenantIds(first.toString()));
  }

  AdminGrantCreated issue(MutationOptions k, AdminGrantRequest.Builder value) {
    return store.mutate(actor, "CREATE", null, value.build(), k).block(WAIT);
  }

  TrustedTenantContext live(String secret) {
    return authority.pat(secret).block(WAIT).toBuilder()
        .setExpiresAt(Instant.now().plusSeconds(30).toString())
        .build();
  }

  @Test
  void issuanceRequiresMfaAndCompetingRetriesProduceOneReceipt() {
    var k = key();
    sql("UPDATE taska.web_sessions SET assurance='PASSWORD' WHERE id='" + session + "'");
    assertThrows(DomainException.class, () -> issue(k, request()));
    assertEquals(
        0, count("SELECT count(*) FROM taska.integration_grants WHERE user_id='" + user + "'"));
    sql("UPDATE taska.web_sessions SET assurance='ADMIN_EMAIL_MFA' WHERE id='" + session + "'");
    var v = request().build();
    var issued =
        Mono.zip(
                store.mutate(actor, "CREATE", null, v, k),
                store.mutate(actor, "CREATE", null, v, k))
            .block(WAIT);
    assertTrue(issued.getT1().equals(issued.getT2()));
    assertThrows(DomainException.class, () -> issue(k, request().setName("changed")));
    assertEquals(
        1,
        count(
            "SELECT count(*) FROM taska.admin_grant_audit WHERE channel='WEB_GLOBAL' AND actor_id='"
                + user
                + "'"));
    assertEquals(
        1, store.list(actor, PageRequest.getDefaultInstance()).block(WAIT).getItemsCount());
    sql(
        "UPDATE taska.admin_grant_receipts SET created_at=now()-interval '61 seconds' WHERE"
            + " actor_id='"
            + user
            + "'");
    assertThrows(DomainException.class, () -> issue(k, request()));
    store.cleanup().block(WAIT);
    assertEquals(
        0,
        count(
            "SELECT count(*) FROM taska.admin_grant_receipts WHERE sealed_secret IS NOT NULL AND"
                + " actor_id='"
                + user
                + "'"));
  }

  @Test
  void signedTargetNeverEscapesGrantAndReplaceInvalidatesOldVersion() {
    var v = issue(key(), request());
    var c = live(v.getSecret());
    assertNotNull(authority.mcpPat(v.getSecret()).block(WAIT));
    assertThrows(
        IllegalArgumentException.class, () -> AdminIntegrationAccess.select(c, second.toString()));
    var a = AdminIntegrationAccess.select(c, first.toString());
    var facts = authority.verify(a).block(WAIT);
    assertTrue(facts.getGlobalAdmin());
    assertFalse(facts.getWebMfa());
    assertNull(authority.verify(a.toBuilder().addScopes("write").build()).block(WAIT));
    assertNull(
        authority.verify(a.toBuilder().setCredentialId(second.toString()).build()).block(WAIT));
    var grant = v.getGrant().getId();
    var replacement =
        request()
            .setScope(AdminScope.newBuilder().setKind(AdminScope.KindValue.KIND_PLATFORM))
            .setLevel(AdminGrantRequest.LevelValue.LEVEL_MODIFY)
            .setManageGlobalAccounts(true)
            .build();
    store
        .mutate(
            actor, "REPLACE", grant, replacement, key().toBuilder().setExpectedVersion("1").build())
        .block(WAIT);
    assertNull(authority.verify(a).block(WAIT));
    var platform = live(v.getSecret());
    assertTrue(AdminIntegrationAccess.accounts(platform));
    assertFalse(
        AdminIntegrationAccess.accounts(AdminIntegrationAccess.select(platform, first.toString())));
    assertThrows(
        DomainException.class,
        () ->
            store
                .mutate(
                    actor, "REVOKE", grant, null, key().toBuilder().setExpectedVersion("1").build())
                .block(WAIT));
    assertNotNull(authority.verify(platform).block(WAIT));
    store
        .mutate(actor, "REVOKE", grant, null, key().toBuilder().setExpectedVersion("2").build())
        .block(WAIT);
    assertNull(authority.verify(platform).block(WAIT));
    assertNull(authority.pat(v.getSecret()).block(WAIT));
    assertNull(authority.mcpPat(v.getSecret()).block(WAIT));
  }

  @Test
  void roleOrGenerationLossInvalidatesLiveCredential() {
    var token = issue(key(), request());
    var a = AdminIntegrationAccess.select(live(token.getSecret()), first.toString());
    sql("UPDATE taska.users SET global_role='USER' WHERE id='" + user + "'");
    assertNull(authority.verify(a).block(WAIT));
    assertNull(authority.pat(token.getSecret()).block(WAIT));
    sql("UPDATE taska.users SET global_role='GLOBAL_ADMIN',auth_version=2 WHERE id='" + user + "'");
    assertNull(authority.verify(a).block(WAIT));
  }

  @Test
  void invalidShapesNeverReachStorage() {
    assertThrows(
        DomainException.class, () -> issue(key(), request().setManageGlobalAccounts(true)));
    assertThrows(
        DomainException.class,
        () ->
            issue(
                key(),
                request()
                    .setScope(
                        AdminScope.newBuilder().setKind(AdminScope.KindValue.KIND_TENANT_SET))));
    var all =
        AdminScope.newBuilder()
            .setKind(AdminScope.KindValue.KIND_TENANT_SET)
            .addTenantIds(first.toString())
            .addTenantIds(second.toString());
    assertThrows(
        DomainException.class,
        () ->
            issue(
                key(),
                request()
                    .setScope(all)
                    .setManageGlobalAccounts(true)
                    .setLevel(AdminGrantRequest.LevelValue.LEVEL_MODIFY)));
    assertThrows(
        DomainException.class,
        () -> issue(key(), request().setScope(all.addTenantIds(first.toString()))));
    assertEquals(
        0, count("SELECT count(*) FROM taska.integration_grants WHERE user_id='" + user + "'"));
  }

  @Test
  void oauthMetadataReflectsGenerationLossAndCannotReactivateOldGrant() {
    String client = "https://owned.invalid/oauth-client";
    var payload = request().setKind(AdminGrantRequest.KindValue.KIND_OAUTH).setOauthClientId(client);
    var created = issue(key(), payload);
    assertFalse(created.hasSecret());
    assertTrue(created.getGrant().hasActive());
    assertTrue(created.getGrant().getActive());
    assertEquals(client, created.getGrant().getOauthClientId());
    sql("UPDATE taska.users SET auth_version=2 WHERE id='" + user + "'");
    assertThrows(DomainException.class, () -> store.list(actor, PageRequest.getDefaultInstance()).block(WAIT));
    UUID freshSession = UUID.randomUUID();
    sql("INSERT INTO taska.web_sessions(id,user_id,state,assurance,auth_version,created_at,expires_at) "
        + "VALUES('%s','%s','ACTIVE','ADMIN_EMAIL_MFA',2,now(),now()+interval '1 hour')".formatted(freshSession, user));
    var fresh = new Actor(user, freshSession, 2);
    var current = store.list(fresh, PageRequest.getDefaultInstance()).block(WAIT).getItems(0);
    assertFalse(current.getActive());
    assertFalse(current.getRevoked());
    assertEquals(client, current.getOauthClientId());
    long before = count("SELECT count(*) FROM taska.admin_grant_audit WHERE actor_id='" + user + "'");
    assertThrows(DomainException.class, () -> store.mutate(fresh, "REPLACE", current.getId(), payload.build(),
        key().toBuilder().setExpectedVersion(current.getVersion()).build()).block(WAIT));
    assertEquals(before, count("SELECT count(*) FROM taska.admin_grant_audit WHERE actor_id='" + user + "'"));
    assertEquals(current, store.list(fresh, PageRequest.getDefaultInstance()).block(WAIT).getItems(0));
  }

  @Test
  void listDistinguishesActiveExpiredAndRevokedWithoutChangingStateOrLeakingSecrets() {
    var active = issue(key(), request());
    var expired = issue(key(), request());
    var revoked = issue(key(), request());
    sql("UPDATE taska.integration_grants SET created_at=now()-interval '2 days',expires_at=now()-interval '1 second' WHERE id='"
        + expired.getGrant().getId() + "'");
    store.mutate(actor, "REVOKE", revoked.getGrant().getId(), null,
        key().toBuilder().setExpectedVersion("1").build()).block(WAIT);
    var page = store.list(actor, PageRequest.getDefaultInstance()).block(WAIT);
    for (var item : page.getItemsList()) {
      assertTrue(item.hasActive());
      assertEquals(item.getId().equals(active.getGrant().getId()), item.getActive());
      assertEquals(item.getId().equals(revoked.getGrant().getId()), item.getRevoked());
      assertFalse(item.hasOauthClientId());
    }
    assertEquals(3, page.getItemsCount());
    assertEquals(4, count("SELECT count(*) FROM taska.admin_grant_audit WHERE actor_id='" + user + "'"));
    assertEquals(page, store.list(actor, PageRequest.getDefaultInstance()).block(WAIT));
    for (var issued : List.of(active, expired, revoked)) assertFalse(page.toString().contains(issued.getSecret()));
  }

  @Test
  void invalidClientIdNamesFieldAndLeavesNoPartialGrantReceiptOrAudit() {
    for (String client : List.of("", " ", " leading", "line\nbreak", "x".repeat(301))) {
      var error = assertThrows(DomainException.class, () -> issue(key(),
          request().setKind(AdminGrantRequest.KindValue.KIND_OAUTH).setOauthClientId(client)));
      assertEquals("oauthClientId", error.getDetails().get("field"));
      assertEquals("VALIDATION_FAILED", error.getDetails().get("code"));
      assertEquals(2, error.getDetails().size());
    }
    var missing = assertThrows(DomainException.class,
        () -> issue(key(), request().setKind(AdminGrantRequest.KindValue.KIND_OAUTH)));
    assertEquals("oauthClientId", missing.getDetails().get("field"));
    assertEquals("REQUIRED", missing.getDetails().get("violation"));
    for (String table : List.of("integration_grants", "admin_grant_receipts", "admin_grant_audit")) {
      String owner = table.equals("integration_grants") ? "user_id" : "actor_id";
      assertEquals(0, count("SELECT count(*) FROM taska." + table + " WHERE " + owner + "='" + user + "'"));
    }
  }
}
