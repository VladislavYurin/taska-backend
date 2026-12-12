package ru.taska.security.account;

import static org.junit.jupiter.api.Assertions.*;

import io.r2dbc.spi.*;
import java.util.*;
import org.junit.jupiter.api.*;
import org.springframework.r2dbc.connection.R2dbcTransactionManager;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.transaction.reactive.TransactionalOperator;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.*;
import reactor.core.publisher.*;
import ru.taska.api.b2b.v1.*;
import ru.taska.exception.DomainException;

@Testcontainers
@Timeout(90)
class GlobalAccountStoreIntegrationTest {
  @Container static final PostgreSQLContainer<?> PG = new PostgreSQLContainer<>("postgres:16");
  static DatabaseClient db;
  static TransactionalOperator tx;
  static final java.time.Duration WAIT = java.time.Duration.ofSeconds(25);
  final UUID admin = UUID.randomUUID(), other = UUID.randomUUID(), target = UUID.randomUUID();
  GlobalAccountStore store;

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
    tx = TransactionalOperator.create(new R2dbcTransactionManager(f));
  }

  static void sql(String s) {
    db.sql(s).fetch().rowsUpdated().block(WAIT);
  }

  static long count(String s) {
    return db.sql(s).map((r, m) -> ((Number) r.get(0)).longValue()).one().block(WAIT);
  }

  @BeforeEach
  void seed() {
    sql(
        "TRUNCATE taska.users, taska.administrative_deletions, taska.global_account_audit,"
            + " taska.outbox_events CASCADE");
    for (UUID id : List.of(admin, other, target)) {
      db.sql(
              """
              INSERT INTO taska.users(id,email,display_name,status,global_role,email_verified_at)
              VALUES(:id,:mail,'private profile','ACTIVE',:role,now())
              """)
          .bind("id", id)
          .bind("mail", id + "@example.invalid")
          .bind("role", id.equals(target) ? "USER" : "GLOBAL_ADMIN")
          .then()
          .block(WAIT);
      db.sql(
              """
              INSERT INTO taska.web_sessions(id,user_id,state,assurance,auth_version,created_at,expires_at)
              VALUES(:id,:id,'ACTIVE','ADMIN_EMAIL_MFA',1,now(),now()+interval '10 minutes')
              """)
          .bind("id", id)
          .then()
          .block(WAIT);
    }
    store = new GlobalAccountStore(db, tx);
  }

  TrustedTenantContext web(UUID id, String action) {
    return TrustedTenantContext.newBuilder()
        .setCredentialKind(CredentialKind.CREDENTIAL_KIND_WEB_GLOBAL)
        .setActorUserId(id.toString())
        .setSessionId(id.toString())
        .setCredentialId(id.toString())
        .setIssuerService("api-gateway")
        .setAudienceService("auth-service")
        .setActorGeneration("1")
        .addScopes("account:write")
        .setAction(action)
        .build();
  }

  Mono<AdminAccount> change(UUID actor, UUID id, String action, int version, UUID key) {
    return store.change(
        web(actor, "changeGlobalAccount"),
        id,
        AdminAccountRequest.newBuilder()
            .setReason("private operator evidence")
            .setConfirmed(true)
            .setAction(AdminAccountRequest.ActionValue.valueOf("ACTION_" + action))
            .build(),
        MutationOptions.newBuilder()
            .setIdempotencyKey(key.toString())
            .setExpectedVersion(Integer.toString(version))
            .build());
  }

  void denied(String code, Mono<?> work) {
    var failure = assertThrows(DomainException.class, () -> work.block(WAIT));
    assertEquals(code, failure.getDetails().get("code"));
  }

  @Test
  void blockUnblockReplayAndAuditUseTheRealActorButNoPrivateTextInEvents() {
    var key = UUID.randomUUID();
    var before = store.read(web(admin, "getGlobalAccount"), target).block(WAIT);
    assertEquals("1", before.getVersion());
    var blocked = change(admin, target, "BLOCK", 1, key).block(WAIT);
    assertEquals(AdminAccount.StateValue.STATE_BLOCKED, blocked.getState());
    assertEquals("2", blocked.getVersion());
    denied("IDEMPOTENCY_CONFLICT", change(admin, target, "UNBLOCK", 2, key));
    denied("VERSION_CONFLICT", change(admin, target, "UNBLOCK", 1, UUID.randomUUID()));
    var after = change(admin, target, "UNBLOCK", 2, UUID.randomUUID()).block(WAIT);
    assertEquals(AdminAccount.StateValue.STATE_ACTIVE, after.getState());
    assertEquals("3", after.getVersion());
    assertEquals(blocked, change(admin, target, "BLOCK", 1, key).block(WAIT));
    assertEquals(
        2,
        count(
            "SELECT count(*) FROM taska.global_account_audit WHERE actor_id='"
                + admin
                + "' AND target_id='"
                + target
                + "'"));
    assertEquals(2, count("SELECT count(*) FROM taska.outbox_events"));
    assertEquals(
        0, count("SELECT count(*) FROM taska.outbox_events WHERE payload::text LIKE '%private%'"));
    assertEquals(
        0,
        count(
            "SELECT count(*) FROM taska.web_sessions WHERE user_id='"
                + target
                + "' AND revoked_at IS NULL"));
  }

  @Test
  void promotionRevokesFormerSessionsAndDemotionPreventsReplay() {
    var actorKey = UUID.randomUUID();
    var promoted = change(other, target, "SET_GLOBAL_ADMIN_ROLE", 1, actorKey).block(WAIT);
    assertEquals(AdminAccount.RoleValue.ROLE_GLOBAL_ADMIN, promoted.getRole());
    denied("SCOPE_DENIED", store.read(web(target, "getGlobalAccount"), admin));
    var demoted = change(admin, other, "SET_USER_ROLE", 1, UUID.randomUUID()).block(WAIT);
    assertEquals(AdminAccount.RoleValue.ROLE_USER, demoted.getRole());
    denied("SCOPE_DENIED", change(other, target, "SET_GLOBAL_ADMIN_ROLE", 1, actorKey));
    assertEquals(2, count("SELECT count(*) FROM taska.global_account_audit"));
  }

  @Test
  void concurrentSelfDemotionsCannotRemoveTheLastAdministrator() {
    var pair =
        Mono.zip(
                change(admin, admin, "SET_USER_ROLE", 1, UUID.randomUUID()).materialize(),
                change(other, other, "BLOCK", 1, UUID.randomUUID()).materialize())
            .block(WAIT);
    assertEquals(1, List.of(pair.getT1(), pair.getT2()).stream().filter(Signal::isOnNext).count());
    Throwable denied = (pair.getT1().isOnError() ? pair.getT1() : pair.getT2()).getThrowable();
    assertEquals(
        "LAST_ADMIN", assertInstanceOf(DomainException.class, denied).getDetails().get("code"));
    assertEquals(
        1,
        count(
            "SELECT count(*) FROM taska.users WHERE status='ACTIVE' AND"
                + " global_role='GLOBAL_ADMIN'"));
    assertEquals(1, count("SELECT count(*) FROM taska.global_account_audit"));
  }

  @Test
  void unrelatedChangesDoNotAdvanceVersionAndTombstoneCannotBeReopened() {
    String suffix = " WHERE id='" + target + "'";
    var c = web(admin, "getGlobalAccount");
    sql("UPDATE taska.users SET display_name='changed'" + suffix);
    assertEquals("1", store.read(c, target).block(WAIT).getVersion());
    sql("UPDATE taska.users SET status='LOCKED'" + suffix);
    assertEquals(
        AdminAccount.StateValue.STATE_LOCKED, store.read(c, target).block(WAIT).getState());
    denied("VERSION_CONFLICT", change(admin, target, "BLOCK", 1, UUID.randomUUID()));
    denied("INVALID_STATE", change(admin, target, "BLOCK", 2, UUID.randomUUID()));
    sql("UPDATE taska.users SET status='INVITED'" + suffix);
    assertEquals(
        AdminAccount.StateValue.STATE_INVITED, store.read(c, target).block(WAIT).getState());
    change(admin, target, "BLOCK", 3, UUID.randomUUID()).block(WAIT);
    assertEquals(
        AdminAccount.StateValue.STATE_INVITED,
        change(admin, target, "UNBLOCK", 4, UUID.randomUUID()).block(WAIT).getState());
    sql("UPDATE taska.users SET status='BLOCKED',account_deleted_at=now()" + suffix);
    var deleted = store.read(c, target).block(WAIT);
    assertEquals("6", deleted.getVersion());
    assertEquals(AdminAccount.StateValue.STATE_DELETED, deleted.getState());
    denied("INVALID_STATE", change(admin, target, "UNBLOCK", 6, UUID.randomUUID()));
    denied("RESOURCE_NOT_FOUND", store.read(c, UUID.randomUUID()));
  }

  @Test
  void scopeGenerationMfaAndLiveGrantAreAllRequiredEvenForRead() {
    var c = web(admin, "getGlobalAccount");
    sql("UPDATE taska.web_sessions SET assurance='PASSWORD' WHERE user_id='" + admin + "'");
    denied("SCOPE_DENIED", store.read(c, target));
    denied("SCOPE_DENIED", store.read(web(target, "getGlobalAccount"), admin));
    UUID grant = UUID.randomUUID();
    sql(
        "INSERT INTO"
            + " taska.integration_grants(id,user_id,kind,scope_type,access_level,permissions,version,created_at)"
            + " VALUES('"
            + grant
            + "','"
            + admin
            + "','ADMIN','PLATFORM','MODIFY',ARRAY['ACCOUNT_ADMIN'],1,now())");
    var full =
        c.toBuilder()
            .clearSessionId()
            .setGrantId(grant.toString())
            .setGrantGeneration("1")
            .setCredentialKind(CredentialKind.CREDENTIAL_KIND_ADMIN_PAT)
            .clearScopes()
            .addScopes("accounts:manage")
            .setAdministrativeScope(
                AdminScope.newBuilder().setKind(AdminScope.KindValue.KIND_PLATFORM))
            .setAdministrativeLevel(AdminGrant.LevelValue.LEVEL_MODIFY)
            .setManageGlobalAccounts(true)
            .build();
    for (var weak :
        List.of(
            full.toBuilder().setAdministrativeLevel(AdminGrant.LevelValue.LEVEL_READ),
            full.toBuilder()
                .setAdministrativeScope(
                    AdminScope.newBuilder().setKind(AdminScope.KindValue.KIND_TENANT_SET)),
            full.toBuilder().setGrantGeneration("2"),
            full.toBuilder().setManageGlobalAccounts(false),
            full.toBuilder().setCredentialKind(CredentialKind.CREDENTIAL_KIND_USER_PAT))) {
      denied("SCOPE_DENIED", store.read(weak.build(), target));
      denied(
          "SCOPE_DENIED",
          store.change(
              weak.setAction("changeGlobalAccount").build(),
              target,
              AdminAccountRequest.newBuilder()
                  .setConfirmed(true)
                  .setReason("fixture")
                  .setAction(AdminAccountRequest.ActionValue.ACTION_BLOCK)
                  .build(),
              MutationOptions.newBuilder()
                  .setExpectedVersion("1")
                  .setIdempotencyKey(UUID.randomUUID().toString())
                  .build()));
    }
    assertEquals(target.toString(), store.read(full, target).block(WAIT).getUserId());
    sql("UPDATE taska.integration_grants SET revoked_at=now() WHERE id='" + grant + "'");
    denied("SCOPE_DENIED", store.read(full, target));
    assertEquals(0, count("SELECT count(*) FROM taska.global_account_audit"));
  }

  private AdminDeleteAccountRpcRequest deletion(UUID user, long v, UUID key) {
    String version = Long.toString(v);
    return AdminDeleteAccountRpcRequest.newBuilder()
        .setUserId(user.toString())
        .setPayload(
            AdminDeleteAccountRequest.newBuilder()
                .setConfirmed(true)
                .setExpectedAccountVersion(version)
                .setReason("owned evidence"))
        .setMutation(
            MutationOptions.newBuilder()
                .setIdempotencyKey(key.toString())
                .setExpectedVersion(version))
        .build();
  }

  @Test
  void operatorCanDeleteWithoutVictimOtpAndReplayAfterCredentialClosure() {
    var remote = org.mockito.Mockito.mock(AccountDeletionDependencies.class);
    var service = new AdministrativeDeletion(db, tx, store, remote);
    var request = deletion(target, 1, UUID.randomUUID());
    var claims = web(admin, "adminDeleteAccount");
    org.mockito.Mockito.when(
            remote.close(
                org.mockito.ArgumentMatchers.eq(target), org.mockito.ArgumentMatchers.any()))
        .thenReturn(Mono.just(AccountDeletionStoreIntegrationTest.CLOSED));
    var op = service.delete(claims, request).block(WAIT);
    assertEquals(Operation.StateValue.STATE_RUNNING, op.getState());
    assertEquals(op, service.delete(claims, request).block(WAIT));
    denied(
        "IDEMPOTENCY_CONFLICT",
        service.delete(
            claims,
            request.toBuilder()
                .setPayload(request.getPayload().toBuilder().setReason("different"))
                .build()));
    assertEquals(
        1,
        count(
            "SELECT count(*) FROM taska.administrative_deletions WHERE state='APPLIED' AND"
                + " actor_id='"
                + admin
                + "' AND target_id='"
                + target
                + "'"));
    assertEquals(
        1,
        count(
            "SELECT count(*) FROM taska.account_deletion_operations WHERE"
                + " state='REMOVING_MEMBERSHIPS' AND administrative_id=id AND challenge_id IS"
                + " NULL"));
    assertEquals(
        1,
        count(
            "SELECT count(*) FROM taska.users WHERE id='"
                + target
                + "' AND account_version=2 AND status='BLOCKED' AND account_deleted_at IS NOT"
                + " NULL"));
    assertEquals(
        0,
        count(
            "SELECT count(*) FROM taska.web_sessions WHERE user_id='"
                + target
                + "' AND state='ACTIVE'"));
    sql("UPDATE taska.users SET global_role='USER' WHERE id='" + admin + "'");
    denied("SCOPE_DENIED", service.delete(claims, request));
  }

  @Test
  void noIntentOnStaleVersionWeakRightsOrLastAdministrator() {
    var remote = org.mockito.Mockito.mock(AccountDeletionDependencies.class);
    var service = new AdministrativeDeletion(db, tx, store, remote);
    var request = deletion(target, 1, UUID.randomUUID());
    var claims = web(admin, "adminDeleteAccount");
    denied("SCOPE_DENIED", service.delete(web(target, "adminDeleteAccount"), request));
    denied("VERSION_CONFLICT", service.delete(claims, deletion(target, 2, UUID.randomUUID())));
    denied(
        "VALIDATION_FAILED",
        service.delete(
            claims,
            request.toBuilder()
                .setPayload(request.getPayload().toBuilder().setExpectedAccountVersion("4"))
                .build()));
    sql("UPDATE taska.users SET global_role='USER' WHERE id='" + other + "'");
    denied("LAST_ADMIN", service.delete(claims, deletion(admin, 1, UUID.randomUUID())));
    assertEquals(0, count("SELECT count(*) FROM taska.administrative_deletions"));
    org.mockito.Mockito.verifyNoInteractions(remote);
  }

  @Test
  void ownershipConflictAndDemotionDuringFencePreserveTheTarget() {
    var remote = org.mockito.Mockito.mock(AccountDeletionDependencies.class);
    var service = new AdministrativeDeletion(db, tx, store, remote);
    var claims = web(admin, "adminDeleteAccount");
    org.mockito.Mockito.when(
            remote.release(org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any()))
        .thenReturn(Mono.empty());
    org.mockito.Mockito.when(
            remote.close(
                org.mockito.ArgumentMatchers.eq(target), org.mockito.ArgumentMatchers.any()))
        .thenReturn(
            Mono.just("{\"allowed\":false,\"reason\":\"OWNER_MEMBERSHIP_PROTECTED\"}"),
            db.sql("UPDATE taska.users SET global_role='USER' WHERE id=:a")
                .bind("a", admin)
                .then()
                .thenReturn(AccountDeletionStoreIntegrationTest.CLOSED));
    denied(
        "OWNER_MEMBERSHIP_PROTECTED",
        service.delete(claims, deletion(target, 1, UUID.randomUUID())));
    denied("SCOPE_DENIED", service.delete(claims, deletion(target, 1, UUID.randomUUID())));
    assertEquals(
        1,
        count(
            "SELECT count(*) FROM taska.users WHERE id='"
                + target
                + "' AND account_version=1 AND status='ACTIVE'"));
    assertEquals(0, count("SELECT count(*) FROM taska.account_deletion_operations"));
    assertEquals(
        2, count("SELECT count(*) FROM taska.administrative_deletions WHERE state='CANCELLED'"));
  }

  @Test
  void staleVersionAfterTenantFenceAndAmbiguousTimeoutNeverApplyWithoutFreshAuthority() {
    var remote = org.mockito.Mockito.mock(AccountDeletionDependencies.class);
    var service = new AdministrativeDeletion(db, tx, store, remote);
    var claims = web(admin, "adminDeleteAccount");
    org.mockito.Mockito.when(
            remote.release(org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any()))
        .thenReturn(Mono.empty());
    org.mockito.Mockito.when(
            remote.close(
                org.mockito.ArgumentMatchers.eq(target), org.mockito.ArgumentMatchers.any()))
        .thenReturn(
            db.sql("UPDATE taska.users SET status='LOCKED' WHERE id=:t")
                .bind("t", target)
                .then()
                .thenReturn(AccountDeletionStoreIntegrationTest.CLOSED),
            Mono.error(new IllegalStateException("dependency timeout")));
    denied("VERSION_CONFLICT", service.delete(claims, deletion(target, 1, UUID.randomUUID())));
    assertThrows(
        IllegalStateException.class,
        () -> service.delete(claims, deletion(target, 2, UUID.randomUUID())).block(WAIT));
    sql("UPDATE taska.administrative_deletions SET updated_at=now()-interval '3 minutes'");
    service.recover().block(WAIT);
    service.recover().block(WAIT);
    assertEquals(
        2, count("SELECT count(*) FROM taska.administrative_deletions WHERE state='CANCELLED'"));
    assertEquals(0, count("SELECT count(*) FROM taska.account_deletion_operations"));
    assertEquals(
        1,
        count(
            "SELECT count(*) FROM taska.users WHERE id='"
                + target
                + "' AND status='LOCKED' AND account_deleted_at IS NULL"));
  }
}
