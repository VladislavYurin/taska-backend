package ru.taska.security.account;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import io.r2dbc.spi.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.atomic.*;
import org.junit.jupiter.api.*;
import org.springframework.r2dbc.connection.R2dbcTransactionManager;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.transaction.reactive.TransactionalOperator;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.*;
import reactor.core.publisher.*;
import ru.taska.api.b2b.v1.*;
import ru.taska.exception.DomainException;
import ru.taska.security.gateway.GatewayCredentialResolver;

@Testcontainers
@Timeout(90)
class AccountDeletionStoreIntegrationTest {
  @Container static final PostgreSQLContainer<?> PG = new PostgreSQLContainer<>("postgres:16");
  static DatabaseClient db;
  static TransactionalOperator tx;
  static final Duration WAIT = Duration.ofSeconds(20);
  final UUID user = UUID.randomUUID(),
      session = UUID.randomUUID(),
      other = UUID.randomUUID(),
      otherSession = UUID.randomUUID();
  final String bearer = "owned-web-" + UUID.randomUUID();
  final AtomicReference<Instant> time =
      new AtomicReference<>(Instant.parse("2026-12-08T10:00:00Z"));
  final Clock clock =
      new Clock() {
        public ZoneId getZone() {
          return ZoneOffset.UTC;
        }

        public Clock withZone(ZoneId z) {
          return this;
        }

        public Instant instant() {
          return time.get();
        }
      };
  GatewayCredentialResolver credentials;
  AccountDeletionDependencies remote;
  AccountDeletionStore store;
  static final String ALLOWED =
      "{\"allowed\":true,\"policyReady\":true,\"ownedTenantCount\":\"0\",\"lastAdminTenantCount\":\"0\",\"ownedTenantIds\":[],\"lastAdminTenantIds\":[],\"ownedTenants\":[],\"lastAdminTenants\":[],\"hasMore\":false,\"reason\":\"\"}";

  static final String CLOSED =
      ALLOWED.substring(0, ALLOWED.length() - 1)
          + ",\"offboardingFence\":\"7\",\"offboardingVersion\":\"9\"}";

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
        "TRUNCATE"
            + " taska.users,taska.signup_rate_limits,taska.email_change_receipts,taska.account_deletion_rates,taska.outbox_events"
            + " CASCADE");
    for (UUID u : List.of(user, other)) {
      db.sql("INSERT INTO taska.users(id,email,display_name,status) VALUES(:u,:e,'owned','ACTIVE')")
          .bind("u", u)
          .bind("e", u + "@example.invalid")
          .fetch()
          .rowsUpdated()
          .block(WAIT);
      db.sql(
              "INSERT INTO"
                  + " taska.web_sessions(id,user_id,state,assurance,auth_version,created_at,expires_at)"
                  + " VALUES(:s,:u,'ACTIVE','SOCIAL',1,:now,:expires)")
          .bind("u", u)
          .bind("s", u.equals(user) ? session : otherSession)
          .bind("now", time.get().minusSeconds(1).atOffset(ZoneOffset.UTC))
          .bind("expires", time.get().plusSeconds(7200).atOffset(ZoneOffset.UTC))
          .fetch()
          .rowsUpdated()
          .block(WAIT);
    }
    credentials = mock(GatewayCredentialResolver.class);
    remote = mock(AccountDeletionDependencies.class);
    when(credentials.resolve(bearer)).thenReturn(Mono.just(credential(user, session)));
    when(remote.prerequisites(any())).thenReturn(Mono.just(ALLOWED));
    when(remote.close(any(), any())).thenReturn(Mono.just(CLOSED));
    when(remote.release(any(), any())).thenReturn(Mono.empty());
    when(remote.channels(any()))
        .thenReturn(
            Mono.just(
                AccountDeletionChannels.newBuilder()
                    .setEmailDeliveryReady(true)
                    .setTelegramDeliveryReady(true)
                    .build()));
    store =
        new AccountDeletionStore(
            db,
            tx,
            new AccountSecurityKeys("k1:" + Base64.getEncoder().encodeToString(new byte[32]), "k1"),
            credentials,
            remote,
            clock,
            true);
  }

  static GatewayCredential credential(UUID u, UUID s) {
    return GatewayCredential.newBuilder()
        .setBinding(
            TrustedTenantContext.newBuilder()
                .setActorUserId(u.toString())
                .setSessionId(s.toString())
                .setCredentialKind(CredentialKind.CREDENTIAL_KIND_WEB_GLOBAL)
                .addAllScopes(List.of("account:read", "account:write")))
        .build();
  }

  AccountDeletionChallenge start() {
    return store.start(bearer, "EMAIL", "owned-ip", UUID.randomUUID()).block(WAIT);
  }

  String code(AccountDeletionChallenge c) {
    UUID event =
        db.sql("SELECT id FROM taska.account_deletion_outbox WHERE secret_ref=:c")
            .bind("c", UUID.fromString(c.getChallengeId()))
            .map((r, m) -> r.get("id", UUID.class))
            .one()
            .block(WAIT);
    return store
        .prepare(
            PreparePrivateDeliveryRequest.newBuilder()
                .setDeliveryId(UUID.randomUUID().toString())
                .setEventId(event.toString())
                .setIdentityId(c.getChallengeId())
                .setSecretRef(c.getChallengeId())
                .setPurpose(PrivateDeliveryPurpose.DELETE_ACCOUNT)
                .build())
        .block(WAIT)
        .getSecret();
  }

  Operation confirm(AccountDeletionChallenge c, String code, UUID key) {
    return store.confirm(bearer, UUID.fromString(c.getChallengeId()), code, true, key).block(WAIT);
  }

  static void fails(String code, Executable action) {
    var e = assertThrows(DomainException.class, action::run);
    assertEquals(code, e.getMessage());
  }

  interface Executable {
    void run() throws Throwable;
  }

  @Test
  void accessClosesAtomicallyAndFrozenRetryWithNewKeyReturnsSameOperation() {
    var c = start();
    String proof = code(c);
    UUID key = UUID.randomUUID();
    var first = confirm(c, proof, key);
    assertEquals(Operation.StateValue.STATE_RUNNING, first.getState());
    assertEquals(
        1,
        count(
            "SELECT count(*) FROM taska.users WHERE id='"
                + user
                + "' AND status='BLOCKED' AND account_deleted_at IS NOT NULL AND auth_version=2"));
    assertEquals(
        0,
        count(
            "SELECT count(*) FROM taska.web_sessions WHERE user_id='"
                + user
                + "' AND revoked_at IS NULL"));
    assertEquals(first, confirm(c, proof, key));
    assertEquals(first, confirm(c, proof, UUID.randomUUID()));
    assertEquals(1, count("SELECT count(*) FROM taska.account_deletion_operations"));
    assertEquals(
        1,
        count(
            "SELECT count(*) FROM taska.account_deletion_operations WHERE"
                + " membership_snapshot_version=9 AND steps->>'offboardingFence'='7' AND"
                + " steps->>'access'='CLOSED'"));
    assertEquals(
        1,
        count(
            "SELECT count(*) FROM taska.web_sessions WHERE user_id='"
                + other
                + "' AND state='ACTIVE'"));
    fails(
        "ACCOUNT_DELETING",
        () -> confirm(c, proof.equals("00000000") ? "11111111" : "00000000", key));
    assertThrows(
        Exception.class,
        () -> sql("UPDATE taska.users SET status='ACTIVE' WHERE id='" + user + "'"));
    assertThrows(
        Exception.class,
        () -> sql("UPDATE taska.users SET account_deleted_at=NULL WHERE id='" + user + "'"));
  }

  @Test
  void policyReadinessRejectsMissingConfigurationBeforeAnyEffects() {
    var keys =
        new AccountSecurityKeys("k1:" + Base64.getEncoder().encodeToString(new byte[32]), "k1");
    for (var candidate :
        List.of(
            new AccountDeletionStore(
                db, tx, new AccountSecurityKeys("", ""), credentials, remote, clock, true),
            new AccountDeletionStore(db, tx, keys, credentials, remote, clock, false))) {
      var p =
          tools.jackson.databind.json.JsonMapper.builder()
              .build()
              .readTree(candidate.prerequisites(bearer).block(WAIT).getJson());
      assertFalse(p.path("policyReady").asBoolean());
      assertFalse(p.path("allowed").asBoolean());
      assertTrue(p.path("channels").isEmpty());
      var start =
          assertThrows(
              DomainException.class,
              () -> candidate.start(bearer, "EMAIL", "owned", UUID.randomUUID()).block(WAIT));
      assertEquals("POLICY_NOT_CONFIGURED", start.getDetails().get("code"));
      assertEquals("NOT_APPLIED", start.getDetails().get("outcome"));
      var confirm =
          assertThrows(
              DomainException.class,
              () ->
                  candidate
                      .confirm(bearer, UUID.randomUUID(), "12345678", true, UUID.randomUUID())
                      .block(WAIT));
      assertEquals("NOT_APPLIED", confirm.getDetails().get("outcome"));
    }
    when(remote.channels(user)).thenReturn(Mono.just(AccountDeletionChannels.getDefaultInstance()));
    var p =
        tools.jackson.databind.json.JsonMapper.builder()
            .build()
            .readTree(store.prerequisites(bearer).block(WAIT).getJson());
    assertFalse(p.path("policyReady").asBoolean());
    assertTrue(p.path("channels").isEmpty());
    fails("POLICY_NOT_CONFIGURED", () -> start());
    assertEquals(0, count("SELECT count(*) FROM taska.account_deletion_challenges"));
    assertEquals(0, count("SELECT count(*) FROM taska.account_deletion_operations"));
    assertEquals(0, count("SELECT count(*) FROM taska.account_deletion_outbox"));
  }

  @Test
  void prerequisitesReturnOnlyBoundChannelsReadyForDelivery() {
    var telegram =
        AccountDeletionChannel.newBuilder().setChannel("TELEGRAM").setBindingVersion("1").build();
    var mapper = tools.jackson.databind.json.JsonMapper.builder().build();
    for (boolean emailReady : List.of(true, false)) {
      var available =
          AccountDeletionChannels.newBuilder()
              .addChannels(telegram)
              .setEmailDeliveryReady(emailReady)
              .setTelegramDeliveryReady(!emailReady)
              .build();
      when(remote.channels(user)).thenReturn(Mono.just(available));
      var result = mapper.readTree(store.prerequisites(bearer).block(WAIT).getJson());
      assertTrue(result.path("allowed").asBoolean());
      assertTrue(result.path("policyReady").asBoolean());
      assertEquals(1, result.path("channels").size());
      assertEquals(
          emailReady ? "EMAIL" : "TELEGRAM",
          result.path("channels").get(0).path("channel").asText());
    }
    assertEquals(0, count("SELECT count(*) FROM taska.account_deletion_challenges"));
  }

  @Test
  void acceptedIntentNeverReportsNotAppliedWhenKeysAreUnavailable() {
    var c = start();
    String proof = code(c);
    when(remote.close(any(), any()))
        .thenReturn(Mono.error(AccountDeletionStore.error("DEPENDENCY_UNAVAILABLE")));
    fails("DEPENDENCY_UNAVAILABLE", () -> confirm(c, proof, UUID.randomUUID()));
    var unavailable =
        new AccountDeletionStore(
            db, tx, new AccountSecurityKeys("", ""), credentials, remote, clock, true);
    var failure =
        assertThrows(
            DomainException.class,
            () ->
                unavailable
                    .confirm(
                        bearer, UUID.fromString(c.getChallengeId()), proof, true, UUID.randomUUID())
                    .block(WAIT));
    assertEquals("UNKNOWN", failure.getDetails().get("outcome"));
    assertEquals(1, count("SELECT count(*) FROM taska.account_deletion_operations"));
    verify(remote, never()).release(any(), any());
  }

  @Test
  void alteredAcceptedProofIsConflictOnlyForVerifiedOwner() {
    var c = start();
    String proof = code(c);
    String wrong = proof.equals("00000000") ? "11111111" : "00000000";
    UUID badKey = UUID.randomUUID();
    fails("VALIDATION_FAILED", () -> confirm(c, wrong, badKey));
    var operation = confirm(c, proof, UUID.randomUUID());
    fails("ACCOUNT_DELETING", () -> confirm(c, wrong, badKey));
    when(credentials.resolve("foreign"))
        .thenReturn(Mono.just(credential(other, UUID.randomUUID())));
    when(credentials.resolve("own-current")).thenReturn(Mono.just(credential(user, session)));
    fails(
        "RESOURCE_NOT_FOUND",
        () ->
            store
                .confirm(
                    "foreign", UUID.fromString(c.getChallengeId()), proof, true, UUID.randomUUID())
                .block(WAIT));
    fails(
        "ACCOUNT_DELETING",
        () ->
            store
                .confirm(
                    "own-current",
                    UUID.fromString(c.getChallengeId()),
                    proof,
                    true,
                    UUID.randomUUID())
                .block(WAIT));
    fails(
        "ACCOUNT_DELETING",
        () -> confirm(c, proof.equals("00000000") ? "11111111" : "00000000", UUID.randomUUID()));
    when(credentials.resolve("stale-session"))
        .thenReturn(Mono.error(AccountDeletionStore.error("SESSION_REQUIRED")));
    for (String denied : List.of("stale-session", "tsk_foreign"))
      fails(
          "RESOURCE_NOT_FOUND",
          () ->
              store
                  .confirm(
                      denied, UUID.fromString(c.getChallengeId()), proof, true, UUID.randomUUID())
                  .block(WAIT));
    assertEquals(operation, confirm(c, proof, UUID.randomUUID()));
    assertEquals(1, count("SELECT count(*) FROM taska.account_deletion_operations"));
    assertEquals(1, count("SELECT attempts FROM taska.account_deletion_challenges"));
  }

  @Test
  void wrongCodeBudgetCommitsAndUnknownOtherPurposeIsNotFound() {
    var c = start();
    String real = code(c), wrong = real.equals("00000000") ? "11111111" : "00000000";
    for (int i = 0; i < 4; i++)
      fails("VALIDATION_FAILED", () -> confirm(c, wrong, UUID.randomUUID()));
    fails("CONFIRMATION_EXPIRED", () -> confirm(c, wrong, UUID.randomUUID()));
    fails("CONFIRMATION_EXPIRED", () -> confirm(c, real, UUID.randomUUID()));
    fails(
        "RESOURCE_NOT_FOUND",
        () ->
            store
                .confirm(bearer, UUID.randomUUID(), "12345678", true, UUID.randomUUID())
                .block(WAIT));
    assertEquals(0, count("SELECT count(*) FROM taska.account_deletion_operations"));
    assertEquals(
        1,
        count(
            "SELECT count(*) FROM taska.users WHERE id='"
                + user
                + "' AND status='ACTIVE' AND auth_version=1"));
  }

  @Test
  void sameKeyWrongCodeRetryDoesNotConsumeAnotherAttempt() {
    var c = start();
    String real = code(c), wrong = real.equals("00000000") ? "11111111" : "00000000";
    UUID key = UUID.randomUUID();
    for (int i = 0; i < 3; i++) fails("VALIDATION_FAILED", () -> confirm(c, wrong, key));
    assertEquals(
        1,
        count(
            "SELECT attempts FROM taska.account_deletion_challenges WHERE id='"
                + c.getChallengeId()
                + "'"));
    fails("IDEMPOTENCY_CONFLICT", () -> confirm(c, real, key));
    assertNotNull(confirm(c, real, UUID.randomUUID()));
  }

  @Test
  void expiryContactVersionAndSupersessionDoNotConsumeAnotherProof() {
    var c = start();
    String proof = code(c);
    sql("UPDATE taska.users SET email='changed@example.invalid' WHERE id='" + user + "'");
    fails("CONFIRMATION_EXPIRED", () -> confirm(c, proof, UUID.randomUUID()));
    time.set(time.get().plusSeconds(61));
    var next = start();
    String nextProof = code(next);
    fails("RESOURCE_NOT_FOUND", () -> confirm(c, proof, UUID.randomUUID()));
    time.set(time.get().plusSeconds(601));
    fails("CONFIRMATION_EXPIRED", () -> confirm(next, nextProof, UUID.randomUUID()));
    assertEquals(0, count("SELECT count(*) FROM taska.account_deletion_operations"));
  }

  @Test
  void prerequisitesAndConfirmRecheckOwnershipBeforeAnyTombstone() {
    var c = start();
    String proof = code(c);
    when(remote.close(any(), any()))
        .thenReturn(Mono.just("{\"allowed\":false,\"reason\":\"OWNER_MEMBERSHIP_PROTECTED\"}"));
    fails("OWNER_MEMBERSHIP_PROTECTED", () -> confirm(c, proof, UUID.randomUUID()));
    assertEquals(
        1,
        count(
            "SELECT count(*) FROM taska.account_deletion_operations WHERE state='FAILED' AND"
                + " failure_code='OWNER_MEMBERSHIP_PROTECTED' AND fence_released_at IS NOT NULL"));
    assertEquals(
        1, count("SELECT count(*) FROM taska.users WHERE id='" + user + "' AND status='ACTIVE'"));
    verify(remote).release(eq(user), any());
  }

  @Test
  void ambiguousFenceResponseResumesOneIntentWithoutOpeningAdmission() {
    var c = start();
    String proof = code(c);
    UUID key = UUID.randomUUID();
    when(remote.close(any(), any()))
        .thenReturn(
            Mono.error(io.grpc.Status.DEADLINE_EXCEEDED.asRuntimeException()), Mono.just(CLOSED));
    assertThrows(io.grpc.StatusRuntimeException.class, () -> confirm(c, proof, key));
    assertEquals(
        1, count("SELECT count(*) FROM taska.account_deletion_operations WHERE state='ACCEPTED'"));
    verify(remote, never()).release(any(), any());
    var result = confirm(c, proof, UUID.randomUUID());
    assertEquals(Operation.StateValue.STATE_RUNNING, result.getState());
    assertEquals(1, count("SELECT count(*) FROM taska.account_deletion_operations"));
  }

  @Test
  void recoveryWorkerFinishesPersistedIntentWithoutClientRetry() {
    var c = start();
    String proof = code(c);
    when(remote.close(any(), any()))
        .thenReturn(Mono.error(io.grpc.Status.UNAVAILABLE.asRuntimeException()), Mono.just(CLOSED));
    assertThrows(Exception.class, () -> confirm(c, proof, UUID.randomUUID()));
    assertEquals(1, store.recoverPending().block(WAIT));
    assertEquals(
        1,
        count(
            "SELECT count(*) FROM taska.account_deletion_operations WHERE"
                + " state='REMOVING_MEMBERSHIPS' AND access_closed_at IS NOT NULL"));
  }

  @Test
  void changedVersionDuringFenceReleasesOnlyFailedIntentAndPreservesAccount() {
    var c = start();
    String proof = code(c);
    when(remote.close(any(), any()))
        .thenAnswer(
            q ->
                db.sql(
                        "UPDATE taska.users SET email='rotated@example.invalid' WHERE id='"
                            + user
                            + "'")
                    .fetch()
                    .rowsUpdated()
                    .thenReturn(CLOSED));
    fails("CONFIRMATION_EXPIRED", () -> confirm(c, proof, UUID.randomUUID()));
    verify(remote).release(eq(user), any());
    assertEquals(
        1,
        count(
            "SELECT count(*) FROM taska.users WHERE id='"
                + user
                + "' AND status='ACTIVE' AND auth_version=1"));
  }

  @Test
  void unavailableTelegramHasNoFallbackAndBindingChangeInvalidatesIntent() {
    fails(
        "INVALID_STATE",
        () -> store.start(bearer, "TELEGRAM", "owned", UUID.randomUUID()).block(WAIT));
    var bound =
        AccountDeletionChannels.newBuilder()
            .setEmailDeliveryReady(true)
            .setTelegramDeliveryReady(true)
            .addChannels(
                AccountDeletionChannel.newBuilder()
                    .setChannel("TELEGRAM")
                    .setMaskedDestination("bound")
                    .setBindingVersion("3"))
            .build();
    when(remote.channels(user)).thenReturn(Mono.just(bound));
    var c = store.start(bearer, "TELEGRAM", "owned", UUID.randomUUID()).block(WAIT);
    String proof = code(c);
    when(remote.channels(user))
        .thenReturn(
            Mono.just(
                AccountDeletionChannels.newBuilder()
                    .setEmailDeliveryReady(true)
                    .setTelegramDeliveryReady(true)
                    .build()));
    fails("CONFIRMATION_EXPIRED", () -> confirm(c, proof, UUID.randomUUID()));
    verify(remote).release(eq(user), any());
    assertEquals(
        0, count("SELECT count(*) FROM taska.account_deletion_outbox WHERE channel='EMAIL'"));
  }

  @Test
  void pinnedTelegramProofCanCloseAccountWithFreshPrimaryLease() {
    var bound =
        AccountDeletionChannels.newBuilder()
            .setEmailDeliveryReady(true)
            .setTelegramDeliveryReady(true)
            .setValidUntil(time.get().plusSeconds(5).toString())
            .addChannels(
                AccountDeletionChannel.newBuilder()
                    .setChannel("TELEGRAM")
                    .setMaskedDestination("bound")
                    .setBindingVersion("3"))
            .build();
    when(remote.channels(user)).thenReturn(Mono.just(bound));
    var c = store.start(bearer, "TELEGRAM", "owned", UUID.randomUUID()).block(WAIT);
    assertEquals(
        Operation.StateValue.STATE_RUNNING, confirm(c, code(c), UUID.randomUUID()).getState());
  }

  @Test
  void tenantWebProofClosesAllAccountSessionsWithoutTouchingOtherUser() {
    UUID tenantSession = UUID.randomUUID(), tenant = UUID.randomUUID();
    db.sql(
            "INSERT INTO"
                + " taska.tenant_sessions(id,web_session_id,user_id,tenant_id,membership_version,created_at,expires_at)"
                + " VALUES(:s,:w,:u,:t,1,:now,:expires)")
        .bind("s", tenantSession)
        .bind("w", session)
        .bind("u", user)
        .bind("t", tenant)
        .bind("now", time.get().atOffset(ZoneOffset.UTC))
        .bind("expires", time.get().plusSeconds(3600).atOffset(ZoneOffset.UTC))
        .fetch()
        .rowsUpdated()
        .block(WAIT);
    when(credentials.resolve(bearer))
        .thenReturn(
            Mono.just(
                GatewayCredential.newBuilder()
                    .setBinding(
                        TrustedTenantContext.newBuilder()
                            .setActorUserId(user.toString())
                            .setSessionId(tenantSession.toString())
                            .setTenantId(tenant.toString())
                            .setCredentialKind(CredentialKind.CREDENTIAL_KIND_WEB_TENANT)
                            .addAllScopes(List.of("read", "write")))
                    .build()));
    var c = start();
    assertNotNull(confirm(c, code(c), UUID.randomUUID()));
    assertEquals(
        1,
        count(
            "SELECT count(*) FROM taska.tenant_sessions WHERE id='"
                + tenantSession
                + "' AND revoked_at IS NOT NULL AND version=2"));
    assertEquals(
        1,
        count(
            "SELECT count(*) FROM taska.web_sessions WHERE user_id='"
                + other
                + "' AND state='ACTIVE'"));
  }

  @Test
  void accountStartRateLimitCannotBeBypassedByNewKeysOrFreshIp() {
    for (int i = 0; i < 10; i++) {
      assertNotNull(store.start(bearer, "EMAIL", "owned-" + i, UUID.randomUUID()).block(WAIT));
      time.set(time.get().plusSeconds(61));
    }
    fails(
        "RATE_LIMITED",
        () -> store.start(bearer, "EMAIL", "new-owned-ip", UUID.randomUUID()).block(WAIT));
    assertEquals(10, count("SELECT count(*) FROM taska.account_deletion_challenges"));
    assertEquals(
        1,
        count("SELECT count(*) FROM taska.account_deletion_challenges WHERE revoked_at IS NULL"));
  }

  @Test
  void expiredStartKeyCanBeReusedWithoutConstraintFailure() {
    UUID key = UUID.randomUUID();
    var first = store.start(bearer, "EMAIL", "owned", key).block(WAIT);
    sql("UPDATE taska.web_sessions SET expires_at=expires_at+interval '2 days'");
    time.set(time.get().plusSeconds(86401));
    var next = store.start(bearer, "EMAIL", "owned", key).block(WAIT);
    assertNotEquals(first.getChallengeId(), next.getChallengeId());
    assertEquals(2, count("SELECT count(*) FROM taska.account_deletion_challenges"));
  }

  @Test
  void startRechecksSessionAfterWaitingForUserLock() throws Exception {
    var reached = new java.util.concurrent.CountDownLatch(1);
    when(remote.channels(any()))
        .thenReturn(
            Mono.just(
                    AccountDeletionChannels.newBuilder()
                        .setEmailDeliveryReady(true)
                        .setTelegramDeliveryReady(true)
                        .build())
                .doOnNext(x -> reached.countDown()));
    try (var holder =
        java.sql.DriverManager.getConnection(PG.getJdbcUrl(), PG.getUsername(), PG.getPassword())) {
      holder.setAutoCommit(false);
      try (var s = holder.createStatement()) {
        s.execute("SELECT id FROM taska.users WHERE id='" + user + "' FOR UPDATE");
      }
      try (var s =
          holder.prepareStatement("UPDATE taska.web_sessions SET expires_at=? WHERE id=?")) {
        s.setObject(1, time.get().plusSeconds(1).atOffset(ZoneOffset.UTC));
        s.setObject(2, session);
        s.executeUpdate();
      }
      var pending = java.util.concurrent.CompletableFuture.supplyAsync(this::start);
      assertTrue(reached.await(5, java.util.concurrent.TimeUnit.SECONDS));
      time.set(time.get().plusSeconds(2));
      holder.commit();
      var failure =
          assertThrows(
              java.util.concurrent.ExecutionException.class,
              () -> pending.get(15, java.util.concurrent.TimeUnit.SECONDS));
      assertInstanceOf(DomainException.class, failure.getCause());
      assertEquals("SESSION_REQUIRED", failure.getCause().getMessage());
    }
    assertEquals(0, count("SELECT count(*) FROM taska.account_deletion_challenges"));
  }

  @Test
  void startReceiptsRateLimitsAndForbiddenCredentialsPreserveState() {
    UUID key = UUID.randomUUID();
    var c = store.start(bearer, "EMAIL", "owned", key).block(WAIT);
    assertEquals(c, store.start(bearer, "EMAIL", "owned", key).block(WAIT));
    fails("RATE_LIMITED", () -> start());
    fails("SESSION_REQUIRED", () -> store.prerequisites("tsk_pat_owned").block(WAIT));
    when(credentials.resolve("scoped"))
        .thenReturn(
            Mono.just(
                GatewayCredential.newBuilder()
                    .setBinding(
                        TrustedTenantContext.newBuilder()
                            .setCredentialKind(CredentialKind.CREDENTIAL_KIND_USER_OAUTH))
                    .build()));
    fails("SESSION_REQUIRED", () -> store.prerequisites("scoped").block(WAIT));
    assertEquals(1, count("SELECT count(*) FROM taska.account_deletion_challenges"));
  }

  @Test
  void proofRetentionExpiresAndCleanupDoesNotRemovePendingSource() {
    var c = start();
    String proof = code(c);
    when(remote.close(any(), any()))
        .thenReturn(Mono.error(io.grpc.Status.UNAVAILABLE.asRuntimeException()));
    assertThrows(Exception.class, () -> confirm(c, proof, UUID.randomUUID()));
    time.set(time.get().plusSeconds(90000));
    store.cleanup().block(WAIT);
    assertEquals(1, count("SELECT count(*) FROM taska.account_deletion_challenges"));
    assertEquals(
        0,
        count(
            "SELECT count(*) FROM taska.account_deletion_operations WHERE credential_hash IS NOT"
                + " NULL"));
    fails("RESOURCE_NOT_FOUND", () -> confirm(c, proof, UUID.randomUUID()));
  }

  @Test
  void receiptInsertFailureRollsBackIntentAndCodeConsumption() {
    var challenge = start();
    String proof = code(challenge);
    UUID key = UUID.randomUUID();
    sql(
        "CREATE FUNCTION taska.owned_receipt_failure() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN"
            + " RAISE EXCEPTION 'owned_receipt_failure'; END; $$;");
    sql(
        "CREATE TRIGGER owned_receipt_failure BEFORE INSERT ON"
            + " taska.account_deletion_confirm_receipts FOR EACH ROW EXECUTE FUNCTION"
            + " taska.owned_receipt_failure()");
    try {
      assertThrows(Exception.class, () -> confirm(challenge, proof, key));
      assertEquals(0, count("SELECT count(*) FROM taska.account_deletion_operations"));
      assertEquals(
          0,
          count(
              "SELECT count(*) FROM taska.account_deletion_challenges WHERE used_at IS NOT NULL"));
      verify(remote, never()).close(any(), any());
    } finally {
      sql("DROP TRIGGER owned_receipt_failure ON taska.account_deletion_confirm_receipts");
      sql("DROP FUNCTION taska.owned_receipt_failure()");
    }
    assertNotNull(confirm(challenge, proof, key));
    assertEquals(1, count("SELECT count(*) FROM taska.account_deletion_operations"));
  }

  @Test
  void incompleteOrContradictoryCleanupReceiptsCannotAdvanceToAnonymization() {
    var challenge = start();
    var id = UUID.fromString(confirm(challenge, code(challenge), UUID.randomUUID()).getId());
    when(remote.advance(user, id, null)).thenReturn(
        Mono.just(AccountCleanupResult.getDefaultInstance()),
        Mono.just(AccountCleanupResult.newBuilder().setCompleted(true)
            .setPendingTenantId(UUID.randomUUID().toString()).build()),
        Mono.just(AccountCleanupResult.newBuilder().setCompleted(true).build()));
    for (int attempt = 0; attempt < 2; attempt++) {
      assertEquals(0, store.cleanupAccounts().block(WAIT));
      assertEquals(1, count("SELECT count(*) FROM taska.account_deletion_operations"
          + " WHERE state='REMOVING_MEMBERSHIPS' AND steps->>'retryAfter' IS NOT NULL"));
      sql("UPDATE taska.account_deletion_operations SET steps=steps-'retryAfter'");
    }
    verify(remote, never()).clearAssignments(any(), any(), any());
    assertEquals(1, store.cleanupAccounts().block(WAIT));
    assertEquals(1, count("SELECT count(*) FROM taska.account_deletion_operations"
        + " WHERE state='ANONYMIZING' AND steps->>'retryAfter' IS NULL"));
  }

  @Test
  void assignmentTimeoutLeavesFenceAndManifestPendingUntilDurableRetry() {
    UUID grant = UUID.randomUUID();
    sql(
        "INSERT INTO"
            + " taska.integration_grants(id,user_id,kind,scope_type,access_level,permissions,version,created_at)"
            + " VALUES('"
            + grant
            + "','"
            + user
            + "','ADMIN','PLATFORM','MODIFY',ARRAY['ACCOUNT_ADMIN'],1,now())");
    var c = start();
    var result = confirm(c, code(c), UUID.randomUUID());
    UUID id = UUID.fromString(result.getId()), tenant = UUID.randomUUID();
    assertEquals(
        1,
        count(
            "SELECT count(*) FROM taska.integration_grants WHERE id='"
                + grant
                + "' AND revoked_at IS NOT NULL AND version=2"));
    when(remote.advance(user, id, null))
        .thenReturn(
            Mono.just(
                AccountCleanupResult.newBuilder().setPendingTenantId(tenant.toString()).build()));
    when(remote.clearAssignments(user, id, tenant))
        .thenReturn(Mono.error(new IllegalStateException()), Mono.empty());
    when(remote.advance(user, id, tenant))
        .thenReturn(Mono.just(AccountCleanupResult.newBuilder().setCompleted(true).build()));
    assertEquals(0, store.cleanupAccounts().block(WAIT));
    verify(remote, never()).advance(user, id, tenant);
    assertEquals(
        1,
        count(
            "SELECT count(*) FROM taska.account_deletion_operations WHERE"
                + " state='REMOVING_MEMBERSHIPS'"));
    sql("UPDATE taska.account_deletion_operations SET steps=steps-'retryAfter'");
    assertEquals(1, store.cleanupAccounts().block(WAIT));
    assertEquals(0, store.cleanupAccounts().block(WAIT));
    assertEquals(
        1,
        count(
            "SELECT count(*) FROM taska.account_deletion_operations WHERE state='ANONYMIZING' AND"
                + " steps->>'assignments'='CLEARED' AND steps->>'free'='MINIMIZED'"));
    assertEquals(
        1,
        count(
            "SELECT count(*) FROM taska.integration_grants WHERE id='"
                + grant
                + "' AND version=2"));
  }

  @Test
  void selfServiceDoesNotBypassTheLastGlobalAdministratorGuard() {
    sql("UPDATE taska.users SET global_role='GLOBAL_ADMIN' WHERE id='" + user + "'");
    var c = start();
    String proof = code(c);
    fails("LAST_ADMIN", () -> confirm(c, proof, UUID.randomUUID()));
    assertEquals(
        1,
        count(
            "SELECT count(*) FROM taska.users WHERE id='"
                + user
                + "' AND status='ACTIVE' AND account_deleted_at IS NULL"));
    assertEquals(
        1,
        count(
            "SELECT count(*) FROM taska.account_deletion_operations WHERE state='FAILED' AND"
                + " failure_code='LAST_ADMIN' AND fence_released_at IS NOT NULL"));
  }

  @Test
  void tenantChallengeBoundToPurposeTargetAndSingleReceipt() {
    var keys=new AccountSecurityKeys("k1:"+Base64.getEncoder().encodeToString(new byte[32]),"k1");
    var rpc=new TenantConfirmationRpc(db,tx,keys,remote,null,true);
    var tenant=UUID.randomUUID();
    var q=TenantConfirmationRequest.newBuilder().setActorId(user.toString()).setChannel("EMAIL")
       .setTenantVersion(3).setOperationKey(UUID.randomUUID().toString()).build();
    var actor=db.sql("SELECT * FROM taska.users WHERE id=:id").bind("id",user).fetch().one().block(WAIT);
    long version=((Number)actor.get("contact_version")).longValue();
    var c=rpc.issue(user,UUID.randomUUID(),tenant,q,actor,version).block(WAIT);
    var prepare=PreparePrivateDeliveryRequest.newBuilder().setEventId(c.get("event_id").toString())
       .setIdentityId(c.get("secret_ref").toString()).setSecretRef(c.get("secret_ref").toString())
       .setDeliveryId(UUID.randomUUID().toString())
       .setPurpose(PrivateDeliveryPurpose.DELETE_TENANT).build();
    assertFalse(rpc.prepare(prepare.toBuilder().setPurpose(PrivateDeliveryPurpose.DELETE_ACCOUNT).build()).block(WAIT).getActive());
    var delivery=rpc.prepare(prepare).block(WAIT);
    assertEquals(prepare.getDeliveryId(),delivery.getDeliveryId());
    assertEquals(prepare.getIdentityId(),delivery.getIdentityId());
    assertEquals(prepare.getEventId(),delivery.getEventId());
    assertEquals(prepare.getSecretRef(),delivery.getSecretRef());
    assertEquals(prepare.getPurpose(),delivery.getPurpose());
    assertTrue(delivery.getActive());
    assertTrue(delivery.getSecret().matches("[0-9]{8}"));
    var channels=AccountDeletionChannels.newBuilder().setEmailDeliveryReady(true)
      .setValidUntil(Instant.now().plusSeconds(10).toString()).build();
    var proof=q.toBuilder().setChallengeId(c.get("id").toString()).setCode(delivery.getSecret()).build();
    var wrong=proof.toBuilder().setOperationKey(UUID.randomUUID().toString())
      .setCode(delivery.getSecret().equals("00000000")?"11111111":"00000000").build();
    assertFalse(rpc.consume(c,actor,wrong,channels).block(WAIT));
    assertFalse(rpc.consume(c,actor,wrong,channels).block(WAIT));
    assertEquals(1,count("SELECT attempts FROM taska.confirmation_challenges WHERE purpose='DELETE_TENANT'"));
    assertTrue(rpc.consume(c,actor,proof,channels).block(WAIT));
    var consumed=rpc.prepare(prepare).block(WAIT);
    assertFalse(consumed.getActive());
    assertEquals(prepare.getDeliveryId(),consumed.getDeliveryId());
    assertTrue(consumed.getSecret().isEmpty());
    var used=db.sql("SELECT * FROM taska.confirmation_challenges WHERE id=:id")
       .bind("id",c.get("id")).fetch().one().block(WAIT);
    assertTrue(rpc.consume(used,actor,proof,channels).block(WAIT));
    assertFalse(rpc.consume(used,actor,proof.toBuilder().setOperationKey(UUID.randomUUID().toString()).build(),channels).block(WAIT));
    assertEquals(0,count("SELECT count(*) FROM taska.account_deletion_operations"));
  }
}
