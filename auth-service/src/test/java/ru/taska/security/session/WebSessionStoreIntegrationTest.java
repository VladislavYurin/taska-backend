package ru.taska.security.session;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.r2dbc.spi.ConnectionFactories;
import io.r2dbc.spi.ConnectionFactoryOptions;
import java.security.SecureRandom;
import java.sql.DriverManager;
import java.time.Clock;
import java.time.Duration;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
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
import reactor.test.StepVerifier;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;

@Testcontainers
@Timeout(90)
class WebSessionStoreIntegrationTest {
  private static final Duration WAIT = Duration.ofSeconds(15);
  private static final UUID USER = UUID.randomUUID(), A = UUID.randomUUID(), B = UUID.randomUUID();
  @Container static final PostgreSQLContainer<?> PG = new PostgreSQLContainer<>("postgres:16");
  static DatabaseClient db;
  static TransactionalOperator tx;
  WebSessionStore store;
  Set<UUID> active;
  AtomicLong aGeneration;
  byte[] receiptKey;

  @BeforeAll
  static void setup() throws Exception {
    try (var jdbc =
        DriverManager.getConnection(PG.getJdbcUrl(), PG.getUsername(), PG.getPassword())) {
      new liquibase.Liquibase(
              "db/changelog/db.changelog-master.yaml",
              new liquibase.resource.ClassLoaderResourceAccessor(),
              new liquibase.database.jvm.JdbcConnection(jdbc))
          .update("");
    }
    var factory =
        ConnectionFactories.get(
            ConnectionFactoryOptions.builder()
                .option(ConnectionFactoryOptions.DRIVER, "postgresql")
                .option(ConnectionFactoryOptions.HOST, PG.getHost())
                .option(ConnectionFactoryOptions.PORT, PG.getMappedPort(5432))
                .option(ConnectionFactoryOptions.DATABASE, PG.getDatabaseName())
                .option(ConnectionFactoryOptions.USER, PG.getUsername())
                .option(ConnectionFactoryOptions.PASSWORD, PG.getPassword())
                .build());
    db = DatabaseClient.create(factory);
    tx = TransactionalOperator.create(new R2dbcTransactionManager(factory));
  }

  @BeforeEach
  void seed() {
    db.sql(
            "TRUNCATE"
                + " taska.tenant_closures,taska.session_issuance_receipts,taska.refresh_rotation_receipts,taska.refresh_tokens,taska.tenant_sessions,taska.web_sessions,taska.users"
                + " CASCADE")
        .fetch()
        .rowsUpdated()
        .block(WAIT);
    db.sql(
            "INSERT INTO taska.users(id,email,display_name,status,global_role)"
                + " VALUES (:id,'session-test@example.invalid','Session Test','ACTIVE','USER')")
        .bind("id", USER)
        .fetch()
        .rowsUpdated()
        .block(WAIT);
    active = new HashSet<>(Set.of(A, B));
    aGeneration = new AtomicLong(3);
    receiptKey = new byte[32];
    new SecureRandom().nextBytes(receiptKey);
    store = createStore();
  }

  WebSessionStore createStore() {
    return new WebSessionStore(
        db,
        tx,
        Clock.systemUTC(),
        new SecureRandom(),
        Duration.ofHours(8),
        (tenant, user) ->
            active.contains(tenant) && USER.equals(user)
                ? Mono.just(tenant.equals(A) ? aGeneration.get() : 9L)
                : Mono.empty(),
        receiptKey);
  }

  private static void rejected(Mono<?> operation) {
    StepVerifier.create(operation).expectError(DomainException.class).verify(WAIT);
  }

  private AdminMfaStore adminMfa() {
    db.sql("UPDATE taska.users SET global_role='GLOBAL_ADMIN',email_verified_at=now() WHERE id=:id")
        .bind("id", USER).fetch().rowsUpdated().block(WAIT);
    return new AdminMfaStore(db, tx, store, Clock.systemUTC(), receiptKey);
  }

  private static Map<String, String> failure(Mono<?> command, DomainStatus status, String code) {
    var error = assertThrows(DomainException.class, () -> command.block(WAIT));
    assertEquals(status, error.getStatus());
    assertEquals(code, error.getDetails().get("code"));
    return error.getDetails();
  }

  private static Map<String, String> invalidChallenge(Mono<?> command, String reason) {
    var details = failure(command, DomainStatus.UNAUTHENTICATED, "INVALID_MFA_CHALLENGE");
    assertEquals(reason, details.get("reason"));
    assertEquals("CODE_MISMATCH".equals(reason), details.containsKey("attemptsRemaining"));
    return details;
  }

  private static String activeCode(AdminMfaStore mfa) {
    var delivery = mfa.claimDelivery().single().block(WAIT);
    return mfa.prepare(delivery.id(), delivery.event(), delivery.secretRef()).block(WAIT).code();
  }

  @Test
  void staleLoginDoesNotDiscloseTheNewEmailVerificationState() {
    var mfa = adminMfa();
    db.sql("UPDATE taska.users SET auth_version=2,email_verified_at=NULL WHERE id=:id")
        .bind("id", USER).fetch().rowsUpdated().block(WAIT);

    failure(mfa.start(USER, 1, UUID.randomUUID()), DomainStatus.UNAUTHENTICATED, "AUTHENTICATION_REQUIRED");
    failure(mfa.start(USER, 2, UUID.randomUUID()), DomainStatus.PERMISSION_DENIED, "MFA_DESTINATION_UNVERIFIED");
    assertEquals(0L, db.sql("SELECT count(*) FROM taska.confirmation_challenges")
        .mapValue(Long.class).one().block(WAIT));
    assertEquals(0L, db.sql("SELECT count(*) FROM taska.web_sessions")
        .mapValue(Long.class).one().block(WAIT));
  }

  @Test
  void adminMfaAttemptsAreDurableAndDoNotResetWithNewLoginKeys() {
    var mfa = adminMfa();
    UUID startKey = UUID.randomUUID();
    var challenge = mfa.start(USER, 1, startKey).block(WAIT);
    UUID id = UUID.fromString(challenge.getChallengeId());
    String wrong = "00000000".equals(activeCode(mfa)) ? "11111111" : "00000000";
    for (int i = 4; i > 0; i--) {
      UUID key = UUID.randomUUID();
      for (int repeat = 0; repeat < 2; repeat++) {
        var details = invalidChallenge(mfa.verify(id, key, wrong), "CODE_MISMATCH");
        assertEquals(Integer.toString(i), details.get("attemptsRemaining"));
      }
    }
    invalidChallenge(mfa.verify(id, UUID.randomUUID(), wrong), "ATTEMPTS_EXHAUSTED");
    invalidChallenge(mfa.resend(id, UUID.randomUUID()), "ATTEMPTS_EXHAUSTED");
    for (var key : Set.of(startKey, UUID.randomUUID())) {
      var details = failure(mfa.start(USER, 1, key), DomainStatus.RESOURCE_EXHAUSTED, "MFA_RETRY_LATER");
      long wait = Long.parseLong(details.get("retryAfterSeconds"));
      assertTrue(wait > 60 && wait <= 600);
    }
    assertEquals(0L, db.sql("SELECT count(*) FROM taska.web_sessions").mapValue(Long.class).one().block(WAIT));
  }

  @Test
  void adminMfaResendsPreserveExpiryAndReportTheActualBudget() {
    var mfa = adminMfa();
    var initial = mfa.start(USER, 1, UUID.randomUUID()).block(WAIT);
    assertEquals(3, initial.getResendsRemaining());
    UUID id = UUID.fromString(initial.getChallengeId());
    var early = failure(mfa.resend(id, UUID.randomUUID()), DomainStatus.RESOURCE_EXHAUSTED, "MFA_RETRY_LATER");
    long seconds = Long.parseLong(early.get("retryAfterSeconds"));
    assertTrue(seconds > 0 && seconds <= 60);
    for (int i = 2; i >= 0; i--) {
      db.sql("UPDATE taska.confirmation_challenges SET last_sent_at=now()-interval '61 seconds' WHERE id=:id")
          .bind("id", id).fetch().rowsUpdated().block(WAIT);
      UUID key = UUID.randomUUID();
      for (int repeat = 0; repeat < 2; repeat++) {
        var resend = mfa.resend(id, key).block(WAIT);
        assertEquals(i, resend.getResendsRemaining());
        assertEquals(initial.getExpiresAt(), resend.getExpiresAt());
      }
    }
    var limit = failure(mfa.resend(id, UUID.randomUUID()), DomainStatus.RESOURCE_EXHAUSTED, "MFA_RETRY_LATER");
    assertEquals(Map.of("code", "MFA_RETRY_LATER", "reason", "RESEND_LIMIT"), limit);
    assertEquals(0, mfa.start(USER, 1, UUID.randomUUID()).block(WAIT).getResendsRemaining());
  }

  @Test
  void concurrentAdminVerifyIssuesOneSessionAndRecognizesTheWinningKeyAfterRestart() {
    var mfa = adminMfa();
    UUID id = UUID.fromString(mfa.start(USER, 1, UUID.randomUUID()).block(WAIT).getChallengeId());
    String code = activeCode(mfa);
    UUID key = UUID.randomUUID();
    var results = reactor.core.publisher.Flux.merge(
            mfa.verify(id, key, code).materialize(),
            mfa.verify(id, key, code).materialize())
        .collectList().block(WAIT);
    assertEquals(1, results.stream().filter(reactor.core.publisher.Signal::isOnNext).count());
    var error = results.stream().filter(reactor.core.publisher.Signal::isOnError).findFirst().orElseThrow();
    assertEquals("MFA_ALREADY_VERIFIED", ((DomainException) error.getThrowable()).getDetails().get("code"));
    var restarted = new AdminMfaStore(db, tx, createStore(), Clock.systemUTC(), receiptKey);
    assertEquals(Map.of("code", "MFA_ALREADY_VERIFIED"),
        failure(restarted.verify(id, key, code), DomainStatus.ALREADY_EXISTS, "MFA_ALREADY_VERIFIED"));
    invalidChallenge(restarted.verify(id, UUID.randomUUID(), code), "CONSUMED");
    var early = failure(restarted.start(USER, 1, UUID.randomUUID()),
        DomainStatus.RESOURCE_EXHAUSTED, "MFA_RETRY_LATER");
    long seconds = Long.parseLong(early.get("retryAfterSeconds"));
    assertTrue(seconds > 0 && seconds <= 60);
    assertEquals(1L, db.sql("SELECT count(*) FROM taska.web_sessions").mapValue(Long.class).one().block(WAIT));
  }

  @Test
  void unknownExpiredAndStaleChallengesNeverIssueSessions() {
    var mfa = adminMfa();
    UUID id = UUID.fromString(mfa.start(USER, 1, UUID.randomUUID()).block(WAIT).getChallengeId());
    String code = activeCode(mfa);
    invalidChallenge(mfa.verify(UUID.randomUUID(), UUID.randomUUID(), code), "STALE");
    db.sql("UPDATE taska.confirmation_challenges SET issued_at=now()-interval '11 minutes',"
            + "expires_at=now()-interval '1 minute',last_sent_at=now()-interval '2 minutes'")
        .fetch().rowsUpdated().block(WAIT);
    invalidChallenge(mfa.verify(id, UUID.randomUUID(), code), "EXPIRED");
    UUID other = UUID.fromString(mfa.start(USER, 1, UUID.randomUUID()).block(WAIT).getChallengeId());
    String replacement = activeCode(mfa);
    db.sql("UPDATE taska.users SET email='another@example.invalid' WHERE id=:id")
        .bind("id", USER).fetch().rowsUpdated().block(WAIT);
    invalidChallenge(mfa.verify(other, UUID.randomUUID(), replacement), "STALE");
    failure(mfa.start(USER, 1, UUID.randomUUID()), DomainStatus.PERMISSION_DENIED, "MFA_DESTINATION_UNVERIFIED");
    assertEquals(0L, db.sql("SELECT count(*) FROM taska.web_sessions").mapValue(Long.class).one().block(WAIT));
  }

  @Test
  void persistedIssuanceAndRotationReceiptsSurviveStoreRestart() {
    UUID loginKey = UUID.randomUUID(),
        selectionKey = UUID.randomUUID(),
        rotationKey = UUID.randomUUID();
    var global = store.openGlobal(USER, "PASSWORD", loginKey).block(WAIT);
    var a = store.openTenant(USER, global.webSessionId(), A, selectionKey).block(WAIT);
    var rotated = store.rotate(a.refreshToken(), rotationKey).block(WAIT);
    var restarted = createStore();
    assertEquals(global, restarted.openGlobal(USER, "PASSWORD", loginKey).block(WAIT));
    assertEquals(a, restarted.openTenant(USER, global.webSessionId(), A, selectionKey).block(WAIT));
    assertEquals(rotated, restarted.rotate(a.refreshToken(), rotationKey).block(WAIT));
  }

  @Test
  void concurrentRotationWithSameKeyReturnsOneSuccessor() {
    var global = store.openGlobal(USER, "PASSWORD").block(WAIT);
    UUID key = UUID.randomUUID();
    var responses =
        reactor.core.publisher.Flux.merge(
                store
                    .rotate(global.refreshToken(), key)
                    .subscribeOn(reactor.core.scheduler.Schedulers.parallel()),
                store
                    .rotate(global.refreshToken(), key)
                    .subscribeOn(reactor.core.scheduler.Schedulers.parallel()))
            .collectList()
            .block(WAIT);
    assertEquals(2, responses.size());
    assertEquals(responses.get(0), responses.get(1));
    assertEquals(
        2L,
        db.sql("SELECT count(*) AS n FROM taska.refresh_tokens WHERE family_id=:family")
            .bind("family", global.familyId())
            .map((r, m) -> r.get("n", Long.class))
            .one()
            .block(WAIT));
    assertEquals(
        1L,
        db.sql(
                "SELECT count(*) AS n FROM taska.refresh_tokens"
                    + " WHERE family_id=:family AND revoked_at IS NULL")
            .bind("family", global.familyId())
            .map((r, m) -> r.get("n", Long.class))
            .one()
            .block(WAIT));
  }

  @Test
  void twoTenantsRotateAndRevokeIndependently() {
    var global = store.openGlobal(USER, "PASSWORD").block(WAIT);
    var a = store.openTenant(USER, global.webSessionId(), A).block(WAIT);
    var b = store.openTenant(USER, global.webSessionId(), B).block(WAIT);
    assertNotEquals(a.sessionId(), b.sessionId());
    assertNotEquals(a.familyId(), b.familyId());
    assertEquals(A, a.tenantId());
    assertEquals(B, b.tenantId());
    UUID key = UUID.randomUUID();
    var rotatedA = store.rotate(a.refreshToken(), key).block(WAIT);
    assertEquals(A, rotatedA.tenantId());
    assertEquals(a.sessionId(), rotatedA.sessionId());
    assertEquals(rotatedA, store.rotate(a.refreshToken(), key).block(WAIT));
    rejected(store.rotate(a.refreshToken(), UUID.randomUUID()));
    rejected(store.rotate(rotatedA.refreshToken(), UUID.randomUUID()));
    assertEquals(B, store.rotate(b.refreshToken(), UUID.randomUUID()).block(WAIT).tenantId());
  }

  @Test
  void inactiveMembershipAndBlockedAccountCannotMintSession() {
    var global = store.openGlobal(USER, "PASSWORD").block(WAIT);
    var a = store.openTenant(USER, global.webSessionId(), A).block(WAIT);
    active.remove(A);
    rejected(store.openTenant(USER, global.webSessionId(), A));
    rejected(store.rotate(a.refreshToken(), UUID.randomUUID()));
    db.sql("UPDATE taska.users SET status='BLOCKED' WHERE id=:id")
        .bind("id", USER)
        .fetch()
        .rowsUpdated()
        .block(WAIT);
    rejected(store.openGlobal(USER, "PASSWORD"));
    rejected(store.rotate(global.refreshToken(), UUID.randomUUID()));
  }

  @Test
  void changedMembershipGenerationRejectsOldTenantRefreshWithoutConsumingIt() {
    var global = store.openGlobal(USER, "PASSWORD").block(WAIT);
    var a = store.openTenant(USER, global.webSessionId(), A).block(WAIT);
    aGeneration.incrementAndGet();
    rejected(store.rotate(a.refreshToken(), UUID.randomUUID()));
    assertEquals(
        0L,
        db.sql(
                "SELECT count(*) AS n FROM taska.refresh_tokens"
                    + " WHERE family_id=:family AND revoked_at IS NOT NULL")
            .bind("family", a.familyId())
            .fetch()
            .one()
            .map(row -> ((Number) row.get("n")).longValue())
            .block(WAIT));
    var fresh = store.openTenant(USER, global.webSessionId(), A).block(WAIT);
    assertEquals(
        4L, store.rotate(fresh.refreshToken(), UUID.randomUUID()).block(WAIT).membershipVersion());
  }

  @Test
  void inactiveMembershipAndAuthorityOutageKeepTheirDistinctErrorsAndPreserveRefresh() {
    var global = store.openGlobal(USER, "PASSWORD").block(WAIT);
    var a = store.openTenant(USER, global.webSessionId(), A).block(WAIT);
    for (var status : java.util.List.of(DomainStatus.PERMISSION_DENIED, DomainStatus.UNAVAILABLE)) {
      var authority =
          new WebSessionStore(
              db,
              tx,
              Clock.systemUTC(),
              new SecureRandom(),
              Duration.ofHours(8),
              (t, u) ->
                  Mono.error(
                      new DomainException(
                          status,
                          status == DomainStatus.PERMISSION_DENIED
                              ? "MEMBERSHIP_INACTIVE"
                              : "Authority unavailable")),
              receiptKey);
      StepVerifier.create(authority.openTenant(USER, global.webSessionId(), A))
          .expectErrorMatches(e -> e instanceof DomainException d && d.getStatus() == status)
          .verify(WAIT);
      StepVerifier.create(authority.rotate(a.refreshToken(), UUID.randomUUID()))
          .expectErrorMatches(e -> e instanceof DomainException d && d.getStatus() == status)
          .verify(WAIT);
    }
    assertNotNull(store.rotate(a.refreshToken(), UUID.randomUUID()).block(WAIT));
  }

  @Test
  void aRotationReceiptCannotUpgradeTheOriginalMembershipBinding() {
    var global = store.openGlobal(USER, "PASSWORD").block(WAIT);
    var a = store.openTenant(USER, global.webSessionId(), A).block(WAIT);
    UUID key = UUID.randomUUID();
    var rotated = store.rotate(a.refreshToken(), key).block(WAIT);
    aGeneration.incrementAndGet();
    StepVerifier.create(store.rotate(a.refreshToken(), key))
        .expectErrorMatches(
            e ->
                e instanceof DomainException d
                    && d.getStatus() == DomainStatus.UNAUTHENTICATED
                    && d.getMessage().contains("TOKEN_REVOKED"))
        .verify(WAIT);
    rejected(store.rotate(rotated.refreshToken(), UUID.randomUUID()));
    assertEquals(
        2L,
        db.sql("SELECT count(*) AS n FROM taska.refresh_tokens WHERE family_id=:family")
            .bind("family", a.familyId())
            .map((r, m) -> r.get("n", Long.class))
            .one()
            .block(WAIT));
    var fresh = store.openTenant(USER, global.webSessionId(), A).block(WAIT);
    assertEquals(4L, fresh.membershipVersion());
  }

  @Test
  void logoutRevokesParentAndChildrenButPreservesAnotherLogin() {
    var first = store.openGlobal(USER, "PASSWORD").block(WAIT);
    var childA = store.openTenant(USER, first.webSessionId(), A).block(WAIT);
    var childB = store.openTenant(USER, first.webSessionId(), B).block(WAIT);
    var second = store.openGlobal(USER, "PASSWORD").block(WAIT);
    var secondChild = store.openTenant(USER, second.webSessionId(), A).block(WAIT);
    store.revokeWeb(USER, first.webSessionId()).block(WAIT);
    store.revokeWeb(USER, first.webSessionId()).block(WAIT);
    rejected(store.rotate(first.refreshToken(), UUID.randomUUID()));
    rejected(store.rotate(childA.refreshToken(), UUID.randomUUID()));
    rejected(store.rotate(childB.refreshToken(), UUID.randomUUID()));
    assertNotNull(store.rotate(second.refreshToken(), UUID.randomUUID()).block(WAIT));
    assertNotNull(store.rotate(secondChild.refreshToken(), UUID.randomUUID()).block(WAIT));
    assertEquals(1L, second.authVersion());
    assertEquals(
        1L,
        db.sql("SELECT auth_version AS n FROM taska.users WHERE id=:user")
            .bind("user", USER)
            .map((r, m) -> r.get("n", Long.class))
            .one()
            .block(WAIT));
  }

  @Test
  void unknownSessionsAndTenantSelectionsAreNotAuthenticationFailures() {
    var global = store.openGlobal(USER, "PASSWORD").block(WAIT);
    for (var operation :
        java.util.List.of(
            store.revokeTenant(USER, UUID.randomUUID()),
            store.revokeWeb(USER, UUID.randomUUID()),
            store.revokeWeb(UUID.randomUUID(), global.webSessionId()),
            store.openTenant(USER, global.webSessionId(), UUID.randomUUID()))) {
      StepVerifier.create(operation)
          .expectErrorMatches(
              e -> e instanceof DomainException d && d.getStatus() == DomainStatus.NOT_FOUND)
          .verify(WAIT);
    }
    assertNotNull(store.rotate(global.refreshToken(), UUID.randomUUID()).block(WAIT));
  }

  @Test
  void revokeOneTenantKeepsOtherAndRevokeAllEndsBoth() {
    var global = store.openGlobal(USER, "PASSWORD").block(WAIT);
    var a = store.openTenant(USER, global.webSessionId(), A).block(WAIT);
    var b = store.openTenant(USER, global.webSessionId(), B).block(WAIT);
    store.revokeTenant(USER, a.sessionId()).block(WAIT);
    store.revokeTenant(USER, a.sessionId()).block(WAIT);
    rejected(store.rotate(a.refreshToken(), UUID.randomUUID()));
    assertNotNull(store.rotate(b.refreshToken(), UUID.randomUUID()).block(WAIT));
    store.revokeAll(USER).block(WAIT);
    rejected(store.rotate(global.refreshToken(), UUID.randomUUID()));
    rejected(store.rotate(b.refreshToken(), UUID.randomUUID()));
  }

  @Test
  void accountGenerationChangeInvalidatesEveryOlderSession() {
    var global = store.openGlobal(USER, "PASSWORD").block(WAIT);
    var tenant = store.openTenant(USER, global.webSessionId(), A).block(WAIT);
    db.sql("UPDATE taska.users SET auth_version=auth_version+1 WHERE id=:user")
        .bind("user", USER)
        .fetch()
        .rowsUpdated()
        .block(WAIT);
    rejected(store.rotate(global.refreshToken(), UUID.randomUUID()));
    rejected(store.rotate(tenant.refreshToken(), UUID.randomUUID()));
    rejected(store.openTenant(USER, global.webSessionId(), A));
    assertEquals(2L, store.openGlobal(USER, "PASSWORD").block(WAIT).authVersion());
  }

  @Test
  void issuanceRetryReturnsSameSecretAndKeyCannotSelectAnotherTenant() {
    UUID globalKey = UUID.randomUUID(), tenantKey = UUID.randomUUID();
    var first = store.openGlobal(USER, "PASSWORD", globalKey).block(WAIT);
    var retry = store.openGlobal(USER, "PASSWORD", globalKey).block(WAIT);
    assertEquals(first, retry);
    var a = store.openTenant(USER, first.webSessionId(), A, tenantKey).block(WAIT);
    assertEquals(a, store.openTenant(USER, first.webSessionId(), A, tenantKey).block(WAIT));
    rejected(store.openTenant(USER, first.webSessionId(), B, tenantKey));
    store.revokeTenant(USER, a.sessionId()).block(WAIT);
    rejected(store.openTenant(USER, first.webSessionId(), A, tenantKey));
  }

  @Test
  void expiredReceiptsEraseSecretsWithoutRevokingValidFamily() {
    UUID issueKey = UUID.randomUUID(), rotateKey = UUID.randomUUID();
    var initial = store.openGlobal(USER, "PASSWORD", issueKey).block(WAIT);
    var next = store.rotate(initial.refreshToken(), rotateKey).block(WAIT);
    db.sql(
            "UPDATE taska.session_issuance_receipts SET expires_at=created_at+interval '1"
                + " microsecond'")
        .fetch()
        .rowsUpdated()
        .block(WAIT);
    db.sql(
            "UPDATE taska.refresh_rotation_receipts SET expires_at=created_at+interval '1"
                + " microsecond'")
        .fetch()
        .rowsUpdated()
        .block(WAIT);
    new SessionReceiptCleanup(db).purge().block(WAIT);
    assertEquals(
        0L,
        db.sql(
                "SELECT count(*) AS n FROM taska.session_issuance_receipts"
                    + " WHERE ciphertext IS NOT NULL")
            .fetch()
            .one()
            .map(row -> ((Number) row.get("n")).longValue())
            .block(WAIT));
    assertEquals(
        0L,
        db.sql(
                "SELECT count(*) AS n FROM taska.refresh_rotation_receipts"
                    + " WHERE ciphertext IS NOT NULL")
            .fetch()
            .one()
            .map(row -> ((Number) row.get("n")).longValue())
            .block(WAIT));
    StepVerifier.create(store.openGlobal(USER, "PASSWORD", issueKey))
        .expectErrorMatches(
            error ->
                error instanceof DomainException domain
                    && domain.getStatus() == DomainStatus.ABORTED)
        .verify(WAIT);
    StepVerifier.create(store.rotate(initial.refreshToken(), rotateKey))
        .expectErrorMatches(
            error ->
                error instanceof DomainException domain
                    && domain.getStatus() == DomainStatus.ABORTED)
        .verify(WAIT);
    assertNotNull(store.rotate(next.refreshToken(), UUID.randomUUID()).block(WAIT));
  }
WebSessionStore administrativeStore() {
    return new WebSessionStore(
        db,
        tx,
        Clock.systemUTC(),
        new SecureRandom(),
        Duration.ofHours(8),
        new WebSessionStore.MembershipAuthority() {
          public Mono<Long> current(UUID tenant, UUID user) {
            return Mono.empty();
          }
public Mono<Void> administrativeTarget(UUID tenant, UUID user) {
            return active.contains(tenant) && USER.equals(user)
                ? Mono.empty()
                : Mono.error(new DomainException(DomainStatus.NOT_FOUND, "TENANT_NOT_FOUND"));
          }
        },
        receiptKey);
  }

  @Test
  void administrativeSelectionHasNoMembershipAndSurvivesRotationAndReplay() {
    db.sql("UPDATE taska.users SET global_role='GLOBAL_ADMIN',email_verified_at=now() WHERE id=:u")
        .bind("u", USER)
        .fetch()
        .rowsUpdated()
        .block(WAIT);
    var admin = administrativeStore();
    var web = admin.openVerifiedAdmin(USER, 1).block(WAIT);
    UUID key = UUID.randomUUID();
    var selected = admin.openTenant(USER, web.webSessionId(), A, key).block(WAIT);
    org.junit.jupiter.api.Assertions.assertTrue(selected.administrative());
    assertEquals(0, selected.membershipVersion());
    assertEquals(selected, admin.openTenant(USER, web.webSessionId(), A, key).block(WAIT));
    var rotated = admin.rotate(selected.refreshToken(), UUID.randomUUID()).block(WAIT);
    org.junit.jupiter.api.Assertions.assertTrue(rotated.administrative());
    assertEquals(A, rotated.tenantId());
    assertEquals(
        2L,
        db.sql("SELECT count(*) FROM taska.administrative_session_audit")
            .map((row, meta) -> row.get(0, Long.class))
            .one()
            .block(WAIT));
    db.sql("UPDATE taska.users SET global_role='USER' WHERE id=:u")
        .bind("u", USER)
        .fetch()
        .rowsUpdated()
        .block(WAIT);
    rejected(admin.rotate(rotated.refreshToken(), UUID.randomUUID()));
    rejected(admin.openTenant(USER, web.webSessionId(), A, UUID.randomUUID()));
  }

  @Test
  void administrativeSelectionRejectsIncompleteMfaAndUnknownTarget() {
    var web = store.openGlobal(USER, "PASSWORD").block(WAIT);
    db.sql("UPDATE taska.users SET global_role='GLOBAL_ADMIN' WHERE id=:u")
        .bind("u", USER)
        .fetch()
        .rowsUpdated()
        .block(WAIT);
    rejected(administrativeStore().openTenant(USER, web.webSessionId(), A, UUID.randomUUID()));
    var verified = administrativeStore().openVerifiedAdmin(USER, 1).block(WAIT);
    rejected(
        administrativeStore()
            .openTenant(USER, verified.webSessionId(), UUID.randomUUID(), UUID.randomUUID()));
    assertEquals(
        0L,
        db.sql("SELECT count(*) FROM taska.administrative_session_audit")
            .map((row, meta) -> row.get(0, Long.class))
            .one()
            .block(WAIT));
  }

  @Test
  void staleMembershipCannotIssueAgainAfterTenantClosure() {
    var global = store.openGlobal(USER, "PASSWORD").block(WAIT);
    var key = UUID.randomUUID();
    var issued = store.openTenant(USER, global.webSessionId(), A, key).block(WAIT);
    var op = UUID.randomUUID();
    class Cleanup extends ru.taska.security.account.AuthTenantCleanup {
      Cleanup() {
        super(
            new org.springframework.beans.factory.support.StaticListableBeanFactory()
                .getBeanProvider(ru.taska.capability.ManagedDomainReads.class),
            WebSessionStoreIntegrationTest.db,
            WebSessionStoreIntegrationTest.tx);
      }

      Mono<Boolean> close(UUID id) {
        return clean(A, id, USER);
      }
    }
    var worker = new Cleanup();
    assertEquals(true, worker.close(op).block(WAIT));
    assertEquals(true, worker.close(op).block(WAIT));
    StepVerifier.create(worker.close(UUID.randomUUID())).expectError().verify(WAIT);
    rejected(store.openTenant(USER, global.webSessionId(), A, key));
    rejected(store.openTenant(USER, global.webSessionId(), A, UUID.randomUUID()));
    rejected(store.rotate(issued.refreshToken(), UUID.randomUUID()));
    assertNotNull(store.openTenant(USER, global.webSessionId(), B, UUID.randomUUID()).block(WAIT));
    StepVerifier.create(
            db.sql("UPDATE taska.tenant_sessions SET revoked_at=NULL WHERE tenant_id=:t")
                .bind("t", A)
                .then())
        .expectError(org.springframework.dao.DataIntegrityViolationException.class)
        .verify(WAIT);
  }
}
