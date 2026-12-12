package ru.taska.security.account;

import static org.junit.jupiter.api.Assertions.*;

import io.r2dbc.spi.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.*;
import org.springframework.r2dbc.connection.R2dbcTransactionManager;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.security.crypto.bcrypt.BCryptPasswordEncoder;
import org.springframework.transaction.reactive.TransactionalOperator;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.*;
import reactor.core.publisher.*;
import ru.taska.api.b2b.v1.*;
import ru.taska.exception.DomainException;
import ru.taska.security.PasswordHashServiceImpl;

@Testcontainers
@Timeout(90)
class EmailChangeStoreIntegrationTest {
  @Container static final PostgreSQLContainer<?> PG = new PostgreSQLContainer<>("postgres:16");
  static DatabaseClient db;
  static TransactionalOperator tx;
  static final Duration WAIT = Duration.ofSeconds(15);
  final UUID user = UUID.randomUUID(),
      other = UUID.randomUUID(),
      session = UUID.randomUUID(),
      otherSession = UUID.randomUUID();
  final AtomicReference<Instant> instant =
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
          return instant.get();
        }
      };
  final BCryptPasswordEncoder bcrypt = new BCryptPasswordEncoder(4);
  EmailChangeStore store;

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
    sql(
        "TRUNCATE"
            + " taska.users,taska.signup_rate_limits,taska.email_change_receipts,taska.outbox_events"
            + " CASCADE");
    for (UUID id : List.of(user, other)) {
      db.sql(
              "INSERT INTO taska.users(id,email,display_name,status)"
                  + " VALUES(:id,:email,'Name','ACTIVE')")
          .bind("id", id)
          .bind("email", id + "@example.invalid")
          .fetch()
          .rowsUpdated()
          .block(WAIT);
      db.sql(
              "INSERT INTO"
                  + " taska.web_sessions(id,user_id,state,assurance,auth_version,created_at,expires_at)"
                  + " VALUES(:id,:u,'ACTIVE','SOCIAL',1,:now,:expires)")
          .bind("id", id.equals(user) ? session : otherSession)
          .bind("u", id)
          .bind("now", instant.get().minusSeconds(1).atOffset(ZoneOffset.UTC))
          .bind("expires", instant.get().plusSeconds(7200).atOffset(ZoneOffset.UTC))
          .fetch()
          .rowsUpdated()
          .block(WAIT);
    }
    db.sql(
            "INSERT INTO taska.credentials(user_id,credential_type,secret_hash,algo)"
                + " VALUES(:u,'PASSWORD',:hash,'BCRYPT')")
        .bind("u", user)
        .bind("hash", bcrypt.encode("Previous1!"))
        .fetch()
        .rowsUpdated()
        .block(WAIT);
    store =
        new EmailChangeStore(
            db,
            tx,
            new AccountSecurityKeys("k1:" + Base64.getEncoder().encodeToString(new byte[32]), "k1"),
            new PasswordHashServiceImpl(
                bcrypt,
                org.springframework.security.crypto.argon2.Argon2PasswordEncoder
                    .defaultsForSpringSecurity_v5_8()),
            clock);
  }

  void sql(String s) {
    db.sql(s).fetch().rowsUpdated().block(WAIT);
  }

  long count(String s) {
    return db.sql(s).map((r, m) -> ((Number) r.get(0)).longValue()).one().block(WAIT);
  }

  Map<String, Object> user() {
    return db.sql("SELECT * FROM taska.users WHERE id=:u")
        .bind("u", user)
        .fetch()
        .one()
        .block(WAIT);
  }

  EmailChangeChallenge start() {
    return store
        .start(user, session, "new@example.invalid", "Previous1!", "127.0.0.1", UUID.randomUUID())
        .block(WAIT);
  }

  PreparedPrivateDelivery prepared(String id, PrivateDeliveryPurpose purpose) {
    var event =
        db.sql(
                "SELECT id FROM taska.email_change_outbox WHERE secret_ref=:id AND kind=:kind ORDER"
                    + " BY created_at DESC,revision DESC LIMIT 1")
            .bind("id", UUID.fromString(id))
            .bind("kind", purpose.name())
            .map((r, m) -> r.get("id", UUID.class))
            .one()
            .block(WAIT);
    return store
        .prepare(
            PreparePrivateDeliveryRequest.newBuilder()
                .setDeliveryId(UUID.randomUUID().toString())
                .setEventId(event.toString())
                .setIdentityId(id)
                .setSecretRef(id)
                .setPurpose(purpose)
                .build())
        .block(WAIT);
  }

  void confirm(EmailChangeChallenge c, String code, UUID key) {
    store.confirm(user, session, UUID.fromString(c.getChallengeId()), code, key).block(WAIT);
  }

  DomainException fails(String code, Mono<?> work) {
    var e = assertThrows(DomainException.class, () -> work.block(WAIT));
    assertEquals(code, e.getMessage());
    return e;
  }

  @Test
  void currentAddressNeedsARealOneTimeCodeWithoutAContactChangeOrAdminEnrollment() {
    var before = user();
    var own = user + "@EXAMPLE.INVALID";
    fails(
        "VALIDATION_FAILED",
        store.start(user, session, own, "wrong", "127.0.0.1", UUID.randomUUID()));
    var challenge =
        store.start(user, session, own, "Previous1!", "127.0.0.1", UUID.randomUUID()).block(WAIT);
    var proof = prepared(challenge.getChallengeId(), PrivateDeliveryPurpose.CHANGE_EMAIL);
    assertTrue(proof.getActive());
    var wrong = "00000000".equals(proof.getSecret()) ? "11111111" : "00000000";
    fails(
        "VALIDATION_FAILED",
        store.confirm(
            user, session, UUID.fromString(challenge.getChallengeId()), wrong, UUID.randomUUID()));
    assertNull(user().get("free_verified_contact_version"));
    var key = UUID.randomUUID();
    confirm(challenge, proof.getSecret(), key);
    confirm(challenge, proof.getSecret(), key);
    var after = user();
    for (String column : List.of("email", "contact_version", "auth_version", "profile_version"))
      assertEquals(before.get(column), after.get(column));
    assertEquals(after.get("contact_version"), after.get("free_verified_contact_version"));
    assertNull(after.get("email_verified_at"));
    assertEquals(
        0, count("SELECT count(*) FROM taska.outbox_events WHERE event_type='UserEmailChanged'"));
    assertEquals(1, count("SELECT count(*) FROM taska.email_change_outbox"));
    assertFalse(
        prepared(challenge.getChallengeId(), PrivateDeliveryPurpose.CHANGE_EMAIL).getActive());
    fails(
        "EMAIL_IN_USE",
        store.start(user, session, own, "Previous1!", "127.0.0.1", UUID.randomUUID()));
    sql("UPDATE taska.users SET email='modified@example.invalid' WHERE id='" + user + "'");
    assertNull(user().get("free_verified_contact_version"));
  }

  @Test
  void confirmedEmailPreservesIdentitySessionsAndProducesOpaqueEffects() {
    var before = user();
    var c = start();
    assertEquals(user + "@example.invalid", user().get("email"));
    var p = prepared(c.getChallengeId(), PrivateDeliveryPurpose.CHANGE_EMAIL);
    assertTrue(p.getActive());
    assertTrue(p.getSecret().matches("[0-9]{8}"));
    assertEquals("new@example.invalid", p.getEmail());
    UUID key = UUID.randomUUID();
    confirm(c, p.getSecret(), key);
    confirm(c, p.getSecret(), key);
    var after = user();
    assertEquals("new@example.invalid", after.get("email"));
    assertEquals(after.get("contact_version"), after.get("free_verified_contact_version"));
    assertNull(after.get("email_verified_at"));
    assertEquals(before.get("auth_version"), after.get("auth_version"));
    assertEquals(before.get("profile_version"), after.get("profile_version"));
    assertEquals(2L, ((Number) after.get("contact_version")).longValue());
    assertEquals(
        2,
        count(
            "SELECT count(*) FROM taska.web_sessions WHERE state='ACTIVE' AND revoked_at IS NULL"));
    assertFalse(prepared(c.getChallengeId(), PrivateDeliveryPurpose.CHANGE_EMAIL).getActive());
    var old = prepared(c.getChallengeId(), PrivateDeliveryPurpose.EMAIL_CHANGE_SECURITY);
    assertTrue(old.getActive());
    assertEquals(user + "@example.invalid", old.getEmail());
    assertTrue(old.getSecret().isEmpty());
    assertTrue(old.getActionUrl().isEmpty());
    assertEquals(
        1, count("SELECT count(*) FROM taska.outbox_events WHERE event_type='UserEmailChanged'"));
    assertEquals(3, count("SELECT count(*) FROM taska.email_change_outbox"));
    String payload =
        db.sql("SELECT payload::text FROM taska.outbox_events WHERE event_type='UserEmailChanged'")
            .map((r, m) -> r.get(0, String.class))
            .one()
            .block(WAIT);
    assertFalse(payload.contains("@"));
    assertFalse(payload.contains(p.getSecret()));
    assertTrue(payload.contains("contactVersion"));
    var eventRow =
        db.sql(
                "SELECT e.*,o.event_json FROM taska.outbox_events e JOIN taska.email_change_outbox"
                    + " o ON o.id=e.id WHERE e.aggregate_id=:u")
            .bind("u", user)
            .fetch()
            .one()
            .block(WAIT);
    var json = tools.jackson.databind.json.JsonMapper.builder().build();
    var kafka =
        new ru.taska.mapper.OutboxEventMapper(json)
            .toTaskaEvent(
                ru.taska.entity.OutboxEvent.builder()
                    .id((UUID) eventRow.get("id"))
                    .aggregateType((String) eventRow.get("aggregate_type"))
                    .aggregateId(user)
                    .eventType((String) eventRow.get("event_type"))
                    .requestId((String) eventRow.get("request_id"))
                    .payload(json.readTree(payload))
                    .createdAt(((java.time.OffsetDateTime) eventRow.get("created_at")).toInstant())
                    .build());
    assertEquals(
        kafka,
        json.readValue((String) eventRow.get("event_json"), ru.taska.event.TaskaEvent.class));

    fails(
        "RESOURCE_NOT_FOUND",
        store.confirm(
            user, session, UUID.fromString(c.getChallengeId()), p.getSecret(), UUID.randomUUID()));
    fails(
        "IDEMPOTENCY_CONFLICT",
        store.confirm(user, session, UUID.fromString(c.getChallengeId()), "99999999", key));
  }

  @Test
  void wrongCodeCommitsAttemptsAndSameKeyDoesNotBurnAnother() {
    var c = start();
    String correct = prepared(c.getChallengeId(), PrivateDeliveryPurpose.CHANGE_EMAIL).getSecret();
    String wrong = correct.equals("00000000") ? "11111111" : "00000000";
    UUID key = UUID.randomUUID();
    var e =
        fails(
            "VALIDATION_FAILED",
            store.confirm(user, session, UUID.fromString(c.getChallengeId()), wrong, key));
    assertEquals("code", e.getDetails().get("field"));
    fails(
        "VALIDATION_FAILED",
        store.confirm(user, session, UUID.fromString(c.getChallengeId()), wrong, key));
    assertEquals(1, count("SELECT attempts FROM taska.email_change_challenges"));
    for (int i = 1; i < 5; i++)
      fails(
          i == 4 ? "CONFIRMATION_EXPIRED" : "VALIDATION_FAILED",
          store.confirm(
              user, session, UUID.fromString(c.getChallengeId()), wrong, UUID.randomUUID()));
    fails(
        "CONFIRMATION_EXPIRED",
        store.confirm(
            user, session, UUID.fromString(c.getChallengeId()), correct, UUID.randomUUID()));
    assertEquals(user + "@example.invalid", user().get("email"));
    assertFalse(prepared(c.getChallengeId(), PrivateDeliveryPurpose.CHANGE_EMAIL).getActive());
  }

  @Test
  void reauthUsesPasswordEvenForSocialAndRejectsGa() {
    var c = start();
    fails(
        "VALIDATION_FAILED",
        store.start(
            user, session, "another@example.invalid", "wrong", "127.0.0.2", UUID.randomUUID()));
    assertTrue(prepared(c.getChallengeId(), PrivateDeliveryPurpose.CHANGE_EMAIL).getActive());
    sql("UPDATE taska.users SET global_role='GLOBAL_ADMIN' WHERE id='" + user + "'");
    fails(
        "OPERATOR_REQUIRED",
        store.start(
            user,
            session,
            "another@example.invalid",
            "Previous1!",
            "127.0.0.3",
            UUID.randomUUID()));
    assertFalse(prepared(c.getChallengeId(), PrivateDeliveryPurpose.CHANGE_EMAIL).getActive());
  }

  @Test
  void providerOnlyRequiresSocialNoOlderThanFiveMinutes() {
    store
        .start(other, otherSession, "social@example.invalid", "", "127.0.0.1", UUID.randomUUID())
        .block(WAIT);
    instant.updateAndGet(i -> i.plusSeconds(299));
    store
        .start(other, otherSession, "boundary@example.invalid", "", "127.0.0.2", UUID.randomUUID())
        .block(WAIT);
    instant.updateAndGet(i -> i.plusSeconds(1));
    fails(
        "REAUTHENTICATION_REQUIRED",
        store.start(
            other, otherSession, "late@example.invalid", "", "127.0.0.3", UUID.randomUUID()));
    sql("UPDATE taska.web_sessions SET assurance='PASSWORD' WHERE id='" + otherSession + "'");
    fails(
        "REAUTHENTICATION_REQUIRED",
        store.start(
            other,
            otherSession,
            "passwordless@example.invalid",
            "",
            "127.0.0.4",
            UUID.randomUUID()));
  }

  @Test
  void resendRotatesProofWithoutExtendingDeadlineOrResettingAttempts() {
    var c = start();
    String first = prepared(c.getChallengeId(), PrivateDeliveryPurpose.CHANGE_EMAIL).getSecret();
    fails(
        "RATE_LIMITED",
        store.resend(user, session, UUID.fromString(c.getChallengeId()), UUID.randomUUID()));
    instant.updateAndGet(i -> i.plusSeconds(60));
    UUID key = UUID.randomUUID();
    var next = store.resend(user, session, UUID.fromString(c.getChallengeId()), key).block(WAIT);
    assertEquals(
        next, store.resend(user, session, UUID.fromString(c.getChallengeId()), key).block(WAIT));
    assertEquals(c.getExpiresAt(), next.getExpiresAt());
    String second = prepared(c.getChallengeId(), PrivateDeliveryPurpose.CHANGE_EMAIL).getSecret();
    assertNotEquals(first, second);
    fails(
        "VALIDATION_FAILED",
        store.confirm(
            user, session, UUID.fromString(c.getChallengeId()), first, UUID.randomUUID()));
    assertEquals(1, count("SELECT attempts FROM taska.email_change_challenges"));
    confirm(next, second, UUID.randomUUID());
  }

  @Test
  void resendReportsActualCooldownAndExhaustionWithoutChangingState() {
    var c = start();
    UUID id = UUID.fromString(c.getChallengeId());
    assertEquals(3, c.getResendsRemaining());
    instant.updateAndGet(i -> i.plusMillis(20500));
    UUID key = UUID.randomUUID();
    var early =
        assertThrows(DomainException.class, () -> store.resend(user, session, id, key).block(WAIT));
    assertEquals("40", early.getDetails().get("retryAfterSeconds"));
    instant.updateAndGet(i -> i.plusSeconds(40));
    assertEquals(
        early.getDetails(),
        assertThrows(DomainException.class, () -> store.resend(user, session, id, key).block(WAIT))
            .getDetails());
    for (int remaining = 2; remaining >= 0; remaining--) {
      var next = store.resend(user, session, id, UUID.randomUUID()).block(WAIT);
      assertEquals(remaining, next.getResendsRemaining());
      assertEquals(c.getExpiresAt(), next.getExpiresAt());
      instant.updateAndGet(i -> i.plusSeconds(60));
    }
    long outbox = count("SELECT count(*) FROM taska.email_change_outbox");
    for (int i = 0; i < 2; i++) {
      var exhausted =
          assertThrows(
              DomainException.class,
              () -> store.resend(user, session, id, UUID.randomUUID()).block(WAIT));
      assertEquals("RESEND_LIMIT", exhausted.getDetails().get("reason"));
      assertFalse(exhausted.getDetails().containsKey("retryAfterSeconds"));
    }
    assertEquals(outbox, count("SELECT count(*) FROM taska.email_change_outbox"));
    assertEquals(3, count("SELECT revision FROM taska.email_change_challenges"));
    assertEquals(0, count("SELECT attempts FROM taska.email_change_challenges"));
  }

  @Test
  void passwordAndCodeViolationsHaveDistinctSafeReasons() {
    for (var entry : Map.of("", "REQUIRED", "wrong", "MISMATCH").entrySet()) {
      var failure =
          assertThrows(
              DomainException.class,
              () ->
                  store
                      .start(
                          user,
                          session,
                          "new@example.invalid",
                          entry.getKey(),
                          "owned-ip",
                          UUID.randomUUID())
                      .block(WAIT));
      assertEquals(entry.getValue(), failure.getDetails().get("violation"));
      assertEquals("currentPassword", failure.getDetails().get("field"));
    }
    assertEquals(0, count("SELECT count(*) FROM taska.email_change_challenges"));
    var c = start();
    String correct = prepared(c.getChallengeId(), PrivateDeliveryPurpose.CHANGE_EMAIL).getSecret();
    var failure =
        assertThrows(
            DomainException.class,
            () ->
                store
                    .confirm(
                        user,
                        session,
                        UUID.fromString(c.getChallengeId()),
                        correct.equals("00000000") ? "11111111" : "00000000",
                        UUID.randomUUID())
                    .block(WAIT));
    assertEquals("MISMATCH", failure.getDetails().get("violation"));
  }

  @Test
  void expiredAndForeignChallengesNeverMutate() {
    var c = start();
    String code = prepared(c.getChallengeId(), PrivateDeliveryPurpose.CHANGE_EMAIL).getSecret();
    fails(
        "RESOURCE_NOT_FOUND",
        store.confirm(
            other, otherSession, UUID.fromString(c.getChallengeId()), code, UUID.randomUUID()));
    fails(
        "RESOURCE_NOT_FOUND",
        store.confirm(user, session, UUID.randomUUID(), code, UUID.randomUUID()));
    instant.updateAndGet(i -> i.plusSeconds(600));
    fails(
        "CONFIRMATION_EXPIRED",
        store.confirm(user, session, UUID.fromString(c.getChallengeId()), code, UUID.randomUUID()));
    assertEquals(user + "@example.invalid", user().get("email"));
  }

  @Test
  void changedPasswordOrRevokedSessionFencesConfirm() {
    var c = start();
    String code = prepared(c.getChallengeId(), PrivateDeliveryPurpose.CHANGE_EMAIL).getSecret();
    sql("UPDATE taska.users SET password_version=password_version+1 WHERE id='" + user + "'");
    fails(
        "RESOURCE_NOT_FOUND",
        store.confirm(user, session, UUID.fromString(c.getChallengeId()), code, UUID.randomUUID()));
    assertFalse(prepared(c.getChallengeId(), PrivateDeliveryPurpose.CHANGE_EMAIL).getActive());
    sql(
        "UPDATE taska.web_sessions SET state='REVOKED',revoked_at=now() WHERE id='"
            + session
            + "'");
    fails(
        "SESSION_REQUIRED",
        store.resend(user, session, UUID.fromString(c.getChallengeId()), UUID.randomUUID()));
  }

  @Test
  void occupiedAtStartPreservesPendingAndConfirmRechecks() {
    var c = start();
    String code = prepared(c.getChallengeId(), PrivateDeliveryPurpose.CHANGE_EMAIL).getSecret();
    fails(
        "EMAIL_IN_USE",
        store.start(
            user,
            session,
            other + "@EXAMPLE.INVALID",
            "Previous1!",
            "127.0.0.2",
            UUID.randomUUID()));
    assertTrue(prepared(c.getChallengeId(), PrivateDeliveryPurpose.CHANGE_EMAIL).getActive());
    sql("UPDATE taska.users SET email='NEW@example.invalid' WHERE id='" + other + "'");
    fails(
        "EMAIL_IN_USE",
        store.confirm(user, session, UUID.fromString(c.getChallengeId()), code, UUID.randomUUID()));
    assertEquals(user + "@example.invalid", user().get("email"));
    assertEquals(
        0, count("SELECT count(*) FROM taska.email_change_challenges WHERE used_at IS NOT NULL"));
  }

  @Test
  void concurrentAccountsCannotClaimSameCanonicalEmail() {
    var a = start();
    var b =
        store
            .start(other, otherSession, "new@example.invalid", "", "127.0.0.2", UUID.randomUUID())
            .block(WAIT);
    String ac = prepared(a.getChallengeId(), PrivateDeliveryPurpose.CHANGE_EMAIL).getSecret(),
        bc = prepared(b.getChallengeId(), PrivateDeliveryPurpose.CHANGE_EMAIL).getSecret();
    var results =
        Flux.merge(
                store
                    .confirm(
                        user, session, UUID.fromString(a.getChallengeId()), ac, UUID.randomUUID())
                    .thenReturn("OK")
                    .onErrorResume(DomainException.class, e -> Mono.just(e.getMessage())),
                store
                    .confirm(
                        other,
                        otherSession,
                        UUID.fromString(b.getChallengeId()),
                        bc,
                        UUID.randomUUID())
                    .thenReturn("OK")
                    .onErrorResume(DomainException.class, e -> Mono.just(e.getMessage())))
            .collectList()
            .block(WAIT);
    assertEquals(Set.of("OK", "EMAIL_IN_USE"), Set.copyOf(results));
    assertEquals(
        1, count("SELECT count(*) FROM taska.users WHERE lower(email)='new@example.invalid'"));
  }

  @Test
  void sameKeyConcurrentConfirmHasOneEffect() {
    var c = start();
    String code = prepared(c.getChallengeId(), PrivateDeliveryPurpose.CHANGE_EMAIL).getSecret();
    UUID key = UUID.randomUUID();
    Mono.when(
            store.confirm(user, session, UUID.fromString(c.getChallengeId()), code, key),
            store.confirm(user, session, UUID.fromString(c.getChallengeId()), code, key))
        .block(WAIT);
    assertEquals(2, count("SELECT contact_version FROM taska.users WHERE id='" + user + "'"));
    assertEquals(1, count("SELECT count(*) FROM taska.outbox_events"));
  }

  @Test
  void successfulNewStartSupersedesAndReceiptDoesNotReissue() {
    UUID key = UUID.randomUUID();
    var first =
        store
            .start(user, session, "first@example.invalid", "Previous1!", "127.0.0.1", key)
            .block(WAIT);
    var second = start();
    assertFalse(prepared(first.getChallengeId(), PrivateDeliveryPurpose.CHANGE_EMAIL).getActive());
    assertEquals(
        first,
        store
            .start(user, session, "first@example.invalid", "Previous1!", "127.0.0.2", key)
            .block(WAIT));
    assertTrue(prepared(second.getChallengeId(), PrivateDeliveryPurpose.CHANGE_EMAIL).getActive());
    assertEquals(2, count("SELECT count(*) FROM taska.email_change_challenges"));
  }

  @Test
  void startRateLimitsAreDurable() {
    for (int i = 0; i < 5; i++)
      fails(
          "VALIDATION_FAILED",
          store.start(
              user, session, "new@example.invalid", "wrong", "127.0.0.1", UUID.randomUUID()));
    fails(
        "RATE_LIMITED",
        store.start(
            user, session, "new@example.invalid", "Previous1!", "127.0.0.1", UUID.randomUUID()));
    assertEquals(0, count("SELECT count(*) FROM taska.email_change_challenges"));
  }

  @Test
  void socialReauthAgesWhileWaitingForUserLockAndIsRejectedBeforeIssue() throws Exception {
    instant.updateAndGet(i -> i.plusSeconds(298));
    var held = new java.util.concurrent.CountDownLatch(1);
    var release = reactor.core.publisher.Sinks.<Void>one();
    var blocker =
        db.sql("SELECT id FROM taska.users WHERE id=:u FOR UPDATE")
            .bind("u", other)
            .fetch()
            .one()
            .doOnNext(ignored -> held.countDown())
            .then(release.asMono())
            .as(tx::transactional)
            .toFuture();
    java.util.concurrent.CompletableFuture<EmailChangeChallenge> pending = null;
    try {
      assertTrue(held.await(5, java.util.concurrent.TimeUnit.SECONDS));
      pending =
          store
              .start(
                  other, otherSession, "locked@example.invalid", "", "127.0.0.2", UUID.randomUUID())
              .toFuture();
      long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
      while (count(
              "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type='Lock' AND query LIKE"
                  + " '%session_created%'")
          == 0) {
        if (System.nanoTime() > deadline) fail("Email command never reached the account lock");
        Thread.sleep(10);
      }
      instant.updateAndGet(i -> i.plusSeconds(2));
      release.tryEmitEmpty();
      blocker.get(5, java.util.concurrent.TimeUnit.SECONDS);
      fails("REAUTHENTICATION_REQUIRED", Mono.fromFuture(pending));
      assertEquals(0, count("SELECT count(*) FROM taska.email_change_challenges"));
    } finally {
      release.tryEmitEmpty();
      if (pending != null && !pending.isDone()) pending.cancel(true);
    }
  }

  @Test
  void cleanupRetainsOldAddressThroughEntireSecurityDeliveryWindow() {
    var c = start();
    String code = prepared(c.getChallengeId(), PrivateDeliveryPurpose.CHANGE_EMAIL).getSecret();
    instant.updateAndGet(i -> i.plusSeconds(599));
    confirm(c, code, UUID.randomUUID());
    instant.updateAndGet(i -> i.plus(Duration.ofDays(7)).minusSeconds(1));
    store.cleanup().block(WAIT);
    assertTrue(
        prepared(c.getChallengeId(), PrivateDeliveryPurpose.EMAIL_CHANGE_SECURITY).getActive());
    assertEquals(1, count("SELECT count(*) FROM taska.email_change_challenges"));
    instant.set(Instant.parse(c.getExpiresAt()).plus(Duration.ofDays(8)).plusSeconds(1));
    store.cleanup().block(WAIT);
    assertEquals(0, count("SELECT count(*) FROM taska.email_change_challenges"));
    assertEquals(
        0, count("SELECT count(*) FROM taska.email_change_outbox WHERE secret_ref IS NOT NULL"));
  }

  @Test
  void overlongBcryptReauthIsAFieldValidationWithoutSupersedingPending() {
    var challenge = start();
    for (String candidate : List.of("x".repeat(73), "\u0416".repeat(37))) {
      var error =
          fails(
              "VALIDATION_FAILED",
              store.start(
                  user,
                  session,
                  "other@example.invalid",
                  candidate,
                  "127.0.0.4",
                  UUID.randomUUID()));
      assertEquals("currentPassword", error.getDetails().get("field"));
      assertTrue(
          prepared(challenge.getChallengeId(), PrivateDeliveryPurpose.CHANGE_EMAIL).getActive());
      assertEquals(user + "@example.invalid", user().get("email"));
    }
  }

  AdminEmailStore adminStore() {
    return new AdminEmailStore(db, tx, store, clock);
  }

  AdminEmailStore.Authority operator() {
    return new AdminEmailStore.Authority("service:taska-operator", null, null);
  }

  void makeAdmin() {
    sql("UPDATE taska.users SET global_role='GLOBAL_ADMIN' WHERE id='" + user + "'");
  }

  EmailChangeChallenge enroll(String destination, UUID key) {
    return adminStore()
        .start(operator(), user, destination, "CASE-481 verified operator", key)
        .block(WAIT);
  }

  @Test
  void operatorEnrollmentConfirmsSameAddressAndRevokesSessionsOnce() {
    makeAdmin();
    var before = user();
    UUID startKey = UUID.randomUUID();
    var c = enroll(user + "@example.invalid", startKey);
    assertEquals("ADMIN_EMAIL_ENROLLMENT", c.getPurpose());
    assertEquals(c, enroll(user + "@example.invalid", startKey));
    var proof = prepared(c.getChallengeId(), PrivateDeliveryPurpose.ADMIN_EMAIL_ENROLLMENT);
    assertTrue(proof.getActive());
    assertEquals(user + "@example.invalid", proof.getEmail());
    assertFalse(
        store
            .prepare(
                PreparePrivateDeliveryRequest.newBuilder()
                    .setIdentityId(c.getChallengeId())
                    .setSecretRef(c.getChallengeId())
                    .setEventId(UUID.randomUUID().toString())
                    .setPurpose(PrivateDeliveryPurpose.CHANGE_EMAIL)
                    .build())
            .block(WAIT)
            .getActive());
    UUID key = UUID.randomUUID();
    var admin = adminStore();
    admin
        .confirm(operator(), user, UUID.fromString(c.getChallengeId()), proof.getSecret(), key)
        .block(WAIT);
    admin
        .confirm(operator(), user, UUID.fromString(c.getChallengeId()), proof.getSecret(), key)
        .block(WAIT);
    assertNotNull(user().get("email_verified_at"));
    assertEquals(
        ((Number) before.get("auth_version")).longValue() + 1,
        ((Number) user().get("auth_version")).longValue());
    assertEquals(1, count("SELECT count(*) FROM taska.web_sessions WHERE state='ACTIVE'"));
    assertEquals(2, count("SELECT count(*) FROM taska.admin_email_audit"));
    assertFalse(
        prepared(c.getChallengeId(), PrivateDeliveryPurpose.ADMIN_EMAIL_ENROLLMENT).getActive());
    fails(
        "RESOURCE_NOT_FOUND",
        admin.confirm(
            operator(),
            user,
            UUID.fromString(c.getChallengeId()),
            proof.getSecret(),
            UUID.randomUUID()));
    String audit =
        db.sql("SELECT string_agg(reason||initiator||result,',') FROM taska.admin_email_audit")
            .map((r, m) -> r.get(0, String.class))
            .one()
            .block(WAIT);
    assertFalse(audit.contains(proof.getSecret()));
    assertFalse(audit.contains("@"));
  }

  @Test
  void operatorRecoveryChangesAddressAndInvalidatesEarlierCodes() {
    makeAdmin();
    var first = enroll("first@example.invalid", UUID.randomUUID());
    String oldCode =
        prepared(first.getChallengeId(), PrivateDeliveryPurpose.ADMIN_EMAIL_ENROLLMENT).getSecret();
    var next = enroll("recovered@example.invalid", UUID.randomUUID());
    assertFalse(
        prepared(first.getChallengeId(), PrivateDeliveryPurpose.ADMIN_EMAIL_ENROLLMENT)
            .getActive());
    fails(
        "RESOURCE_NOT_FOUND",
        adminStore()
            .confirm(
                operator(),
                user,
                UUID.fromString(first.getChallengeId()),
                oldCode,
                UUID.randomUUID()));
    String code =
        prepared(next.getChallengeId(), PrivateDeliveryPurpose.ADMIN_EMAIL_ENROLLMENT).getSecret();
    fails(
        "OPERATOR_REQUIRED",
        store.confirm(
            user, session, UUID.fromString(next.getChallengeId()), code, UUID.randomUUID()));
    adminStore()
        .confirm(operator(), user, UUID.fromString(next.getChallengeId()), code, UUID.randomUUID())
        .block(WAIT);
    assertEquals("recovered@example.invalid", user().get("email"));
    assertNotNull(user().get("email_verified_at"));
  }

  @Test
  void enrollmentWrongCodesCommitAndSameKeyDoesNotBurnAttempts() {
    makeAdmin();
    var c = enroll("recovered@example.invalid", UUID.randomUUID());
    String code =
        prepared(c.getChallengeId(), PrivateDeliveryPurpose.ADMIN_EMAIL_ENROLLMENT).getSecret();
    String wrong = code.equals("00000000") ? "11111111" : "00000000";
    UUID key = UUID.randomUUID(), id = UUID.fromString(c.getChallengeId());
    fails("VALIDATION_FAILED", adminStore().confirm(operator(), user, id, wrong, key));
    fails("VALIDATION_FAILED", adminStore().confirm(operator(), user, id, wrong, key));
    assertEquals(1, count("SELECT attempts FROM taska.email_change_challenges"));
    for (int i = 1; i < 5; i++)
      fails(
          "VALIDATION_FAILED",
          adminStore().confirm(operator(), user, id, wrong, UUID.randomUUID()));
    fails(
        "CONFIRMATION_EXPIRED",
        adminStore().confirm(operator(), user, id, code, UUID.randomUUID()));
    assertNull(user().get("email_verified_at"));
    assertEquals(user + "@example.invalid", user().get("email"));
  }

  @Test
  void enrollmentRejectsUserTargetsExpiredCodesAndOccupiedAddresses() {
    fails(
        "RESOURCE_NOT_FOUND",
        adminStore().start(operator(), user, "new@example.invalid", "CASE-481", UUID.randomUUID()));
    makeAdmin();
    fails(
        "EMAIL_IN_USE",
        adminStore()
            .start(operator(), user, other + "@example.invalid", "CASE-481", UUID.randomUUID()));
    var c = enroll("recovered@example.invalid", UUID.randomUUID());
    String code =
        prepared(c.getChallengeId(), PrivateDeliveryPurpose.ADMIN_EMAIL_ENROLLMENT).getSecret();
    instant.updateAndGet(i -> i.plusSeconds(600));
    fails(
        "CONFIRMATION_EXPIRED",
        adminStore()
            .confirm(
                operator(), user, UUID.fromString(c.getChallengeId()), code, UUID.randomUUID()));
    assertNull(user().get("email_verified_at"));
  }

  @Test
  void onlyOtherCurrentMfaAdminCanRecoverAndRoleRevocationFencesConfirm() {
    makeAdmin();
    var a = new AdminEmailStore.Authority("user:" + other, other, otherSession);
    fails(
        "OPERATOR_REQUIRED",
        adminStore().start(a, user, "new@example.invalid", "CASE-481", UUID.randomUUID()));
    sql(
        "UPDATE taska.users SET global_role='GLOBAL_ADMIN',email_verified_at=now() WHERE id='"
            + other
            + "'");
    fails(
        "OPERATOR_REQUIRED",
        adminStore().start(a, user, "new@example.invalid", "CASE-481", UUID.randomUUID()));
    sql(
        "UPDATE taska.web_sessions SET assurance='ADMIN_EMAIL_MFA' WHERE id='"
            + otherSession
            + "'");
    var c =
        adminStore()
            .start(a, user, "new@example.invalid", "CASE-481", UUID.randomUUID())
            .block(WAIT);
    String code =
        prepared(c.getChallengeId(), PrivateDeliveryPurpose.ADMIN_EMAIL_ENROLLMENT).getSecret();
    fails(
        "RESOURCE_NOT_FOUND",
        adminStore()
            .confirm(
                operator(), user, UUID.fromString(c.getChallengeId()), code, UUID.randomUUID()));
    sql("UPDATE taska.users SET global_role='USER' WHERE id='" + other + "'");
    fails(
        "OPERATOR_REQUIRED",
        adminStore()
            .confirm(a, user, UUID.fromString(c.getChallengeId()), code, UUID.randomUUID()));
    assertEquals(user + "@example.invalid", user().get("email"));
  }

  @Test
  void concurrentEnrollmentConfirmRevokesGrantsAndOldMfaWithOneEffect() {
    makeAdmin();
    var c = enroll("new@example.invalid", UUID.randomUUID());
    UUID id = UUID.fromString(c.getChallengeId()),
        key = UUID.randomUUID(),
        grant = UUID.randomUUID();
    String code =
        prepared(c.getChallengeId(), PrivateDeliveryPurpose.ADMIN_EMAIL_ENROLLMENT).getSecret();
    sql(
        "INSERT INTO"
            + " taska.integration_grants(id,user_id,kind,scope_type,tenant_id,access_level,permissions,version,created_at)"
            + " VALUES('"
            + grant
            + "','"
            + user
            + "','USER','ONE_TENANT','"
            + UUID.randomUUID()
            + "','READ','{}',1,now())");
    sql(
        "INSERT INTO"
            + " taska.confirmation_challenges(id,user_id,purpose,channel,target_version,contact_version,attempt_id,code_hash,secret_ref,event_id,max_attempts,last_sent_at,issued_at,expires_at)"
            + " VALUES('"
            + UUID.randomUUID()
            + "','"
            + user
            + "','ADMIN_LOGIN','EMAIL',1,1,'"
            + UUID.randomUUID()
            + "',decode('00','hex'),'"
            + UUID.randomUUID()
            + "','"
            + UUID.randomUUID()
            + "',5,now(),now(),now()+interval '10 minutes')");
    Mono.when(
            adminStore().confirm(operator(), user, id, code, key),
            adminStore().confirm(operator(), user, id, code, key))
        .block(WAIT);
    assertEquals(
        1, count("SELECT count(*) FROM taska.admin_email_audit WHERE operation='CONFIRM'"));
    assertEquals(
        1,
        count(
            "SELECT count(*) FROM taska.integration_grants WHERE revoked_at IS NOT NULL AND"
                + " version=2"));
    assertEquals(
        0, count("SELECT count(*) FROM taska.confirmation_challenges WHERE consumed_at IS NULL"));
    assertEquals(2, ((Number) user().get("auth_version")).longValue());
  }
}
