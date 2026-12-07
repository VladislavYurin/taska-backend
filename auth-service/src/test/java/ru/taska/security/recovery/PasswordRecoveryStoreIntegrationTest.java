package ru.taska.security.recovery;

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
import ru.taska.config.props.PasswordPolicyProperties;
import ru.taska.exception.DomainException;
import ru.taska.security.PasswordHashServiceImpl;
import ru.taska.security.session.WebSessionStore;
import ru.taska.util.PasswordValidator;

@Testcontainers
@Timeout(90)
class PasswordRecoveryStoreIntegrationTest {
  @Container static final PostgreSQLContainer<?> PG = new PostgreSQLContainer<>("postgres:16");
  static DatabaseClient db;
  static TransactionalOperator tx;
  static final Duration WAIT = Duration.ofSeconds(15);
  final UUID user = UUID.randomUUID(),
      other = UUID.randomUUID(),
      a = UUID.randomUUID(),
      b = UUID.randomUUID();
  final BCryptPasswordEncoder bcrypt = new BCryptPasswordEncoder(4);
  final AtomicReference<Instant> instant =
      new AtomicReference<>(Instant.parse("2026-12-07T10:00:00Z"));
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
  final String keys = "k1:" + Base64.getEncoder().encodeToString(new byte[32]);
  RecoverySecrets secrets;
  PasswordRecoveryStore store;
  WebSessionStore sessions;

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
    sql("TRUNCATE taska.users,taska.signup_rate_limits,taska.password_recovery_receipts CASCADE");
    for (UUID id : List.of(user, other))
      db.sql(
              "INSERT INTO taska.users(id,email,display_name,status,global_role)"
                  + " VALUES(:id,:email,'Recovery','ACTIVE','USER')")
          .bind("id", id)
          .bind("email", id + "@example.invalid")
          .fetch()
          .rowsUpdated()
          .block(WAIT);
    db.sql(
            "INSERT INTO taska.credentials(user_id,credential_type,secret_hash,algo)"
                + " VALUES(:u,'PASSWORD',:hash,'BCRYPT')")
        .bind("u", user)
        .bind("hash", bcrypt.encode("Previous1!"))
        .fetch()
        .rowsUpdated()
        .block(WAIT);
    secrets = new RecoverySecrets(keys, "k1", "https://taska.ozero.dev/reset-password");
    store = create(secrets);
    sessions =
        new WebSessionStore(
            db,
            tx,
            clock,
            new java.security.SecureRandom(),
            Duration.ofHours(8),
            (t, u) -> Mono.just(1L),
            new byte[32]);
  }

  PasswordRecoveryStore create(RecoverySecrets keys) {
    return new PasswordRecoveryStore(
        db,
        tx,
        keys,
        new PasswordValidator(new PasswordPolicyProperties(8, 128, true, true, true)),
        new PasswordHashServiceImpl(
            bcrypt,
            org.springframework.security.crypto.argon2.Argon2PasswordEncoder
                .defaultsForSpringSecurity_v5_8()),
        clock);
  }

  void sql(String value) {
    db.sql(value).fetch().rowsUpdated().block(WAIT);
  }

  long count(String query) {
    return db.sql(query).map((r, m) -> ((Number) r.get(0)).longValue()).one().block(WAIT);
  }

  String hash(UUID id) {
    return db.sql(
            "SELECT secret_hash FROM taska.credentials WHERE user_id=:u AND"
                + " credential_type='PASSWORD'")
        .bind("u", id)
        .map((r, m) -> r.get(0, String.class))
        .one()
        .block(WAIT);
  }

  record Delivery(UUID id, UUID event, String proof) {}

  Delivery request(UUID id) {
    store.request(id + "@example.invalid", "127.0.0.1", UUID.randomUUID()).block(WAIT);
    var row =
        db.sql(
                "SELECT t.id,o.id AS event FROM taska.password_recovery_tokens t JOIN"
                    + " taska.password_recovery_outbox o ON o.secret_ref=t.id WHERE t.user_id=:u"
                    + " ORDER BY t.created_at DESC,t.id LIMIT 1")
            .bind("u", id)
            .fetch()
            .one()
            .block(WAIT);
    UUID ref = (UUID) row.get("id"), event = (UUID) row.get("event");
    var prepared =
        store
            .prepare(
                PreparePrivateDeliveryRequest.newBuilder()
                    .setDeliveryId(UUID.randomUUID().toString())
                    .setEventId(event.toString())
                    .setIdentityId(ref.toString())
                    .setSecretRef(ref.toString())
                    .setPurpose(PrivateDeliveryPurpose.ACCOUNT_RECOVERY)
                    .build())
            .block(WAIT);
    assertTrue(prepared.getActive());
    assertTrue(prepared.getActionUrl().startsWith("https://taska.ozero.dev/reset-password?token="));
    return new Delivery(ref, event, prepared.getSecret());
  }

  void rejected(String code, Mono<?> action) {
    var e = assertThrows(DomainException.class, () -> action.block(WAIT));
    assertEquals(code, e.getDetails().get("code"));
  }

  @Test
  void atomicResetAcrossCompaniesKeepsOtherIdentityAndSupportsLostResponse() {
    var global = sessions.openGlobal(user, "PASSWORD").block(WAIT);
    var sa = sessions.openTenant(user, global.webSessionId(), a).block(WAIT);
    var sb = sessions.openTenant(user, global.webSessionId(), b).block(WAIT);
    var otherSession = sessions.openGlobal(other, "SOCIAL").block(WAIT);
    var delivery = request(user);
    UUID key = UUID.randomUUID();
    store.complete(delivery.proof(), "Replacement2!", key, "127.0.0.1").block(WAIT);
    assertTrue(bcrypt.matches("Replacement2!", hash(user)));
    assertFalse(bcrypt.matches("Previous1!", hash(user)));
    assertEquals(2, count("SELECT auth_version FROM taska.users WHERE id='" + user + "'"));
    assertEquals(1, count("SELECT profile_version FROM taska.users WHERE id='" + user + "'"));
    assertEquals(
        0,
        count(
            "SELECT count(*) FROM taska.refresh_tokens WHERE user_id='"
                + user
                + "' AND revoked_at IS NULL"));
    assertEquals(
        1,
        count(
            "SELECT count(*) FROM taska.web_sessions WHERE user_id='"
                + other
                + "' AND state='ACTIVE'"));
    assertEquals(
        1,
        count("SELECT count(*) FROM taska.password_recovery_outbox WHERE kind='PASSWORD_CHANGED'"));
    assertThrows(
        DomainException.class,
        () -> sessions.rotate(sa.refreshToken(), UUID.randomUUID()).block(WAIT));
    assertThrows(
        DomainException.class,
        () -> sessions.rotate(sb.refreshToken(), UUID.randomUUID()).block(WAIT));
    assertNotNull(sessions.rotate(otherSession.refreshToken(), UUID.randomUUID()).block(WAIT));
    // A PASSWORD proof captured before reset cannot open generation two.
    assertThrows(
        DomainException.class,
        () -> sessions.openGlobal(user, "PASSWORD", UUID.randomUUID(), 1L).block(WAIT));
    store.complete(delivery.proof(), "Replacement2!", key, "127.0.0.1").block(WAIT);
    assertEquals(2, count("SELECT auth_version FROM taska.users WHERE id='" + user + "'"));
    rejected(
        "IDEMPOTENCY_CONFLICT", store.complete(delivery.proof(), "Different3!", key, "127.0.0.1"));
    rejected(
        "CONFIRMATION_EXPIRED",
        store.complete(delivery.proof(), "Replacement2!", UUID.randomUUID(), "127.0.0.1"));
    var envelope =
        db.sql(
                "SELECT event_json FROM taska.password_recovery_outbox WHERE"
                    + " kind='PASSWORD_CHANGED'")
            .map((r, m) -> r.get(0, String.class))
            .one()
            .block(WAIT);
    assertFalse(envelope.contains(delivery.proof()));
    assertFalse(envelope.contains("Replacement2!"));
    var event =
        tools.jackson.databind.json.JsonMapper.builder()
            .build()
            .readValue(envelope, ru.taska.event.TaskaEvent.class);
    assertEquals(
        "UserPasswordChanged", ru.taska.event.TaskaEventContract.requireValid(event).eventType());
  }

  @Test
  void providerOnlyIdentitySetsFirstPasswordAndClearsTemporaryLock() {
    assertFalse(store.passwordSet(other).block(WAIT));
    sql(
        "UPDATE taska.users SET status='LOCKED',locked_until=now()+interval '1 hour' WHERE id='"
            + other
            + "'");
    var proof = request(other);
    store.complete(proof.proof(), "FirstPass1!", UUID.randomUUID(), "127.0.0.1").block(WAIT);
    assertTrue(store.passwordSet(other).block(WAIT));
    assertTrue(bcrypt.matches("FirstPass1!", hash(other)));
    assertEquals(
        1,
        count(
            "SELECT count(*) FROM taska.users WHERE id='"
                + other
                + "' AND status='ACTIVE' AND locked_until IS NULL"));
  }

  @Test
  void invalidExpiredForeignPurposeAndPolicyFailuresPreservePassword() {
    String previous = hash(user);
    var delivery = request(user);
    rejected(
        "CONFIRMATION_EXPIRED",
        store.complete("legacy-invitation-token", "NewPass2!", UUID.randomUUID(), "127.0.0.1"));
    assertThrows(
        DomainException.class,
        () -> store.complete(delivery.proof(), "weak", UUID.randomUUID(), "127.0.0.1").block(WAIT));
    instant.set(instant.get().plus(Duration.ofMinutes(31)));
    rejected(
        "CONFIRMATION_EXPIRED",
        store.complete(delivery.proof(), "NewPass2!", UUID.randomUUID(), "127.0.0.1"));
    assertEquals(previous, hash(user));
    assertEquals(
        0,
        count("SELECT count(*) FROM taska.password_recovery_outbox WHERE kind='PASSWORD_CHANGED'"));
  }

  @Test
  void parallelConsumeAndReplayHaveOneCredentialTransition() {
    var d = request(user);
    UUID key = UUID.randomUUID();
    var results =
        Flux.merge(
                store
                    .complete(d.proof(), "Parallel1!", key, "127.0.0.1")
                    .thenReturn("OK")
                    .subscribeOn(reactor.core.scheduler.Schedulers.parallel()),
                store
                    .complete(d.proof(), "Parallel1!", key, "127.0.0.1")
                    .thenReturn("OK")
                    .subscribeOn(reactor.core.scheduler.Schedulers.parallel()))
            .collectList()
            .block(WAIT);
    assertEquals(List.of("OK", "OK"), results);
    assertEquals(2, count("SELECT auth_version FROM taska.users WHERE id='" + user + "'"));
    assertEquals(
        1,
        count("SELECT count(*) FROM taska.password_recovery_outbox WHERE kind='PASSWORD_CHANGED'"));
  }

  @Test
  void competingKeysConsumeOnlyOnce() {
    var d = request(user);
    var attempts =
        Flux.merge(
                store
                    .complete(d.proof(), "Parallel1!", UUID.randomUUID(), "127.0.0.1")
                    .thenReturn(true)
                    .onErrorReturn(false)
                    .subscribeOn(reactor.core.scheduler.Schedulers.parallel()),
                store
                    .complete(d.proof(), "Parallel2!", UUID.randomUUID(), "127.0.0.1")
                    .thenReturn(true)
                    .onErrorReturn(false)
                    .subscribeOn(reactor.core.scheduler.Schedulers.parallel()))
            .collectList()
            .block(WAIT);
    assertEquals(1, attempts.stream().filter(Boolean::booleanValue).count());
    assertEquals(
        1,
        count("SELECT count(*) FROM taska.password_recovery_outbox WHERE kind='PASSWORD_CHANGED'"));
  }

  @Test
  void requestReceiptsUnknownAccountsAndIndependentRateAdmission() {
    UUID key = UUID.randomUUID();
    String email = user + "@example.invalid";
    store.request(email, "127.0.0.1", key).block(WAIT);
    store.request(email, "127.0.0.1", key).block(WAIT);
    assertEquals(1, count("SELECT count(*) FROM taska.password_recovery_tokens"));
    rejected("IDEMPOTENCY_CONFLICT", store.request("absent@example.invalid", "127.0.0.1", key));
    for (int i = 0; i < 9; i++)
      store.request("absent" + i + "@example.invalid", "127.0.0.1", UUID.randomUUID()).block(WAIT);
    rejected(
        "RATE_LIMITED", store.request("unknown@example.invalid", "127.0.0.1", UUID.randomUUID()));
    assertEquals(1, count("SELECT count(*) FROM taska.password_recovery_tokens"));
  }

  @Test
  void sourceContactAndVersionRevocationPreventsLateDelivery() {
    var d = request(user);
    sql("UPDATE taska.users SET email='changed@example.invalid' WHERE id='" + user + "'");
    var q =
        PreparePrivateDeliveryRequest.newBuilder()
            .setDeliveryId(UUID.randomUUID().toString())
            .setEventId(d.event().toString())
            .setIdentityId(d.id().toString())
            .setSecretRef(d.id().toString())
            .setPurpose(PrivateDeliveryPurpose.ACCOUNT_RECOVERY)
            .build();
    assertFalse(store.prepare(q).block(WAIT).getActive());
    rejected(
        "CONFIRMATION_EXPIRED",
        store.complete(d.proof(), "NewPass2!", UUID.randomUUID(), "127.0.0.1"));
  }

  @Test
  void retainedKeySupportsCompletedReplayAfterRotation() {
    var d = request(user);
    UUID key = UUID.randomUUID();
    store.complete(d.proof(), "NewPass2!", key, "127.0.0.1").block(WAIT);
    byte[] rotated = new byte[32];
    Arrays.fill(rotated, (byte) 1);
    var next =
        create(
            new RecoverySecrets(
                keys + ",k2:" + Base64.getEncoder().encodeToString(rotated),
                "k2",
                "https://taska.ozero.dev/reset-password"));
    next.complete(d.proof(), "NewPass2!", key, "127.0.0.1").block(WAIT);
    assertEquals(2, count("SELECT auth_version FROM taska.users WHERE id='" + user + "'"));
  }

  @Test
  void resetRacingWithRotationLeavesNoLiveSuccessorOrDeadlock() {
    var global = sessions.openGlobal(user, "PASSWORD").block(WAIT);
    var tenant = sessions.openTenant(user, global.webSessionId(), a).block(WAIT);
    var d = request(user);
    var result =
        Flux.merge(
                store
                    .complete(d.proof(), "Concurrent1!", UUID.randomUUID(), "127.0.0.1")
                    .thenReturn("RESET")
                    .subscribeOn(reactor.core.scheduler.Schedulers.parallel()),
                sessions
                    .rotate(tenant.refreshToken(), UUID.randomUUID())
                    .map(WebSessionStore.Issued::refreshToken)
                    .onErrorReturn("REJECTED")
                    .subscribeOn(reactor.core.scheduler.Schedulers.parallel()))
            .collectList()
            .block(WAIT);
    assertTrue(result.contains("RESET"));
    assertEquals(
        0,
        count(
            "SELECT count(*) FROM taska.refresh_tokens WHERE user_id='"
                + user
                + "' AND revoked_at IS NULL"));
    assertEquals(
        0,
        count(
            "SELECT count(*) FROM taska.web_sessions WHERE user_id='"
                + user
                + "' AND state='ACTIVE'"));
    assertEquals(2, count("SELECT auth_version FROM taska.users WHERE id='" + user + "'"));
  }

  @Test
  void technicalRetentionKeepsLiveProofAndReceiptUntilTheirTtl() {
    var d = request(user);
    UUID key = UUID.randomUUID();
    store.cleanup().block(WAIT);
    store.complete(d.proof(), "Retention1!", key, "127.0.0.1").block(WAIT);
    instant.set(instant.get().plus(Duration.ofHours(23)));
    store.cleanup().block(WAIT);
    store.complete(d.proof(), "Retention1!", key, "127.0.0.1").block(WAIT);
    instant.set(instant.get().plus(Duration.ofHours(2)));
    store.cleanup().block(WAIT);
    assertEquals(0, count("SELECT count(*) FROM taska.password_recovery_receipts"));
    assertEquals(0, count("SELECT count(*) FROM taska.password_recovery_tokens"));
    rejected("CONFIRMATION_EXPIRED", store.complete(d.proof(), "Retention1!", key, "127.0.0.1"));
  }

  @Test
  void completeAdmissionLimitsInvalidProofsWithoutChangingCredentials() {
    String previous = hash(user);
    for (int i = 0; i < 30; i++)
      rejected(
          "CONFIRMATION_EXPIRED",
          store.complete("invalid-proof", "Candidate1!", UUID.randomUUID(), "192.0.2.1"));
    rejected(
        "RATE_LIMITED",
        store.complete("invalid-proof", "Candidate1!", UUID.randomUUID(), "192.0.2.1"));
    assertEquals(previous, hash(user));
    assertEquals(0, count("SELECT count(*) FROM taska.password_recovery_outbox"));
  }

  @Test
  void passwordRecoveryCannotIssueFullAdminSessionOrBypassMfa() {
    sql("UPDATE taska.users SET global_role='GLOBAL_ADMIN' WHERE id='" + user + "'");
    var d = request(user);
    store.complete(d.proof(), "AdminReset1!", UUID.randomUUID(), "127.0.0.1").block(WAIT);
    assertTrue(bcrypt.matches("AdminReset1!", hash(user)));
    var failure =
        assertThrows(
            DomainException.class,
            () -> sessions.openGlobal(user, "PASSWORD", UUID.randomUUID(), 2L).block(WAIT));
    assertEquals("MFA_REQUIRED", failure.getDetails().get("code"));
    assertEquals(0, count("SELECT count(*) FROM taska.web_sessions WHERE user_id='" + user + "'"));
  }

  @Test
  void existingArgonPasswordIsNotDowngradedByRecovery() {
    var argon =
        org.springframework.security.crypto.argon2.Argon2PasswordEncoder
            .defaultsForSpringSecurity_v5_8();
    db.sql(
            "UPDATE taska.credentials SET algo='ARGON2',secret_hash=:hash WHERE user_id=:user AND"
                + " credential_type='PASSWORD'")
        .bind("hash", argon.encode("Previous1!"))
        .bind("user", user)
        .fetch()
        .rowsUpdated()
        .block(WAIT);
    var d = request(user);
    store.complete(d.proof(), "PreservedKdf1!", UUID.randomUUID(), "127.0.0.1").block(WAIT);
    String current =
        db.sql(
                "SELECT algo FROM taska.credentials WHERE user_id=:user AND"
                    + " credential_type='PASSWORD'")
            .bind("user", user)
            .map((row, metadata) -> row.get(0, String.class))
            .one()
            .block(WAIT);
    assertEquals("ARGON2", current);
    assertTrue(argon.matches("PreservedKdf1!", hash(user)));
  }

  @Test
  void staggeredSameKeyCompletionsAllReplayOneCommittedResult() {
    var delivery = request(user);
    UUID key = UUID.randomUUID();
    var requests = new java.util.ArrayList<Mono<String>>();
    for (int i = 0; i < 24; i++)
      requests.add(
          store
              .complete(delivery.proof(), "Staggered1!", key, "192.0.2.2")
              .thenReturn("OK")
              .delaySubscription(Duration.ofMillis(i * 2L))
              .subscribeOn(reactor.core.scheduler.Schedulers.parallel()));
    var results = Flux.merge(requests).collectList().block(WAIT);
    assertEquals(24, results.size());
    assertTrue(results.stream().allMatch("OK"::equals));
    assertEquals(2, count("SELECT auth_version FROM taska.users WHERE id='" + user + "'"));
    assertEquals(2, count("SELECT password_version FROM taska.users WHERE id='" + user + "'"));
    assertEquals(
        1,
        count("SELECT count(*) FROM taska.password_recovery_outbox WHERE kind='PASSWORD_CHANGED'"));
  }

  @Test
  void invalidAndBlockedProofsDoNotHashPasswordOrClearAdministrativeBlock() {
    var delivery = request(user);
    String previous = hash(user);
    var hashes = org.mockito.Mockito.mock(ru.taska.security.PasswordHashService.class);
    var guarded =
        new PasswordRecoveryStore(
            db,
            tx,
            secrets,
            new PasswordValidator(new PasswordPolicyProperties(8, 128, true, true, true)),
            hashes,
            clock);
    String unknown = "pr1." + UUID.randomUUID() + "." + "A".repeat(43);
    rejected(
        "CONFIRMATION_EXPIRED",
        guarded.complete(unknown, "Candidate1!", UUID.randomUUID(), "192.0.2.3"));
    // Status alone must fence the proof, even for an administrative writer without generation bump.
    sql("UPDATE taska.users SET status='BLOCKED' WHERE id='" + user + "'");
    rejected(
        "CONFIRMATION_EXPIRED",
        guarded.complete(delivery.proof(), "Candidate1!", UUID.randomUUID(), "192.0.2.3"));
    guarded.request(user + "@example.invalid", "192.0.2.3", UUID.randomUUID()).block(WAIT);
    org.mockito.Mockito.verifyNoInteractions(hashes);
    assertEquals(previous, hash(user));
    assertEquals(
        1,
        count(
            "SELECT count(*) FROM taska.users WHERE id='"
                + user
                + "' AND status='BLOCKED' AND password_version=1"));
    assertEquals(1, count("SELECT count(*) FROM taska.password_recovery_tokens"));
    assertEquals(
        0,
        count("SELECT count(*) FROM taska.password_recovery_outbox WHERE kind='PASSWORD_CHANGED'"));
  }
}
