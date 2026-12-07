package ru.taska.security.recovery;

import java.time.*;
import java.time.temporal.ChronoUnit;
import java.util.*;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;
import ru.taska.entity.HashingAlgorithm;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.security.PasswordHashService;
import ru.taska.util.PasswordValidator;

/** Global identity proof. Callers must authenticate the gateway/service boundary separately. */
public final class PasswordRecoveryStore {
  private static final Duration TOKEN_TTL = Duration.ofMinutes(30),
      RECEIPT_TTL = Duration.ofHours(24);
  private final DatabaseClient db;
  private final TransactionalOperator tx;
  private final RecoverySecrets secrets;
  private final PasswordValidator validator;
  private final PasswordHashService passwords;
  private final Clock clock;

  public PasswordRecoveryStore(
      DatabaseClient db,
      TransactionalOperator tx,
      RecoverySecrets secrets,
      PasswordValidator validator,
      PasswordHashService passwords,
      Clock clock) {
    this.db = db;
    this.tx = tx;
    this.secrets = secrets;
    this.validator = validator;
    this.passwords = passwords;
    this.clock = clock;
  }

  static DomainException invalid() {
    return error(DomainStatus.FAILED_PRECONDITION, "CONFIRMATION_EXPIRED");
  }

  static DomainException error(DomainStatus status, String code) {
    return new DomainException(status, code, Map.of("code", code));
  }

  static OffsetDateTime time(Instant instant) {
    return instant.atOffset(ZoneOffset.UTC);
  }

  static Instant instant(Map<String, Object> row, String name) {
    return ((OffsetDateTime) row.get(name)).toInstant();
  }

  static long number(Map<String, Object> row, String name) {
    return ((Number) row.get(name)).longValue();
  }

  private Instant now() {
    return clock.instant().truncatedTo(ChronoUnit.MICROS);
  }

  private Mono<Void> keyLock(UUID key) {
    return db.sql("SELECT pg_advisory_xact_lock(hashtextextended(:key,327))")
        .bind("key", key.toString())
        .fetch()
        .all()
        .then();
  }

  private String receiptHash(String kid, String operation, String subject, String body) {
    return secrets.mac(kid, "RECEIPT\n" + operation + "\n" + subject + "\n" + body);
  }

  private Mono<Boolean> replay(
      UUID key, String operation, String subject, String body, Instant now) {
    return db.sql(
            "SELECT * FROM taska.password_recovery_receipts WHERE id=:key AND expires_at>:now")
        .bind("key", key)
        .bind("now", time(now))
        .fetch()
        .one()
        .map(
            row -> {
              String kid = (String) row.get("key_id");
              if (!operation.equals(row.get("operation"))
                  || !secrets.mac(kid, "SUBJECT\n" + subject).equals(row.get("subject_hash"))
                  || !receiptHash(kid, operation, subject, body).equals(row.get("body_hash")))
                throw error(DomainStatus.ALREADY_EXISTS, "IDEMPOTENCY_CONFLICT");
              return true;
            })
        .defaultIfEmpty(false);
  }

  private Mono<Void> receipt(UUID key, String operation, String subject, String body, Instant now) {
    String kid = secrets.activeId();
    return db.sql(
            "INSERT INTO"
                + " taska.password_recovery_receipts(id,key_id,operation,subject_hash,body_hash,expires_at)"
                + " VALUES(:key,:kid,:op,:subject,:body,:expires) ON CONFLICT(id) DO UPDATE SET"
                + " key_id=excluded.key_id,operation=excluded.operation,subject_hash=excluded.subject_hash,"
                + " body_hash=excluded.body_hash,expires_at=excluded.expires_at WHERE"
                + " taska.password_recovery_receipts.expires_at<=:now")
        .bind("key", key)
        .bind("kid", kid)
        .bind("op", operation)
        .bind("subject", secrets.mac(kid, "SUBJECT\n" + subject))
        .bind("body", receiptHash(kid, operation, subject, body))
        .bind("expires", time(now.plus(RECEIPT_TTL)))
        .bind("now", time(now))
        .fetch()
        .rowsUpdated()
        .then();
  }

  private Mono<Boolean> bucket(String kind, String value, int limit, Duration window, Instant now) {
    String key = "recovery:" + kind + ":" + secrets.digest("RATE_" + kind, value);
    return db.sql(
            "INSERT INTO taska.signup_rate_limits(bucket,started_at,attempts) VALUES(:key,:now,1)"
                + " ON CONFLICT(bucket) DO UPDATE SET attempts=CASE WHEN"
                + " taska.signup_rate_limits.started_at<=:cutoff THEN 1 ELSE"
                + " least(taska.signup_rate_limits.attempts+1,1000000) END, started_at=CASE WHEN"
                + " taska.signup_rate_limits.started_at<=:cutoff THEN :now ELSE"
                + " taska.signup_rate_limits.started_at END RETURNING attempts")
        .bind("key", key)
        .bind("now", time(now))
        .bind("cutoff", time(now.minus(window)))
        .map((r, m) -> r.get("attempts", Integer.class) <= limit)
        .one();
  }

  public Mono<Void> request(String rawEmail, String ip, UUID key) {
    return Mono.defer(
        () -> {
          secrets.require();
          String email = canonicalEmail(rawEmail);
          if (ip == null || ip.isBlank() || ip.length() > 128 || key == null)
            return Mono.error(error(DomainStatus.INVALID_ARGUMENT, "VALIDATION_FAILED"));
          Instant now = now();
          // IP admission commits even when rejected. Email suppression is deliberately
          // indistinguishable.
          return keyLock(key)
              .then(replay(key, "START", email, "", now))
              .flatMap(
                  done -> {
                    if (done) return Mono.just(true);
                    return bucket("ip", ip, 10, Duration.ofMinutes(1), now)
                        .flatMap(
                            admitted -> {
                              if (!admitted) return Mono.just(false);
                              return bucket("email", email, 3, Duration.ofHours(1), now)
                                  .flatMap(
                                      send ->
                                          (send ? issue(email, now) : Mono.<Void>empty())
                                              .then(receipt(key, "START", email, "", now)))
                                  .thenReturn(true);
                            });
                  })
              .as(tx::transactional)
              .flatMap(
                  ok ->
                      ok
                          ? Mono.empty()
                          : Mono.error(error(DomainStatus.RESOURCE_EXHAUSTED, "RATE_LIMITED")));
        });
  }

  private Mono<Void> issue(String email, Instant now) {
    return db.sql(
            "SELECT id,auth_version,contact_version FROM taska.users WHERE"
                + " lower(btrim(email))=:email AND status IN ('ACTIVE','LOCKED') FOR UPDATE")
        .bind("email", email)
        .fetch()
        .one()
        .flatMap(
            user -> {
              UUID id = UUID.randomUUID(),
                  userId = (UUID) user.get("id"),
                  event = UUID.randomUUID();
              Instant expires = now.plus(TOKEN_TTL);
              String kid = secrets.activeId();
              String proof =
                  proof(
                      id,
                      userId,
                      number(user, "auth_version"),
                      number(user, "contact_version"),
                      expires,
                      kid);
              return db.sql(
                      "INSERT INTO"
                          + " taska.password_recovery_tokens(id,user_id,auth_version,contact_version,key_id,token_hash,created_at,expires_at)"
                          + " VALUES(:id,:user,:version,:contact,:kid,:hash,:now,:expires)")
                  .bind("id", id)
                  .bind("user", userId)
                  .bind("version", number(user, "auth_version"))
                  .bind("contact", number(user, "contact_version"))
                  .bind("kid", kid)
                  .bind("hash", RecoverySecrets.sha(proof))
                  .bind("now", time(now))
                  .bind("expires", time(expires))
                  .fetch()
                  .rowsUpdated()
                  .then(
                      db.sql(
                              "INSERT INTO"
                                  + " taska.password_recovery_outbox(id,user_id,secret_ref,kind,created_at,expires_at)"
                                  + " VALUES(:id,:user,:ref,'PRIVATE',:now,:expires)")
                          .bind("id", event)
                          .bind("user", userId)
                          .bind("ref", id)
                          .bind("now", time(now))
                          .bind("expires", time(expires))
                          .fetch()
                          .rowsUpdated())
                  .then();
            });
  }

  private String proof(
      UUID id, UUID user, long version, long contact, Instant expires, String kid) {
    return "pr1."
        + id
        + "."
        + secrets.mac(
            kid,
            "ACCOUNT_RECOVERY\n"
                + id
                + "\n"
                + user
                + "\n"
                + version
                + "\n"
                + contact
                + "\n"
                + expires);
  }

  private Mono<Map<String, Object>> token(String raw) {
    if (raw == null || !raw.matches("pr1\\.[0-9a-f-]{36}\\.[A-Za-z0-9_-]{43}"))
      return Mono.error(invalid());
    return db.sql("SELECT * FROM taska.password_recovery_tokens WHERE token_hash=:hash")
        .bind("hash", RecoverySecrets.sha(raw))
        .fetch()
        .one()
        .switchIfEmpty(Mono.error(invalid()));
  }

  private boolean live(Map<String, Object> token, Map<String, Object> user, Instant now) {
    return token.get("used_at") == null
        && token.get("revoked_at") == null
        && now.isBefore(instant(token, "expires_at"))
        && Set.of("ACTIVE", "LOCKED").contains(user.get("status"))
        && number(token, "auth_version") == number(user, "auth_version")
        && number(token, "contact_version") == number(user, "contact_version");
  }

  public Mono<Void> complete(String raw, String password, UUID key, String ip) {
    return Mono.defer(
        () -> {
          secrets.require();
          if (ip == null
              || ip.isBlank()
              || ip.length() > 128
              || key == null
              || raw == null
              || raw.length() > 512
              || password == null
              || password.length() > 512)
            return Mono.error(error(DomainStatus.INVALID_ARGUMENT, "VALIDATION_FAILED"));
          Instant now = now();
          // Admission commits independently, including rejected proofs and retries.
          return bucket("complete-ip", ip, 30, Duration.ofMinutes(1), now)
              .flatMap(
                  admitted ->
                      admitted
                          ? preflight(key, raw, password)
                          : Mono.error(error(DomainStatus.RESOURCE_EXHAUSTED, "RATE_LIMITED")))
              .flatMap(
                  check -> {
                    if (check.completed()) return Mono.empty();
                    // No SQL lock/transaction is retained while BCrypt/Argon2 consumes CPU.
                    var observed = check.token();
                    return encodePassword((UUID) observed.get("user_id"), password)
                        .flatMap(hash -> finish(observed, hash, key, raw, password));
                  });
        });
  }

  private record RecoveryCheck(Map<String, Object> token, boolean completed) {
    @Override
    public String toString() {
      return "RecoveryCheck[redacted]";
    }
  }

  private Mono<RecoveryCheck> preflight(UUID key, String raw, String password) {
    // Receipt and proof must be observed under the SAME key lock: otherwise a successful
    // commit between two READ COMMITTED reads can look like a used proof without its receipt.
    return keyLock(key)
        .then(replay(key, "COMPLETE", raw, password, now()))
        .flatMap(
            done -> {
              if (done) return Mono.just(new RecoveryCheck(null, true));
              return token(raw)
                  .flatMap(
                      observed ->
                          db.sql("SELECT * FROM taska.users WHERE id=:id")
                              .bind("id", observed.get("user_id"))
                              .fetch()
                              .one()
                              .filter(user -> live(observed, user, now()))
                              .switchIfEmpty(Mono.error(invalid()))
                              .map(user -> new RecoveryCheck(observed, false)));
            })
        .as(tx::transactional);
  }

  private record Encoded(String hash, HashingAlgorithm algorithm) {
    @Override
    public String toString() {
      return "Encoded[redacted]";
    }
  }

  private Mono<Encoded> encodePassword(UUID user, String password) {
    return db.sql(
            "SELECT COALESCE((SELECT algo FROM taska.credentials WHERE user_id=:user AND"
                + " credential_type='PASSWORD'),'BCRYPT') AS algo")
        .bind("user", user)
        .map((row, metadata) -> HashingAlgorithm.valueOf(row.get("algo", String.class)))
        .one()
        .flatMap(
            algorithm ->
                Mono.fromCallable(
                        () -> {
                          validator.validate(password);
                          return new Encoded(passwords.encode(password, algorithm), algorithm);
                        })
                    .subscribeOn(Schedulers.boundedElastic()));
  }

  private Mono<Void> finish(
      Map<String, Object> observed, Encoded hash, UUID key, String raw, String password) {
    return keyLock(key)
        .then(replay(key, "COMPLETE", raw, password, now()))
        .flatMap(
            done -> {
              if (done) return Mono.empty();
              return db.sql("SELECT * FROM taska.users WHERE id=:id FOR UPDATE")
                  .bind("id", observed.get("user_id"))
                  .fetch()
                  .one()
                  .switchIfEmpty(Mono.error(invalid()))
                  .flatMap(
                      user ->
                          db.sql(
                                  "SELECT * FROM taska.password_recovery_tokens WHERE id=:id FOR"
                                      + " UPDATE")
                              .bind("id", observed.get("id"))
                              .fetch()
                              .one()
                              .switchIfEmpty(Mono.error(invalid()))
                              .flatMap(
                                  current ->
                                      live(current, user, now())
                                          ? reset(user, current, hash, key, raw, password, now())
                                          : Mono.error(invalid())));
            })
        .as(tx::transactional);
  }

  private Mono<Void> reset(
      Map<String, Object> user,
      Map<String, Object> token,
      Encoded hash,
      UUID key,
      String raw,
      String password,
      Instant now) {
    UUID userId = (UUID) user.get("id"), event = UUID.randomUUID();
    long generation = Math.addExact(number(user, "auth_version"), 1L);
    var json = tools.jackson.databind.json.JsonMapper.builder().build();
    var notice =
        new ru.taska.event.TaskaEvent(
            event,
            ru.taska.event.EventScopeKind.GLOBAL_USER,
            null,
            userId,
            "User",
            userId,
            "UserPasswordChanged",
            json.valueToTree(Map.of("userId", userId.toString(), "authVersion", generation)),
            key.toString(),
            now,
            "auth-service",
            ru.taska.event.TaskaEventContract.SCHEMA_VERSION);
    String envelope = json.writeValueAsString(notice);
    return db.sql(
            "INSERT INTO"
                + " taska.credentials(user_id,credential_type,secret_hash,algo,failed_attempts)"
                + " VALUES(:user,'PASSWORD',:hash,:algorithm,0) ON CONFLICT(user_id) WHERE"
                + " credential_type='PASSWORD' DO UPDATE SET"
                + " secret_hash=excluded.secret_hash,algo=excluded.algo,failed_attempts=0,last_failed_at=NULL,updated_at=:now")
        .bind("user", userId)
        .bind("hash", hash.hash())
        .bind("algorithm", hash.algorithm().name())
        .bind("now", time(now))
        .fetch()
        .rowsUpdated()
        .then(
            db.sql(
                    "UPDATE taska.users SET"
                        + " auth_version=:v,password_version=:pv,status='ACTIVE',locked_until=NULL,updated_at=:now"
                        + " WHERE id=:user")
                .bind("v", generation)
                .bind("pv", Math.addExact(number(user, "password_version"), 1L))
                .bind("user", userId)
                .bind("now", time(now))
                .fetch()
                .rowsUpdated())
        .then(
            db.sql(
                    "UPDATE taska.web_sessions SET state='REVOKED',revoked_at=:now WHERE"
                        + " user_id=:user AND revoked_at IS NULL")
                .bind("user", userId)
                .bind("now", time(now))
                .fetch()
                .rowsUpdated())
        .then(
            db.sql(
                    "UPDATE taska.tenant_sessions SET revoked_at=:now,version=version+1 WHERE"
                        + " user_id=:user AND revoked_at IS NULL")
                .bind("user", userId)
                .bind("now", time(now))
                .fetch()
                .rowsUpdated())
        .then(
            db.sql(
                    "UPDATE taska.refresh_tokens SET revoked_at=:now WHERE user_id=:user AND"
                        + " revoked_at IS NULL")
                .bind("user", userId)
                .bind("now", time(now))
                .fetch()
                .rowsUpdated())
        .then(
            db.sql(
                    "UPDATE taska.password_recovery_tokens SET used_at=CASE WHEN id=:token THEN"
                        + " :now ELSE used_at END, revoked_at=CASE WHEN id<>:token THEN :now ELSE"
                        + " revoked_at END WHERE user_id=:user AND revoked_at IS NULL")
                .bind("token", token.get("id"))
                .bind("user", userId)
                .bind("now", time(now))
                .fetch()
                .rowsUpdated())
        .then(receipt(key, "COMPLETE", raw, password, now))
        .then(
            db.sql(
                    "INSERT INTO"
                        + " taska.password_recovery_outbox(id,user_id,kind,event_json,created_at,expires_at)"
                        + " VALUES(:id,:user,'PASSWORD_CHANGED',:json,:now,:expires)")
                .bind("id", event)
                .bind("user", userId)
                .bind("json", envelope)
                .bind("now", time(now))
                .bind("expires", time(now.plus(Duration.ofDays(7))))
                .fetch()
                .rowsUpdated())
        .then();
  }

  /** Bounded technical retention; completed receipt TTL never renews the token authority. */
  public Mono<Void> cleanup() {
    Instant now = now();
    return db.sql(
            "DELETE FROM taska.password_recovery_receipts WHERE id IN (SELECT id FROM"
                + " taska.password_recovery_receipts WHERE expires_at<:now LIMIT 1000)")
        .bind("now", time(now))
        .fetch()
        .rowsUpdated()
        .then(
            db.sql(
                    "DELETE FROM taska.password_recovery_tokens WHERE id IN (SELECT id FROM"
                        + " taska.password_recovery_tokens WHERE expires_at<:cutoff LIMIT 1000)")
                .bind("cutoff", time(now.minus(Duration.ofDays(1))))
                .fetch()
                .rowsUpdated())
        .then(
            db.sql(
                    "DELETE FROM taska.password_recovery_outbox WHERE id IN (SELECT id FROM"
                        + " taska.password_recovery_outbox WHERE expires_at<:cutoff LIMIT 1000)")
                .bind("cutoff", time(now.minus(Duration.ofDays(30))))
                .fetch()
                .rowsUpdated())
        .then();
  }

  public Mono<Boolean> passwordSet(UUID actor) {
    return db.sql(
            "SELECT EXISTS(SELECT 1 FROM taska.credentials c JOIN taska.users u ON u.id=c.user_id"
                + " WHERE c.user_id=:user AND c.credential_type='PASSWORD' AND c.secret_hash IS NOT"
                + " NULL AND u.status IN ('ACTIVE','LOCKED')) AS value")
        .bind("user", actor)
        .map((r, m) -> r.get("value", Boolean.class))
        .one();
  }

  public Mono<ru.taska.api.b2b.v1.PreparedPrivateDelivery> prepare(
      ru.taska.api.b2b.v1.PreparePrivateDeliveryRequest q) {
    return Mono.defer(
        () -> {
          var base =
              ru.taska.api.b2b.v1.PreparedPrivateDelivery.newBuilder()
                  .setDeliveryId(q.getDeliveryId())
                  .setEventId(q.getEventId())
                  .setIdentityId(q.getIdentityId())
                  .setSecretRef(q.getSecretRef())
                  .setPurpose(q.getPurpose());
          if (q.getPurpose() != ru.taska.api.b2b.v1.PrivateDeliveryPurpose.ACCOUNT_RECOVERY
              || !q.getIdentityId().equals(q.getSecretRef())) return Mono.just(base.build());
          UUID ref;
          UUID event;
          try {
            ref = UUID.fromString(q.getSecretRef());
            event = UUID.fromString(q.getEventId());
          } catch (IllegalArgumentException e) {
            return Mono.error(error(DomainStatus.INVALID_ARGUMENT, "VALIDATION_FAILED"));
          }
          return db.sql(
                  "SELECT t.*,u.email,u.status,u.auth_version AS current_auth,u.contact_version AS"
                      + " current_contact FROM taska.password_recovery_tokens t JOIN taska.users u"
                      + " ON u.id=t.user_id JOIN taska.password_recovery_outbox o ON"
                      + " o.secret_ref=t.id AND o.kind='PRIVATE' WHERE t.id=:ref AND o.id=:event")
              .bind("ref", ref)
              .bind("event", event)
              .fetch()
              .one()
              .map(
                  t -> {
                    Instant now = now();
                    if (t.get("used_at") != null
                        || t.get("revoked_at") != null
                        || !now.isBefore(instant(t, "expires_at"))
                        || !Set.of("ACTIVE", "LOCKED").contains(t.get("status"))
                        || number(t, "auth_version") != number(t, "current_auth")
                        || number(t, "contact_version") != number(t, "current_contact"))
                      return base.build();
                    String proof =
                        proof(
                            ref,
                            (UUID) t.get("user_id"),
                            number(t, "auth_version"),
                            number(t, "contact_version"),
                            instant(t, "expires_at"),
                            (String) t.get("key_id"));
                    return base.setActive(true)
                        .setEmail((String) t.get("email"))
                        .setSecret(proof)
                        .setActionUrl(secrets.url(proof))
                        .setExpiresAt(instant(t, "expires_at").toString())
                        .setValidUntil(now.plusSeconds(5).toString())
                        .build();
                  })
              .defaultIfEmpty(base.build());
        });
  }

  private static String canonicalEmail(String raw) {
    if (raw == null || raw.length() > 320)
      throw error(DomainStatus.INVALID_ARGUMENT, "VALIDATION_FAILED");
    String email = raw.strip().toLowerCase(Locale.ROOT);
    if (!email.matches("[^\\s@]+@[^\\s@]+\\.[^\\s@]+"))
      throw error(DomainStatus.INVALID_ARGUMENT, "VALIDATION_FAILED");
    return email;
  }
}
