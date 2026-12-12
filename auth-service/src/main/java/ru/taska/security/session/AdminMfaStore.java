package ru.taska.security.session;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.MfaChallenge;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.util.DataMaskingHelper;

/** Хранит состояние одноразового входа и подготовку приватной доставки. */
public final class AdminMfaStore {
  private static final long TTL_SECONDS = 600;
  private static final long RESEND_SECONDS = 60;
  private static final int MAX_ATTEMPTS = 5;
  private static final int MAX_RESENDS = 3;

  record Delivery(UUID id, UUID event, UUID secretRef, Instant expiresAt) {}

  record Prepared(String email, String code, Instant expiresAt) {
    @Override
    public String toString() {
      return "Prepared[redacted]";
    }
  }

  private final DatabaseClient db;
  private final TransactionalOperator tx;
  private final WebSessionStore sessions;
  private final Clock clock;
  private final byte[] key;

  AdminMfaStore(DatabaseClient db, TransactionalOperator tx, WebSessionStore sessions, Clock clock, byte[] key) {
    this.db = db;
    this.tx = tx;
    this.sessions = sessions;
    this.clock = clock;
    this.key = key.clone();
  }

  public Mono<MfaChallenge> start(UUID userId, long authVersion, UUID attemptId) {
    return lockUser(userId).flatMap(user -> {
      if (number(user, "auth_version") != authVersion)
        return Mono.error(failure(DomainStatus.UNAUTHENTICATED, "AUTHENTICATION_REQUIRED"));
      if (user.get("email_verified_at") == null)
        return Mono.error(failure(DomainStatus.PERMISSION_DENIED, "MFA_DESTINATION_UNVERIFIED"));
      return db.sql("""
              SELECT * FROM taska.confirmation_challenges
              WHERE user_id=:user AND purpose='ADMIN_LOGIN' AND attempt_id=:attempt
              """).bind("user", userId).bind("attempt", attemptId).fetch().one()
          .flatMap(row -> {
            Instant now = clock.instant();
            if (exhausted(row, now) && currentVersion(row, user))
              return Mono.error(retryLater(now, instant(row, "expires_at")));
            DomainException rejection = rejection(row, user, now, null);
            return rejection == null ? Mono.just(response(row, user)) : Mono.error(rejection);
          })
          .switchIfEmpty(Mono.defer(() -> currentOrCreate(userId, user, attemptId)));
    }).as(tx::transactional);
  }

  private Mono<MfaChallenge> currentOrCreate(UUID userId, Map<String, Object> user, UUID attemptId) {
    return db.sql("""
            SELECT * FROM taska.confirmation_challenges
            WHERE user_id=:user AND purpose='ADMIN_LOGIN' AND target_version=:version
              AND contact_version=:contact
            ORDER BY issued_at DESC LIMIT 1
            """).bind("user", userId).bind("version", number(user, "auth_version"))
        .bind("contact", number(user, "contact_version")).fetch().one()
        .flatMap(row -> {
          Instant now = clock.instant();
          if (rejection(row, user, now, null) == null) return Mono.just(response(row, user));
          Instant next = instant(row, "last_sent_at").plusSeconds(RESEND_SECONDS);
          if (exhausted(row, now) && instant(row, "expires_at").isAfter(next))
            next = instant(row, "expires_at");
          if (next.isAfter(now)) return Mono.error(retryLater(now, next));
          return create(userId, user, attemptId, now);
        })
        .switchIfEmpty(Mono.defer(() -> create(userId, user, attemptId, clock.instant())));
  }

  private Mono<MfaChallenge> create(UUID userId, Map<String, Object> user, UUID attemptId, Instant now) {
    UUID id = UUID.randomUUID(), ref = UUID.randomUUID();
    OffsetDateTime timestamp = now.atOffset(ZoneOffset.UTC);
    return db.sql("""
            INSERT INTO taska.confirmation_challenges
              (id,user_id,purpose,channel,target_version,contact_version,attempt_id,secret_ref,event_id,
               code_hash,max_attempts,last_sent_at,issued_at,expires_at,enqueue_after)
            VALUES (:id,:user,'ADMIN_LOGIN','EMAIL',:version,:contact,:attempt,:ref,:event,:hash,
                    :max,:now,:now,:expires,:now)
            RETURNING *
            """).bind("id", id).bind("user", userId).bind("version", number(user, "auth_version"))
        .bind("contact", number(user, "contact_version")).bind("attempt", attemptId)
        .bind("ref", ref).bind("event", UUID.randomUUID()).bind("hash", hash(id, ref, code(id, ref)))
        .bind("max", MAX_ATTEMPTS).bind("now", timestamp).bind("expires", timestamp.plusSeconds(TTL_SECONDS))
        .fetch().one().map(row -> response(row, user));
  }

  Mono<MfaChallenge> resend(UUID id, UUID key) {
    return withChallenge(id, null, (row, user) -> {
      if (contains(row, "resend_keys", key)) return Mono.just(response(row, user));
      Instant now = clock.instant();
      if (number(row, "resend_count") >= MAX_RESENDS)
        return Mono.error(new DomainException(DomainStatus.RESOURCE_EXHAUSTED, "MFA_RETRY_LATER",
            Map.of("code", "MFA_RETRY_LATER", "reason", "RESEND_LIMIT")));
      Instant next = instant(row, "last_sent_at").plusSeconds(RESEND_SECONDS);
      if (next.isAfter(now)) return Mono.error(retryLater(now, next));
      UUID ref = UUID.randomUUID();
      String replacement = code(id, ref);
      if (replacement.equals(code(id, (UUID) row.get("secret_ref")))) {
        return Mono.error(failure(DomainStatus.UNAVAILABLE, "MFA_RETRY_LATER"));
      }
      return db.sql("""
              UPDATE taska.confirmation_challenges SET secret_ref=:ref,event_id=:event,code_hash=:hash,
                resend_keys=array_append(resend_keys,:key),last_sent_at=:now,resend_count=resend_count+1,enqueue_after=:now
              WHERE id=:id RETURNING *
              """).bind("ref", ref).bind("event", UUID.randomUUID()).bind("hash", hash(id, ref, replacement))
          .bind("key", key).bind("now", now.atOffset(ZoneOffset.UTC)).bind("id", id)
          .fetch().one().map(updated -> response(updated, user));
    }).as(tx::transactional);
  }

  Mono<WebSessionStore.Issued> verify(UUID id, UUID key, String code) {
    if (!code.matches("[0-9]{8}")) return Mono.error(failure(DomainStatus.INVALID_ARGUMENT, "INVALID_MFA_CODE"));
    return withChallenge(id, key, (row, user) -> {
      long remaining = number(row, "max_attempts") - number(row, "attempts");
      if (contains(row, "rejected_keys", key)) return Mono.just(new Verification(null, remaining));
      UUID ref = (UUID) row.get("secret_ref");
      if (!MessageDigest.isEqual(bytes(row.get("code_hash")), hash(id, ref, code))) {
        // Отказ возвращается после транзакции, чтобы не потерять счётчик неверных кодов.
        return db.sql("""
                UPDATE taska.confirmation_challenges
                SET attempts=attempts+1,rejected_keys=array_append(rejected_keys,:key) WHERE id=:id
                """).bind("id", id).bind("key", key).fetch().rowsUpdated()
            .thenReturn(new Verification(null, remaining - 1));
      }
      return db.sql("""
              UPDATE taska.confirmation_challenges
              SET consumed_at=clock_timestamp(),verified_key=:key,enqueue_after=NULL
              WHERE id=:id AND expires_at>clock_timestamp() AND consumed_at IS NULL
              """).bind("id", id).bind("key", key).fetch().rowsUpdated()
          .flatMap(changed -> changed == 1
              ? sessions.openVerifiedAdmin((UUID) row.get("user_id"), number(user, "auth_version"))
                  .map(issued -> new Verification(issued, 0))
              : Mono.error(invalid("EXPIRED")));
    }).as(tx::transactional).flatMap(Verification::result);
  }

  private record Verification(WebSessionStore.Issued issued, long remaining) {
    Mono<WebSessionStore.Issued> result() {
      if (issued != null) return Mono.just(issued);
      if (remaining == 0) return Mono.error(invalid("ATTEMPTS_EXHAUSTED"));
      return Mono.error(new DomainException(DomainStatus.UNAUTHENTICATED, "INVALID_MFA_CHALLENGE",
          Map.of("code", "INVALID_MFA_CHALLENGE", "reason", "CODE_MISMATCH",
              "attemptsRemaining", Long.toString(remaining))));
    }
  }

  private <T> Mono<T> withChallenge(UUID id, UUID verifyKey,
      java.util.function.BiFunction<Map<String, Object>, Map<String, Object>, Mono<T>> action) {
    return db.sql("SELECT user_id FROM taska.confirmation_challenges WHERE id=:id AND purpose='ADMIN_LOGIN'")
        .bind("id", id).map((r, m) -> r.get("user_id", UUID.class)).one()
        .switchIfEmpty(Mono.error(invalid("STALE")))
        .flatMap(userId -> lockUser(userId).flatMap(user ->
            db.sql("SELECT * FROM taska.confirmation_challenges WHERE id=:id FOR UPDATE")
                .bind("id", id).fetch().one().switchIfEmpty(Mono.error(invalid("STALE")))
                .flatMap(row -> {
                  DomainException rejection = rejection(row, user, clock.instant(), verifyKey);
                  return rejection == null ? action.apply(row, user) : Mono.error(rejection);
                })));
  }

  private Mono<Map<String, Object>> lockUser(UUID id) {
    return db.sql("""
            SELECT email,email_verified_at,auth_version,contact_version FROM taska.users
            WHERE id=:id AND status='ACTIVE' AND global_role='GLOBAL_ADMIN' FOR UPDATE
            """).bind("id", id).fetch().one()
        .switchIfEmpty(Mono.error(invalid("STALE")));
  }

  private static boolean currentVersion(Map<String, Object> row, Map<String, Object> user) {
    return user.get("email_verified_at") != null
        && number(row, "target_version") == number(user, "auth_version")
        && number(row, "contact_version") == number(user, "contact_version");
  }

  private static boolean exhausted(Map<String, Object> row, Instant now) {
    return row.get("consumed_at") == null && instant(row, "expires_at").isAfter(now)
        && number(row, "attempts") >= number(row, "max_attempts");
  }

  private static DomainException rejection(
      Map<String, Object> row, Map<String, Object> user, Instant now, UUID verifyKey) {
    if (!currentVersion(row, user)) return invalid("STALE");
    if (!instant(row, "expires_at").isAfter(now)) return invalid("EXPIRED");
    if (row.get("consumed_at") != null) {
      if (verifyKey != null && verifyKey.equals(row.get("verified_key")))
        return failure(DomainStatus.ALREADY_EXISTS, "MFA_ALREADY_VERIFIED");
      return invalid("CONSUMED");
    }
    return exhausted(row, now) ? invalid("ATTEMPTS_EXHAUSTED") : null;
  }

  private static long secondsUntil(Instant now, Instant deadline) {
    Duration remaining = Duration.between(now, deadline);
    return Math.max(0, remaining.getSeconds() + (remaining.getNano() == 0 ? 0 : 1));
  }

  private static DomainException retryLater(Instant now, Instant next) {
    return new DomainException(DomainStatus.RESOURCE_EXHAUSTED, "MFA_RETRY_LATER",
        Map.of("code", "MFA_RETRY_LATER", "retryAfterSeconds", Long.toString(secondsUntil(now, next))));
  }

  Flux<Delivery> claimDelivery() {
    return db.sql("""
            WITH due AS (
                SELECT id FROM taska.confirmation_challenges
                WHERE purpose='ADMIN_LOGIN' AND enqueue_after<=clock_timestamp()
                  AND expires_at>clock_timestamp() AND consumed_at IS NULL
                  AND attempts<max_attempts
                ORDER BY enqueue_after LIMIT 8 FOR UPDATE SKIP LOCKED
            )
            UPDATE taska.confirmation_challenges c SET enqueue_after=clock_timestamp()+interval '10 seconds'
            FROM due WHERE c.id=due.id RETURNING c.id,c.event_id,c.secret_ref,c.expires_at
            """).map((r, m) -> new Delivery(r.get("id", UUID.class), r.get("event_id", UUID.class),
                r.get("secret_ref", UUID.class), r.get("expires_at", OffsetDateTime.class).toInstant())).all();
  }

  Mono<Void> markEnqueued(Delivery message) {
    return db.sql("UPDATE taska.confirmation_challenges SET enqueue_after=NULL WHERE id=:id AND event_id=:event")
        .bind("id", message.id()).bind("event", message.event()).fetch().rowsUpdated().then();
  }

  Mono<Prepared> prepare(UUID id, UUID event, UUID ref) {
    return db.sql("""
            SELECT u.email,c.code_hash,c.expires_at FROM taska.confirmation_challenges c JOIN taska.users u ON u.id=c.user_id
            WHERE c.id=:id AND c.event_id=:event AND c.secret_ref=:ref AND c.purpose='ADMIN_LOGIN'
              AND c.channel='EMAIL' AND c.expires_at>clock_timestamp() AND c.consumed_at IS NULL
              AND c.attempts<c.max_attempts AND u.status='ACTIVE'
              AND u.global_role='GLOBAL_ADMIN' AND u.email_verified_at IS NOT NULL
              AND u.auth_version=c.target_version AND u.contact_version=c.contact_version
            """).bind("id", id).bind("event", event).bind("ref", ref)
        .fetch().one().flatMap(row -> {
          String code = code(id, ref);
          if (!MessageDigest.isEqual(bytes(row.get("code_hash")), hash(id, ref, code))) return Mono.empty();
          return Mono.just(new Prepared((String) row.get("email"), code, instant(row, "expires_at")));
        });
  }

  Mono<Void> prune() {
    return db.sql("""
            DELETE FROM taska.confirmation_challenges WHERE id IN (
              SELECT id FROM taska.confirmation_challenges WHERE purpose='ADMIN_LOGIN'
                AND expires_at<clock_timestamp()-interval '1 day' ORDER BY expires_at LIMIT 50
            )
            """).fetch().rowsUpdated().then();
  }

  private MfaChallenge response(Map<String, Object> row, Map<String, Object> user) {
    int resends = MAX_RESENDS - Math.toIntExact(number(row, "resend_count"));
    long retry = resends == 0 ? 0 : secondsUntil(clock.instant(), instant(row, "last_sent_at").plusSeconds(RESEND_SECONDS));
    return MfaChallenge.newBuilder().setChallengeId(row.get("id").toString())
        .setPurpose(MfaChallenge.PurposeValue.PURPOSE_ADMIN_LOGIN)
        .setDelivery(MfaChallenge.DeliveryValue.DELIVERY_EMAIL)
        .setMaskedDestination(DataMaskingHelper.maskEmail((String) user.get("email")))
        .setExpiresAt(instant(row, "expires_at").toString()).setRetryAfterSeconds(retry)
        .setResendsRemaining(resends).build();
  }

  private String code(UUID id, UUID ref) {
    long value = ByteBuffer.wrap(mac("taska-admin-mfa-code:" + id + ":" + ref)).getLong();
    return String.format(Locale.ROOT, "%08d", Math.floorMod(value, 100_000_000L));
  }

  private byte[] hash(UUID id, UUID ref, String code) {
    return mac("taska-admin-mfa-verify:" + id + ":" + ref + ":" + code);
  }

  private byte[] mac(String value) {
    try {
      Mac mac = Mac.getInstance("HmacSHA256");
      mac.init(new SecretKeySpec(key, "HmacSHA256"));
      return mac.doFinal(value.getBytes(StandardCharsets.US_ASCII));
    } catch (GeneralSecurityException error) {
      throw new IllegalStateException("Ключ MFA недоступен", error);
    }
  }

  private static byte[] bytes(Object value) {
    if (value instanceof byte[] data) return data;
    ByteBuffer buffer = ((ByteBuffer) value).duplicate();
    byte[] data = new byte[buffer.remaining()];
    buffer.get(data);
    return data;
  }

  private static long number(Map<String, Object> row, String name) {
    return ((Number) row.get(name)).longValue();
  }

  private static boolean contains(Map<String, Object> row, String name, UUID key) {
    return Arrays.asList((UUID[]) row.get(name)).contains(key);
  }

  private static Instant instant(Map<String, Object> row, String name) {
    return ((OffsetDateTime) row.get(name)).toInstant();
  }

  private static DomainException invalid(String reason) {
    return new DomainException(DomainStatus.UNAUTHENTICATED, "INVALID_MFA_CHALLENGE",
        Map.of("code", "INVALID_MFA_CHALLENGE", "reason", reason));
  }

  private static DomainException failure(DomainStatus status, String code) {
    return new DomainException(status, code, Map.of("code", code));
  }
}
