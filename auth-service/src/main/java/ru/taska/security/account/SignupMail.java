package ru.taska.security.account;

import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.temporal.ChronoUnit;
import java.util.UUID;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.PreparePrivateDeliveryRequest;
import ru.taska.api.b2b.v1.PreparedPrivateDelivery;
import ru.taska.api.b2b.v1.PrivateDeliveryPurpose;
import ru.taska.entity.User;
import ru.taska.entity.UserCreatedVia;
import ru.taska.entity.UserStatus;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.security.config.JwtProperties;

/** Producer-owned authorization for one private registration message per account. */
@Component
@ConditionalOnProperty(name = "taska.b2b.sessions.enabled", havingValue = "true")
public final class SignupMail {
  private final DatabaseClient db;
  private final AccountSecurityKeys keys;
  private final JwtProperties jwt;

  public SignupMail(DatabaseClient db, AccountSecurityKeys keys, JwtProperties jwt) {
    this.db = db;
    this.keys = keys;
    this.jwt = jwt;
  }

  public void requireConfigured() {
    keys.require();
    Duration ttl = jwt.getInviteTokenTtl();
    if (ttl == null || ttl.isNegative() || ttl.isZero() || ttl.compareTo(Duration.ofDays(30)) > 0) {
      throw new DomainException(DomainStatus.UNAVAILABLE, "Signup delivery unavailable");
    }
  }

  private String proof(String key, UUID user, UUID identity, UUID ref) {
    return keys.mac(key, "taska/signup/v1\n" + user + "\n" + identity + "\n" + ref);
  }

  /** Called inside EmailSignupTransaction under the same email and account locks as activation. */
  public Mono<Void> queue(User user) {
    boolean existing = user.getStatus() != UserStatus.INVITED;
    String kind = existing ? "EXISTING_ACCOUNT"
        : user.getCreatedVia() == UserCreatedVia.SIGNUP ? "SIGNUP" : "INVITATION";
    UUID id = UUID.randomUUID(), ref = UUID.randomUUID();
    String key = keys.activeId();
    var expiry = Instant.now().plus(existing ? Duration.ofDays(1) : jwt.getInviteTokenTtl())
        .truncatedTo(ChronoUnit.MICROS);
    Mono<Void> token = existing ? Mono.empty() : db.sql("""
        INSERT INTO taska.invite_tokens(id,user_id,token_hash,expires_at)
        VALUES (:id,:user,:hash,:expiry)
        """).bind("id", id).bind("user", user.getId()).bind("expiry", expiry)
        .bind("hash", AccountSecurityKeys.sha(proof(key, user.getId(), id, ref)))
        .fetch().rowsUpdated().then();
    return token.then(db.sql("""
        INSERT INTO taska.signup_mail(user_id,identity_id,event_id,secret_ref,kind,key_id,
                                      contact_version,auth_version,expires_at)
        SELECT id,:id,:event,:ref,:kind,:key,contact_version,auth_version,:expiry
          FROM taska.users WHERE id=:user AND account_deleted_at IS NULL
        ON CONFLICT (user_id) DO UPDATE SET
          identity_id=excluded.identity_id,event_id=excluded.event_id,secret_ref=excluded.secret_ref,
          kind=excluded.kind,key_id=excluded.key_id,contact_version=excluded.contact_version,
          auth_version=excluded.auth_version,expires_at=excluded.expires_at,enqueue_after=now()
        """).bind("user", user.getId()).bind("id", id).bind("ref", ref)
        .bind("event", UUID.randomUUID()).bind("kind", kind).bind("key", key)
        .bind("expiry", expiry).fetch().rowsUpdated().then());
  }

  record Delivery(UUID identity, UUID event, UUID ref, Instant expiry) {}

  Flux<Delivery> claim() {
    return db.sql("""
        WITH due AS (
          SELECT user_id FROM taska.signup_mail
           WHERE enqueue_after<=now() AND expires_at>now()
           ORDER BY enqueue_after LIMIT 8 FOR UPDATE SKIP LOCKED
        )
        UPDATE taska.signup_mail m SET enqueue_after=now()+interval '30 seconds'
        FROM due WHERE m.user_id=due.user_id
        RETURNING m.identity_id,m.event_id,m.secret_ref,m.expires_at
        """).map((r, m) -> new Delivery(r.get("identity_id", UUID.class), r.get("event_id", UUID.class),
            r.get("secret_ref", UUID.class), r.get("expires_at", OffsetDateTime.class).toInstant())).all();
  }

  Mono<Void> acknowledge(Delivery job) {
    return db.sql("UPDATE taska.signup_mail SET enqueue_after=NULL WHERE event_id=:event")
        .bind("event", job.event()).fetch().rowsUpdated().then();
  }

  Mono<Void> prune() {
    return db.sql("""
        DELETE FROM taska.signup_mail WHERE event_id IN
          (SELECT event_id FROM taska.signup_mail WHERE expires_at<=now()
           ORDER BY expires_at LIMIT 100 FOR UPDATE SKIP LOCKED)
        """).fetch().rowsUpdated().then();
  }

  public Mono<PreparedPrivateDelivery> prepare(PreparePrivateDeliveryRequest q) {
    var response = PreparedPrivateDelivery.newBuilder().setDeliveryId(q.getDeliveryId())
        .setEventId(q.getEventId()).setIdentityId(q.getIdentityId())
        .setSecretRef(q.getSecretRef()).setPurpose(q.getPurpose());
    var inactive = response.build();
    if (q.getPurpose() != PrivateDeliveryPurpose.ACCOUNT_CONFIRMATION) return Mono.just(inactive);
    UUID id = uuid(q.getIdentityId()), ref = uuid(q.getSecretRef());
    return db.sql("""
        SELECT m.user_id,m.key_id,m.kind,m.expires_at,u.email,t.token_hash
          FROM taska.signup_mail m JOIN taska.users u ON u.id=m.user_id
          LEFT JOIN taska.invite_tokens t ON t.id=m.identity_id AND t.user_id=m.user_id
         WHERE m.identity_id=:id AND m.event_id=:event AND m.secret_ref=:ref
           AND m.expires_at>now() AND u.account_deleted_at IS NULL
           AND u.contact_version=m.contact_version AND u.auth_version=m.auth_version
           AND ((m.kind='EXISTING_ACCOUNT' AND u.status IN ('ACTIVE','LOCKED'))
             OR (m.kind IN ('SIGNUP','INVITATION') AND u.status='INVITED'
                 AND t.used_at IS NULL AND t.expires_at=m.expires_at))
        """).bind("id", id).bind("event", uuid(q.getEventId())).bind("ref", ref)
        .map((r, m) -> {
          Instant expiry = r.get("expires_at", OffsetDateTime.class).toInstant();
          Instant now = Instant.now();
          if (!expiry.isAfter(now)) return inactive;
          var kind = PreparedPrivateDelivery.ConfirmationKind.valueOf(r.get("kind", String.class));
          if (kind != PreparedPrivateDelivery.ConfirmationKind.EXISTING_ACCOUNT) {
            String secret = proof(r.get("key_id", String.class), r.get("user_id", UUID.class), id, ref);
            if (!AccountSecurityKeys.sha(secret).equals(r.get("token_hash", String.class))) {
              throw new DomainException(DomainStatus.UNAVAILABLE, "Signup delivery unavailable");
            }
            response.setSecret(secret);
          }
          Instant lease = now.plusSeconds(4);
          return response.setActive(true).setEmail(r.get("email", String.class))
              .setConfirmationKind(kind).setExpiresAt(expiry.toString())
              .setValidUntil((lease.isBefore(expiry) ? lease : expiry).toString()).build();
        }).one().defaultIfEmpty(inactive);
  }

  private static UUID uuid(String text) {
    try {
      UUID id = UUID.fromString(text);
      if (id.toString().equals(text)) return id;
    } catch (IllegalArgumentException ignored) {
      // Do not echo request contents.
    }
    throw new DomainException(DomainStatus.INVALID_ARGUMENT, "INVALID_PRIVATE_DELIVERY");
  }
}
