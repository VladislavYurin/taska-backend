package ru.taska.security.account;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.*;
import java.time.temporal.ChronoUnit;
import java.util.*;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;
import ru.taska.api.b2b.v1.*;
import ru.taska.entity.Credential;
import ru.taska.entity.HashingAlgorithm;
import ru.taska.exception.*;
import ru.taska.security.PasswordHashService;
import tools.jackson.databind.json.JsonMapper;

/** Own global identity only. Network and password hashing never run in a database transaction. */
public final class EmailChangeStore {
  private static final JsonMapper JSON = JsonMapper.builder().build();
  private final DatabaseClient db;
  private final TransactionalOperator tx;
  private final AccountSecurityKeys keys;
  private final PasswordHashService passwords;
  private final Clock clock;

  public EmailChangeStore(
      DatabaseClient db,
      TransactionalOperator tx,
      AccountSecurityKeys keys,
      PasswordHashService passwords,
      Clock clock) {
    this.db = db;
    this.tx = tx;
    this.keys = keys;
    this.passwords = passwords;
    this.clock = clock;
  }

  public static DomainException error(String code) {
    DomainStatus status =
        switch (code) {
          case "RESOURCE_NOT_FOUND" -> DomainStatus.NOT_FOUND;
          case "CONFIRMATION_EXPIRED" -> DomainStatus.FAILED_PRECONDITION;
          case "EMAIL_IN_USE", "IDEMPOTENCY_CONFLICT" -> DomainStatus.ALREADY_EXISTS;
          case "SESSION_REQUIRED", "OPERATOR_REQUIRED", "REAUTHENTICATION_REQUIRED" ->
              DomainStatus.PERMISSION_DENIED;
          case "RATE_LIMITED" -> DomainStatus.RESOURCE_EXHAUSTED;
          case "DEPENDENCY_UNAVAILABLE" -> DomainStatus.UNAVAILABLE;
          default -> DomainStatus.INVALID_ARGUMENT;
        };
    return new DomainException(
        status,
        code,
        code.equals("RATE_LIMITED")
            ? Map.of("code", code, "retryAfterSeconds", "60")
            : Map.of("code", code));
  }

  private static DomainException invalid(String field) {
    return invalid(field, "FORMAT");
  }

  private static DomainException invalid(String field, String violation) {
    return new DomainException(
        DomainStatus.INVALID_ARGUMENT,
        "VALIDATION_FAILED",
        Map.of("code", "VALIDATION_FAILED", "field", field, "violation", violation));
  }

  private Instant now() {
    return clock.instant().truncatedTo(ChronoUnit.MICROS);
  }

  private static OffsetDateTime time(Instant i) {
    return i.atOffset(ZoneOffset.UTC);
  }

  private static Instant instant(Map<String, Object> r, String k) {
    return ((OffsetDateTime) r.get(k)).toInstant();
  }

  private static long n(Map<String, Object> r, String k) {
    return ((Number) r.get(k)).longValue();
  }

  private Mono<Void> exec(String sql, Map<String, ?> bindings) {
    var s = db.sql(sql);
    for (var e : bindings.entrySet()) s = s.bind(e.getKey(), e.getValue());
    return s.fetch().rowsUpdated().then();
  }

  private Mono<Map<String, Object>> row(String sql, Map<String, ?> bindings) {
    var s = db.sql(sql);
    for (var e : bindings.entrySet()) s = s.bind(e.getKey(), e.getValue());
    return s.fetch().one();
  }

  Mono<Void> lock(String value) {
    return db.sql("SELECT pg_advisory_xact_lock(hashtextextended(:v,479))")
        .bind("v", value)
        .fetch()
        .all()
        .then();
  }

  private static boolean eq(String a, String b) {
    return MessageDigest.isEqual(
        a.getBytes(StandardCharsets.UTF_8), b.getBytes(StandardCharsets.UTF_8));
  }

  private Mono<Map<String, Object>> own(UUID actor, UUID session, boolean locked) {
    return row(
            "SELECT u.*,w.assurance,w.created_at AS session_created FROM taska.users u JOIN"
                + " taska.web_sessions w ON w.user_id=u.id WHERE u.id=:u AND (w.id=:s OR EXISTS"
                + " (SELECT 1 FROM taska.tenant_sessions t WHERE t.id=:s AND t.web_session_id=w.id"
                + " AND t.user_id=u.id AND t.revoked_at IS NULL AND t.expires_at>:now)) AND"
                + " u.status IN ('ACTIVE','LOCKED') AND w.state='ACTIVE' AND w.revoked_at IS NULL"
                + " AND w.auth_version=u.auth_version AND w.expires_at>:now"
                + (locked ? " FOR UPDATE OF u" : ""),
            Map.of("u", actor, "s", session, "now", time(now())))
        .switchIfEmpty(Mono.error(error("SESSION_REQUIRED")))
        .map(
            r -> {
              if ("GLOBAL_ADMIN".equals(r.get("global_role"))) throw error("OPERATOR_REQUIRED");
              return r;
            });
  }

  private Mono<Map<String, Object>> credential(UUID actor) {
    return row(
            "SELECT * FROM taska.credentials WHERE user_id=:u AND credential_type='PASSWORD'",
            Map.of("u", actor))
        .defaultIfEmpty(Map.of());
  }

  private Mono<Boolean> reauth(Map<String, Object> user, Map<String, Object> c, String password) {
    if (c.isEmpty())
      return Mono.just(
          "SOCIAL".equals(user.get("assurance"))
              && !instant(user, "session_created").isAfter(now())
              && !instant(user, "session_created").isBefore(now().minusSeconds(300)));
    if (password == null || password.isBlank() || password.length() > 512) return Mono.just(false);
    var value =
        Credential.builder()
            .secretHash((String) c.get("secret_hash"))
            .algo(HashingAlgorithm.valueOf((String) c.get("algo")))
            .build();
    return Mono.defer(() -> passwords.matches(value, password))
        .subscribeOn(Schedulers.boundedElastic());
  }

  record Result(
      String error, String field, EmailChangeChallenge challenge, Map<String, String> details) {
    Result(String error, String field, EmailChangeChallenge challenge) {
      this(error, field, challenge, Map.of());
    }

    static Result ok() {
      return new Result("", "", EmailChangeChallenge.getDefaultInstance());
    }

    static Result fail(String code) {
      return new Result(code, "", EmailChangeChallenge.getDefaultInstance());
    }

    static Result invalid(String field) {
      return invalid(field, "MISMATCH");
    }

    static Result invalid(String field, String violation) {
      return new Result(
          "VALIDATION_FAILED",
          field,
          EmailChangeChallenge.getDefaultInstance(),
          Map.of("violation", violation));
    }

    static Result limited(Map<String, String> details) {
      return new Result("RATE_LIMITED", "", EmailChangeChallenge.getDefaultInstance(), details);
    }

    @Override
    public String toString() {
      return "EmailChangeResult[redacted]";
    }
  }

  <T> Mono<T> unwrap(Result r, java.util.function.Function<EmailChangeChallenge, T> value) {
    if (r.error().isEmpty()) return Mono.just(value.apply(r.challenge()));
    if (r.details().isEmpty())
      return Mono.error(r.field().isEmpty() ? error(r.error()) : invalid(r.field(), "MISMATCH"));
    var details = new HashMap<>(r.details());
    details.put("code", r.error());
    if (!r.field().isEmpty()) details.put("field", r.field());
    return Mono.error(new DomainException(error(r.error()).getStatus(), r.error(), details));
  }

  private String bodyHash(String kid, String op, UUID actor, String body) {
    return keys.mac(kid, "EMAIL_RECEIPT\n" + op + "\n" + actor + "\n" + body);
  }

  Mono<Result> replay(UUID key, String op, UUID actor, String body) {
    return row(
            "SELECT * FROM taska.email_change_receipts WHERE id=:id AND expires_at>:now",
            Map.of("id", key, "now", time(now())))
        .map(
            r -> {
              String kid = (String) r.get("key_id");
              if (!op.equals(r.get("operation"))
                  || !eq(keys.mac(kid, "EMAIL_ACTOR\n" + actor), (String) r.get("subject_hash"))
                  || !eq(bodyHash(kid, op, actor, body), (String) r.get("body_hash")))
                throw error("IDEMPOTENCY_CONFLICT");
              var json = JSON.readTree((String) r.get("result_json"));
              var c =
                  EmailChangeChallenge.newBuilder()
                      .setChallengeId(json.path("id").asString())
                      .setPurpose(json.path("purpose").asString())
                      .setExpiresAt(json.path("expires").asString())
                      .setDelivery(json.path("delivery").asString())
                      .setMaskedDestination(json.path("masked").asString())
                      .setRetryAfterSeconds(json.path("retry").asInt())
                      .setResendsRemaining(json.path("resendsRemaining").asInt())
                      .build();
              Map<String, String> details = new HashMap<>();
              var diagnostic = json.path("details");
              if (diagnostic.isObject())
                for (String name : diagnostic.propertyNames())
                  details.put(name, diagnostic.path(name).asString());
              return new Result(
                  json.path("error").asString(), json.path("field").asString(), c, details);
            });
  }

  Mono<Result> save(UUID key, String op, UUID actor, String body, Result result) {
    var c = result.challenge();
    String kid = keys.activeId();
    String json =
        JSON.writeValueAsString(
            Map.of(
                "error",
                result.error(),
                "field",
                result.field(),
                "id",
                c.getChallengeId(),
                "purpose",
                c.getPurpose(),
                "expires",
                c.getExpiresAt(),
                "delivery",
                c.getDelivery(),
                "masked",
                c.getMaskedDestination(),
                "retry",
                c.getRetryAfterSeconds(),
                "resendsRemaining",
                c.getResendsRemaining(),
                "details",
                result.details()));
    return exec(
            "INSERT INTO"
                + " taska.email_change_receipts(id,key_id,operation,subject_hash,body_hash,result_json,expires_at)"
                + " VALUES(:id,:kid,:op,:subject,:body,:json,:expires) ON CONFLICT(id) DO UPDATE"
                + " SET key_id=excluded.key_id,"
                + " operation=excluded.operation,subject_hash=excluded.subject_hash,body_hash=excluded.body_hash,"
                + " result_json=excluded.result_json,expires_at=excluded.expires_at WHERE"
                + " taska.email_change_receipts.expires_at<=:now",
            Map.of(
                "id",
                key,
                "kid",
                kid,
                "op",
                op,
                "subject",
                keys.mac(kid, "EMAIL_ACTOR\n" + actor),
                "body",
                bodyHash(kid, op, actor, body),
                "json",
                json,
                "expires",
                time(now().plus(Duration.ofHours(24))),
                "now",
                time(now())))
        .thenReturn(result);
  }

  private Mono<Result> command(
      UUID actor,
      UUID session,
      UUID key,
      String op,
      String body,
      java.util.function.Function<Map<String, Object>, Mono<Result>> work) {
    return lock("key/" + key)
        .then(own(actor, session, true))
        .flatMap(
            u ->
                replay(key, op, actor, body)
                    .switchIfEmpty(
                        Mono.defer(
                            () -> work.apply(u).flatMap(r -> save(key, op, actor, body, r)))))
        .as(tx::transactional);
  }

  private Mono<Boolean> bucket(String kind, String subject, int limit, Duration window) {
    return db.sql(
            "INSERT INTO taska.signup_rate_limits(bucket,started_at,attempts) VALUES(:key,:now,1)"
                + " ON CONFLICT(bucket) DO UPDATE SET attempts=CASE WHEN"
                + " taska.signup_rate_limits.started_at<=:cutoff THEN 1 ELSE"
                + " least(taska.signup_rate_limits.attempts+1,1000000) END,started_at=CASE WHEN"
                + " taska.signup_rate_limits.started_at<=:cutoff THEN :now ELSE"
                + " taska.signup_rate_limits.started_at END RETURNING attempts")
        .bind("key", "email-change:" + kind + ":" + keys.digest("EMAIL_RATE", subject))
        .bind("now", time(now()))
        .bind("cutoff", time(now().minus(window)))
        .map((r, m) -> r.get("attempts", Integer.class) <= limit)
        .one();
  }

  static String email(String raw) {
    if (raw == null || raw.isBlank()) throw invalid("newEmail", "REQUIRED");
    if (raw == null || raw.length() > 320) throw invalid("newEmail");
    String e = raw.strip().toLowerCase(Locale.ROOT);
    if (!e.matches("[^\\s@]+@[^\\s@]+\\.[^\\s@]+")) throw invalid("newEmail");
    return e;
  }

  Mono<Boolean> occupied(String email) {
    return row("SELECT id FROM taska.users WHERE lower(btrim(email))=:e", Map.of("e", email))
        .hasElement();
  }

  private String code(Map<String, Object> c) {
    String seed =
        c.get("purpose")
            + "\n"
            + c.get("id")
            + "\n"
            + c.get("user_id")
            + "\n"
            + c.get("auth_version")
            + "\n"
            + c.get("contact_version")
            + "\n"
            + c.get("password_version")
            + "\n"
            + c.get("pending_email")
            + "\n"
            + instant(c, "expires_at");
    Set<String> previous = new HashSet<>();
    String result = "";
    for (int revision = 0; revision <= n(c, "revision"); revision++) {
      int counter = 0;
      do {
        byte[] raw =
            Base64.getUrlDecoder()
                .decode(
                    keys.mac((String) c.get("key_id"), seed + "\n" + revision + "\n" + counter++));
        result =
            String.format(
                Locale.ROOT,
                "%08d",
                Long.remainderUnsigned(java.nio.ByteBuffer.wrap(raw).getLong(), 100_000_000L));
      } while (previous.contains(result));
      previous.add(result);
    }
    return result;
  }

  String codeHash(Map<String, Object> c, String candidate) {
    return keys.mac(
        (String) c.get("key_id"),
        "EMAIL_CODE_HASH\n" + c.get("id") + "\n" + c.get("revision") + "\n" + candidate);
  }

  private EmailChangeChallenge view(Map<String, Object> c) {
    String e = (String) c.get("pending_email");
    int at = e.indexOf('@');
    return EmailChangeChallenge.newBuilder()
        .setChallengeId(c.get("id").toString())
        .setPurpose((String) c.get("purpose"))
        .setExpiresAt(instant(c, "expires_at").toString())
        .setDelivery("EMAIL")
        .setMaskedDestination(e.substring(0, 1) + "***" + e.substring(at))
        .setRetryAfterSeconds(retryAfter(c))
        .setResendsRemaining(Math.max(0, 3 - (int) n(c, "revision")))
        .build();
  }

  private int retryAfter(Map<String, Object> c) {
    Duration remaining = Duration.between(now(), instant(c, "sent_at").plusSeconds(60));
    return remaining.isNegative() || remaining.isZero()
        ? 0
        : Math.toIntExact(remaining.getSeconds() + (remaining.getNano() == 0 ? 0 : 1));
  }

  private record Reauthentication(Map<String, Object> user, Map<String, Object> credential) {
    @Override
    public String toString() {
      return "Reauthentication[redacted]";
    }
  }

  private Mono<Reauthentication> checkPassword(UUID actor, UUID session, String password) {
    return own(actor, session, false)
        .flatMap(
            user ->
                credential(actor)
                    .flatMap(
                        credential ->
                            reauth(user, credential, password)
                                .flatMap(
                                    valid ->
                                        valid
                                            ? Mono.just(new Reauthentication(user, credential))
                                            : Mono.error(
                                                credential.isEmpty()
                                                    ? error("REAUTHENTICATION_REQUIRED")
                                                    : invalid(
                                                        "currentPassword",
                                                        password == null || password.isBlank()
                                                            ? "REQUIRED"
                                                            : password.length() > 512
                                                                ? "FORMAT"
                                                                : "MISMATCH")))));
  }

  // The caller already holds the account row lock and has completed reauthentication.
  // An unverified current address can be proved without performing a contact change.
  private boolean currentUnverified(Map<String, Object> user, String target) {
    return "USER".equals(user.get("global_role"))
        && target.equals(((String) user.get("email")).strip().toLowerCase(Locale.ROOT))
        && !Objects.equals(user.get("contact_version"), user.get("free_verified_contact_version"));
  }

  private Mono<Void> markFreeVerified(UUID actor, String target) {
    return db.sql(
            """
            UPDATE taska.users SET free_verified_contact_version=contact_version
             WHERE id=:u AND global_role='USER' AND lower(btrim(email))=:e
               AND account_deleted_at IS NULL
            """)
        .bind("u", actor)
        .bind("e", target)
        .fetch()
        .rowsUpdated()
        .filter(count -> count == 1)
        .switchIfEmpty(Mono.error(error("SESSION_REQUIRED")))
        .then();
  }

  private Mono<Result> issueChecked(
      UUID actor,
      Map<String, Object> current,
      String target,
      String password,
      Reauthentication check) {
    return credential(actor)
        .flatMap(
            fresh -> {
              for (String version : List.of("auth_version", "contact_version", "password_version"))
                if (n(current, version) != n(check.user(), version))
                  return Mono.just(Result.invalid("currentPassword", "REAUTH_REQUIRED"));
              if (!Objects.equals(check.credential().get("secret_hash"), fresh.get("secret_hash")))
                return Mono.just(Result.invalid("currentPassword", "REAUTH_REQUIRED"));
              // A social proof can age while waiting for the account lock; password work is not
              // repeated.
              Mono<Boolean> currentProof =
                  fresh.isEmpty() ? reauth(current, fresh, password) : Mono.just(true);
              return currentProof.flatMap(
                  valid -> {
                    if (!valid) return Mono.just(Result.fail("REAUTHENTICATION_REQUIRED"));
                    if (currentUnverified(current, target)) return issue(actor, current, target);
                    return lock("email/" + target)
                        .then(occupied(target))
                        .flatMap(
                            taken ->
                                taken
                                    ? Mono.just(Result.fail("EMAIL_IN_USE"))
                                    : issue(actor, current, target));
                  });
            });
  }

  private Mono<Void> admitStart(UUID actor, String ip) {
    // These counters commit before password work, including refused re-auth requests.
    return bucket("ip", ip, 5, Duration.ofMinutes(1))
        .flatMap(
            admitted ->
                admitted
                    ? bucket("account", actor.toString(), 10, Duration.ofHours(1))
                    : Mono.just(false))
        .flatMap(admitted -> admitted ? Mono.empty() : Mono.error(error("RATE_LIMITED")));
  }

  public Mono<EmailChangeChallenge> start(
      UUID actor, UUID session, String raw, String password, String ip, UUID key) {
    return Mono.defer(
        () -> {
          keys.require();
          String target = email(raw);
          if (ip == null || ip.isBlank() || ip.length() > 128 || key == null)
            throw invalid("request");
          String body = target + "\n" + (password == null ? "" : password);
          // A retained result survives rate-window exhaustion and does not issue another proof.
          Mono<Result> retained =
              lock("key/" + key)
                  .then(own(actor, session, false))
                  .then(replay(key, "START", actor, body))
                  .as(tx::transactional);
          return retained
              .switchIfEmpty(
                  Mono.defer(
                      () ->
                          admitStart(actor, ip)
                              .then(checkPassword(actor, session, password))
                              .flatMap(
                                  check ->
                                      command(
                                          actor,
                                          session,
                                          key,
                                          "START",
                                          body,
                                          current ->
                                              issueChecked(
                                                  actor, current, target, password, check)))))
              .flatMap(result -> unwrap(result, java.util.function.Function.identity()));
        });
  }

  private Mono<Result> issue(UUID actor, Map<String, Object> user, String target) {
    return issue(actor, user, target, "CHANGE_EMAIL");
  }

  Mono<Result> issue(UUID actor, Map<String, Object> user, String target, String purpose) {
    UUID id = UUID.randomUUID();
    Instant now = now();
    var c = new HashMap<String, Object>();
    c.put("id", id);
    c.put("purpose", purpose);
    c.put("user_id", actor);
    c.put("pending_email", target);
    c.put("revision", 0);
    c.put("key_id", keys.activeId());
    for (String k : List.of("auth_version", "contact_version", "password_version"))
      c.put(k, n(user, k));
    c.put("expires_at", time(now.plusSeconds(600)));
    c.put("sent_at", time(now));
    var bindings = new HashMap<String, Object>(c);
    bindings.put("old", user.get("email"));
    bindings.put("hash", codeHash(c, code(c)));
    bindings.put("now", time(now));
    return exec(
            "UPDATE taska.email_change_challenges SET revoked_at=:now WHERE user_id=:u AND used_at"
                + " IS NULL AND revoked_at IS NULL",
            Map.of("u", actor, "now", time(now)))
        .then(
            exec(
                "INSERT INTO"
                    + " taska.email_change_challenges(id,purpose,user_id,pending_email,old_email,auth_version,contact_version,password_version,key_id,revision,code_hash,created_at,expires_at,sent_at)"
                    + " VALUES(:id,:purpose,:user_id,:pending_email,:old,:auth_version,:contact_version,"
                    + ":password_version,:key_id,:revision,:hash,:now,:expires_at,:sent_at)",
                bindings))
        .then(privateEvent(actor, id, purpose, 0, now.plusSeconds(600)))
        .thenReturn(new Result("", "", view(c)));
  }

  private Mono<Map<String, Object>> challenge(UUID actor, UUID id) {
    return row(
        "SELECT * FROM taska.email_change_challenges WHERE id=:id AND user_id=:u AND"
            + " purpose='CHANGE_EMAIL' FOR UPDATE",
        Map.of("id", id, "u", actor));
  }

  Result inactive(Map<String, Object> c, Map<String, Object> u) {
    if (c.get("used_at") != null || c.get("revoked_at") != null)
      return Result.fail("RESOURCE_NOT_FOUND");
    if (!now().isBefore(instant(c, "expires_at")) || n(c, "attempts") >= 5)
      return Result.fail("CONFIRMATION_EXPIRED");
    for (String k : List.of("auth_version", "contact_version", "password_version"))
      if (n(c, k) != n(u, k)) return Result.fail("RESOURCE_NOT_FOUND");
    return null;
  }

  public Mono<Void> confirm(UUID actor, UUID session, UUID id, String code, UUID key) {
    return Mono.defer(
        () -> {
          keys.require();
          if (code == null || code.isBlank()) throw invalid("code", "REQUIRED");
          if (!code.matches("[0-9]{8}")) throw invalid("code");
          return command(
                  actor,
                  session,
                  key,
                  "CONFIRM",
                  id + "\n" + code,
                  u ->
                      challenge(actor, id)
                          .flatMap(
                              c -> {
                                Result invalid = inactive(c, u);
                                if (invalid != null) return Mono.just(invalid);
                                if (!eq(codeHash(c, code), (String) c.get("code_hash")))
                                  return exec(
                                          "UPDATE taska.email_change_challenges SET"
                                              + " attempts=attempts+1 WHERE id=:id",
                                          Map.of("id", id))
                                      .thenReturn(
                                          n(c, "attempts") == 4
                                              ? Result.fail("CONFIRMATION_EXPIRED")
                                              : Result.invalid("code"));
                                String target = (String) c.get("pending_email");
                                if (!Objects.equals(c.get("old_email"), u.get("email")))
                                  return Mono.just(Result.fail("RESOURCE_NOT_FOUND"));
                                if (currentUnverified(u, target))
                                  return markFreeVerified(actor, target)
                                      .then(
                                          exec(
                                              "UPDATE taska.email_change_challenges SET"
                                                  + " used_at=:now WHERE id=:id",
                                              Map.of("now", time(now()), "id", id)))
                                      .thenReturn(Result.ok());
                                return lock("email/" + target)
                                    .then(occupied(target))
                                    .flatMap(
                                        taken ->
                                            taken
                                                ? Mono.just(Result.fail("EMAIL_IN_USE"))
                                                : change(actor, key, c, u)
                                                    .then(markFreeVerified(actor, target))
                                                    .thenReturn(Result.ok()));
                              })
                          .defaultIfEmpty(Result.fail("RESOURCE_NOT_FOUND")))
              .onErrorMap(
                  org.springframework.dao.DuplicateKeyException.class, e -> error("EMAIL_IN_USE"))
              .flatMap(r -> unwrap(r, c -> true))
              .then();
        });
  }

  public Mono<EmailChangeChallenge> resend(UUID actor, UUID session, UUID id, UUID key) {
    return Mono.defer(
        () -> {
          keys.require();
          return command(
                  actor,
                  session,
                  key,
                  "RESEND",
                  id.toString(),
                  u ->
                      challenge(actor, id)
                          .flatMap(
                              c -> {
                                Result invalid = inactive(c, u);
                                if (invalid != null) return Mono.just(invalid);
                                if (n(c, "revision") >= 3)
                                  return Mono.just(
                                      Result.limited(Map.of("reason", "RESEND_LIMIT")));
                                int retry = retryAfter(c);
                                if (retry > 0)
                                  return Mono.just(
                                      Result.limited(
                                          Map.of("retryAfterSeconds", Integer.toString(retry))));
                                var next = new HashMap<>(c);
                                next.put("revision", (int) n(c, "revision") + 1);
                                next.put("sent_at", time(now()));
                                return exec(
                                        "UPDATE taska.email_change_challenges SET"
                                            + " revision=:r,sent_at=:now,code_hash=:hash WHERE"
                                            + " id=:id",
                                        Map.of(
                                            "r",
                                            next.get("revision"),
                                            "now",
                                            next.get("sent_at"),
                                            "hash",
                                            codeHash(next, code(next)),
                                            "id",
                                            id))
                                    .then(
                                        privateEvent(
                                            actor,
                                            id,
                                            "CHANGE_EMAIL",
                                            (int) n(next, "revision"),
                                            instant(c, "expires_at")))
                                    .thenReturn(new Result("", "", view(next)));
                              })
                          .defaultIfEmpty(Result.fail("RESOURCE_NOT_FOUND")))
              .flatMap(r -> unwrap(r, java.util.function.Function.identity()));
        });
  }

  private Mono<Void> privateEvent(
      UUID actor, UUID ref, String purpose, int revision, Instant expires) {
    return exec(
        "INSERT INTO"
            + " taska.email_change_outbox(id,user_id,secret_ref,kind,revision,created_at,expires_at)"
            + " VALUES(:id,:u,:ref,:kind,:r,:now,:expires)",
        Map.of(
            "id",
            UUID.randomUUID(),
            "u",
            actor,
            "ref",
            ref,
            "kind",
            purpose,
            "r",
            revision,
            "now",
            time(now()),
            "expires",
            time(expires)));
  }

  Mono<Void> change(UUID actor, UUID key, Map<String, Object> c, Map<String, Object> user) {
    Instant now = now();
    UUID event = UUID.randomUUID();
    var notice =
        new ru.taska.event.TaskaEvent(
            event,
            ru.taska.event.EventScopeKind.GLOBAL_USER,
            null,
            actor,
            "User",
            actor,
            "UserEmailChanged",
            JSON.valueToTree(
                Map.of(
                    "userId", actor.toString(), "contactVersion", n(user, "contact_version") + 1)),
            key.toString(),
            now,
            "auth-service",
            ru.taska.event.TaskaEventContract.SCHEMA_VERSION);
    return db.sql(
            "SELECT"
                + " set_config('taska.email_change_event_id',:event,true),set_config('taska.email_change_request_id',:key,true),set_config('taska.email_change_occurred_at',:occurred,true)")
        .bind("event", event.toString())
        .bind("key", key.toString())
        .bind("occurred", now.toString())
        .fetch()
        .all()
        .then()
        .then(
            exec(
                "UPDATE taska.users SET email=:e,contact_version=contact_version+1,updated_at=:now"
                    + " WHERE id=:u",
                Map.of("e", c.get("pending_email"), "now", time(now), "u", actor)))
        .then(
            db.sql(
                    "SELECT"
                        + " set_config('taska.email_change_event_id','',true),set_config('taska.email_change_request_id','',true),set_config('taska.email_change_occurred_at','',true)")
                .fetch()
                .all()
                .then())
        .then(
            exec(
                "UPDATE taska.email_change_challenges SET used_at=:now WHERE id=:id",
                Map.of("now", time(now), "id", c.get("id"))))
        .then(
            privateEvent(
                actor,
                (UUID) c.get("id"),
                "EMAIL_CHANGE_SECURITY",
                (int) n(c, "revision"),
                now.plus(Duration.ofDays(7))))
        .then(
            exec(
                "INSERT INTO"
                    + " taska.email_change_outbox(id,user_id,kind,revision,event_json,created_at,expires_at)"
                    + " VALUES(:id,:u,'EMAIL_CHANGED',0,:json,:now,:expires)",
                Map.of(
                    "id",
                    event,
                    "u",
                    actor,
                    "json",
                    JSON.writeValueAsString(notice),
                    "now",
                    time(now),
                    "expires",
                    time(now.plus(Duration.ofDays(7))))));
  }

  public Mono<PreparedPrivateDelivery> prepare(PreparePrivateDeliveryRequest q) {
    return Mono.defer(
        () -> {
          var base =
              PreparedPrivateDelivery.newBuilder()
                  .setDeliveryId(q.getDeliveryId())
                  .setEventId(q.getEventId())
                  .setIdentityId(q.getIdentityId())
                  .setSecretRef(q.getSecretRef())
                  .setPurpose(q.getPurpose());
          if (!q.getIdentityId().equals(q.getSecretRef())
              || !Set.of(
                      PrivateDeliveryPurpose.CHANGE_EMAIL,
                      PrivateDeliveryPurpose.ADMIN_EMAIL_ENROLLMENT,
                      PrivateDeliveryPurpose.EMAIL_CHANGE_SECURITY)
                  .contains(q.getPurpose())) return Mono.just(base.build());
          UUID ref = UUID.fromString(q.getSecretRef()), event = UUID.fromString(q.getEventId());
          return row(
                  "SELECT c.*,u.status,u.global_role,u.auth_version AS"
                      + " current_auth,u.contact_version AS current_contact,u.password_version AS"
                      + " current_password,o.kind,o.revision AS event_revision,o.expires_at AS"
                      + " delivery_expires FROM taska.email_change_challenges c JOIN taska.users u"
                      + " ON u.id=c.user_id JOIN taska.email_change_outbox o ON o.secret_ref=c.id"
                      + " WHERE c.id=:id AND o.id=:e AND o.kind=:kind",
                  Map.of("id", ref, "e", event, "kind", q.getPurpose().name()))
              .map(
                  c -> {
                    Instant now = now();
                    if (!now.isBefore(instant(c, "delivery_expires"))) return base.build();
                    boolean security =
                        q.getPurpose() == PrivateDeliveryPurpose.EMAIL_CHANGE_SECURITY;
                    if (security) {
                      if (c.get("used_at") == null) return base.build();
                    } else {
                      if (c.get("used_at") != null
                          || c.get("revoked_at") != null
                          || n(c, "attempts") >= 5
                          || !now.isBefore(instant(c, "expires_at"))
                          || !Set.of("ACTIVE", "LOCKED").contains(c.get("status"))
                          || (q.getPurpose() == PrivateDeliveryPurpose.ADMIN_EMAIL_ENROLLMENT
                              ? !"GLOBAL_ADMIN".equals(c.get("global_role"))
                                  || !"ACTIVE".equals(c.get("status"))
                              : "GLOBAL_ADMIN".equals(c.get("global_role")))
                          || !q.getPurpose().name().equals(c.get("purpose"))
                          || n(c, "auth_version") != n(c, "current_auth")
                          || n(c, "contact_version") != n(c, "current_contact")
                          || n(c, "password_version") != n(c, "current_password")
                          || n(c, "revision") != n(c, "event_revision")) return base.build();
                      keys.require();
                      String proof = code(c);
                      if (!eq(codeHash(c, proof), (String) c.get("code_hash"))) return base.build();
                      base.setSecret(proof);
                    }
                    return base.setActive(true)
                        .setEmail((String) c.get(security ? "old_email" : "pending_email"))
                        .setExpiresAt(instant(c, "delivery_expires").toString())
                        .setValidUntil(now.plusSeconds(5).toString())
                        .build();
                  })
              .defaultIfEmpty(base.build());
        });
  }

  public Mono<Void> cleanup() {
    return exec(
            "DELETE FROM taska.email_change_receipts WHERE id IN (SELECT id FROM"
                + " taska.email_change_receipts WHERE expires_at<:now LIMIT 1000)",
            Map.of("now", time(now())))
        .then(
            exec(
                "DELETE FROM taska.email_change_challenges WHERE id IN (SELECT id FROM"
                    + " taska.email_change_challenges WHERE expires_at<:cutoff LIMIT 1000)",
                Map.of("cutoff", time(now().minus(Duration.ofDays(8))))))
        .then(
            exec(
                "DELETE FROM taska.email_change_outbox WHERE id IN (SELECT id FROM"
                    + " taska.email_change_outbox WHERE expires_at<:cutoff LIMIT 1000)",
                Map.of("cutoff", time(now().minus(Duration.ofDays(30))))));
  }
}
