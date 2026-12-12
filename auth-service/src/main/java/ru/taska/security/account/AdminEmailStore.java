package ru.taska.security.account;

import java.time.*;
import java.util.*;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.EmailChangeChallenge;

/** Existing GA only. Authorization and target locks precede receipts and all effects. */
@Component
@ConditionalOnProperty(name = "taska.b2b.sessions.enabled", havingValue = "true")
public class AdminEmailStore {
  public record Authority(String initiator, UUID actor, UUID session) {}

  private final DatabaseClient db;
  private final TransactionalOperator tx;
  private final EmailChangeStore email;
  private final Clock clock;

  @org.springframework.beans.factory.annotation.Autowired
  public AdminEmailStore(
      DatabaseClient db,
      @org.springframework.beans.factory.annotation.Qualifier("transactionalOperator")
          TransactionalOperator tx,
      EmailChangeStore email) {
    this(db, tx, email, Clock.systemUTC());
  }

  AdminEmailStore(
      DatabaseClient db, TransactionalOperator tx, EmailChangeStore email, Clock clock) {
    this.db = db;
    this.tx = tx;
    this.email = email;
    this.clock = clock;
  }

  private Mono<Map<String, Object>> row(String sql, Map<String, ?> bindings) {
    var q = db.sql(sql);
    for (var e : bindings.entrySet()) q = q.bind(e.getKey(), e.getValue());
    return q.fetch().one();
  }

  private Mono<Void> exec(String sql, Map<String, ?> bindings) {
    var q = db.sql(sql);
    for (var e : bindings.entrySet()) q = q.bind(e.getKey(), e.getValue());
    return q.fetch().rowsUpdated().then();
  }

  private Mono<Map<String, Object>> authorize(Authority a, UUID target) {
    // Lock account rows in the same order for concurrent cross-admin recovery.
    var ids = new TreeSet<UUID>();
    ids.add(target);
    if (a.actor() != null) ids.add(a.actor());
    return reactor.core.publisher.Flux.fromIterable(ids)
        .concatMap(id -> row("SELECT id FROM taska.users WHERE id=:u FOR UPDATE", Map.of("u", id)))
        .then(
            Mono.defer(
                () -> {
                  Mono<Void> authority;
                  if (a.actor() == null) {
                    authority =
                        a.initiator().equals("service:taska-operator") && a.session() == null
                            ? Mono.empty()
                            : Mono.error(EmailChangeStore.error("OPERATOR_REQUIRED"));
                  } else {
                    if (a.actor().equals(target)
                        || !a.initiator().equals("user:" + a.actor())
                        || a.session() == null)
                      return Mono.error(EmailChangeStore.error("OPERATOR_REQUIRED"));
                    authority =
                        row(
                                """
                                SELECT u.id FROM taska.users u JOIN taska.web_sessions w ON w.user_id=u.id
                                WHERE u.id=:u AND u.global_role='GLOBAL_ADMIN' AND u.status='ACTIVE'
                                  AND u.email_verified_at IS NOT NULL AND w.id=:s AND w.state='ACTIVE'
                                  AND w.revoked_at IS NULL AND w.expires_at>:now AND w.auth_version=u.auth_version
                                  AND w.assurance='ADMIN_EMAIL_MFA'
                                """,
                                Map.of(
                                    "u",
                                    a.actor(),
                                    "s",
                                    a.session(),
                                    "now",
                                    clock.instant().atOffset(ZoneOffset.UTC)))
                            .switchIfEmpty(Mono.error(EmailChangeStore.error("OPERATOR_REQUIRED")))
                            .then();
                  }
                  return authority
                      .then(
                          row(
                              "SELECT * FROM taska.users WHERE id=:u AND global_role='GLOBAL_ADMIN'"
                                  + " AND status='ACTIVE'",
                              Map.of("u", target)))
                      .switchIfEmpty(Mono.error(EmailChangeStore.error("RESOURCE_NOT_FOUND")));
                }));
  }

  private Mono<Void> audit(
      UUID key,
      UUID target,
      UUID challenge,
      Authority a,
      String reason,
      String operation,
      String result) {
    return exec(
        """
        INSERT INTO taska.admin_email_audit(id,target_id,challenge_id,initiator,reason,operation,result)
        VALUES(:id,:u,:c,:actor,:reason,:op,:result)
        """,
        Map.of(
            "id",
            key,
            "u",
            target,
            "c",
            challenge,
            "actor",
            a.initiator(),
            "reason",
            reason,
            "op",
            operation,
            "result",
            result));
  }

  public Mono<EmailChangeChallenge> start(
      Authority a, UUID target, String raw, String reason, UUID key) {
    return Mono.defer(
        () -> {
          if (reason == null || !reason.matches("[A-Za-z0-9][A-Za-z0-9 ._:/#-]{2,511}"))
            return Mono.error(EmailChangeStore.error("VALIDATION_FAILED"));
          String destination = EmailChangeStore.email(raw);
          String body = a.initiator() + "\n" + target + "\n" + destination + "\n" + reason;
          return email
              .lock("key/" + key)
              .then(authorize(a, target))
              .flatMap(
                  user ->
                      email
                          .replay(key, "ADMIN_START", target, body)
                          .switchIfEmpty(
                              Mono.defer(
                                  () ->
                                      email
                                          .lock("email/" + destination)
                                          .then(email.occupied(destination))
                                          .flatMap(
                                              taken -> {
                                                boolean same =
                                                    destination.equals(
                                                        ((String) user.get("email"))
                                                            .strip()
                                                            .toLowerCase(Locale.ROOT));
                                                if (taken && !same)
                                                  return Mono.just(
                                                      EmailChangeStore.Result.fail("EMAIL_IN_USE"));
                                                return email
                                                    .issue(
                                                        target,
                                                        user,
                                                        destination,
                                                        "ADMIN_EMAIL_ENROLLMENT")
                                                    .flatMap(
                                                        result ->
                                                            audit(
                                                                    key,
                                                                    target,
                                                                    UUID.fromString(
                                                                        result
                                                                            .challenge()
                                                                            .getChallengeId()),
                                                                    a,
                                                                    reason,
                                                                    "START",
                                                                    user.get("email_verified_at")
                                                                            == null
                                                                        ? "ENROLLMENT_ISSUED"
                                                                        : "RECOVERY_ISSUED")
                                                                .thenReturn(result));
                                              })
                                          .flatMap(
                                              result ->
                                                  email.save(
                                                      key, "ADMIN_START", target, body, result)))))
              .as(tx::transactional)
              .flatMap(r -> email.unwrap(r, java.util.function.Function.identity()));
        });
  }

  public Mono<Void> confirm(Authority a, UUID target, UUID challenge, String code, UUID key) {
    return Mono.defer(
        () -> {
          if (code == null || !code.matches("[0-9]{8}"))
            return Mono.error(EmailChangeStore.error("VALIDATION_FAILED"));
          String body = a.initiator() + "\n" + target + "\n" + challenge + "\n" + code;
          return email
              .lock("key/" + key)
              .then(authorize(a, target))
              .flatMap(
                  user ->
                      email
                          .replay(key, "ADMIN_CONFIRM", target, body)
                          .switchIfEmpty(
                              Mono.defer(
                                  () ->
                                      row(
                                              """
                                              SELECT c.*,a.reason FROM taska.email_change_challenges c JOIN taska.admin_email_audit a
                                                ON a.challenge_id=c.id AND a.operation='START'
                                              WHERE c.id=:c AND c.user_id=:u AND c.purpose='ADMIN_EMAIL_ENROLLMENT'
                                                AND a.initiator=:actor FOR UPDATE OF c
                                              """,
                                              Map.of(
                                                  "c",
                                                  challenge,
                                                  "u",
                                                  target,
                                                  "actor",
                                                  a.initiator()))
                                          .flatMap(
                                              c -> {
                                                var invalid = email.inactive(c, user);
                                                if (invalid != null) return Mono.just(invalid);
                                                if (!java.security.MessageDigest.isEqual(
                                                    email
                                                        .codeHash(c, code)
                                                        .getBytes(
                                                            java.nio.charset.StandardCharsets
                                                                .US_ASCII),
                                                    ((String) c.get("code_hash"))
                                                        .getBytes(
                                                            java.nio.charset.StandardCharsets
                                                                .US_ASCII)))
                                                  return exec(
                                                          "UPDATE taska.email_change_challenges SET"
                                                              + " attempts=attempts+1 WHERE id=:c",
                                                          Map.of("c", challenge))
                                                      .then(
                                                          audit(
                                                              key,
                                                              target,
                                                              challenge,
                                                              a,
                                                              (String) c.get("reason"),
                                                              "CONFIRM",
                                                              "CODE_MISMATCH"))
                                                      .thenReturn(
                                                          EmailChangeStore.Result.fail(
                                                              "VALIDATION_FAILED"));
                                                String destination =
                                                    (String) c.get("pending_email");
                                                return email
                                                    .lock("email/" + destination)
                                                    .then(
                                                        row(
                                                                "SELECT id FROM taska.users WHERE"
                                                                    + " lower(btrim(email))=:e AND"
                                                                    + " id<>:u",
                                                                Map.of(
                                                                    "e", destination, "u", target))
                                                            .hasElement())
                                                    .flatMap(
                                                        taken -> {
                                                          if (taken)
                                                            return Mono.just(
                                                                EmailChangeStore.Result.fail(
                                                                    "EMAIL_IN_USE"));
                                                          return email
                                                              .change(target, key, c, user)
                                                              .then(
                                                                  exec(
                                                                      "UPDATE taska.users SET"
                                                                          + " email_verified_at=now(),auth_version=auth_version+1"
                                                                          + " WHERE id=:u",
                                                                      Map.of("u", target)))
                                                              .then(revoke(target))
                                                              .then(
                                                                  audit(
                                                                      key,
                                                                      target,
                                                                      challenge,
                                                                      a,
                                                                      (String) c.get("reason"),
                                                                      "CONFIRM",
                                                                      "SUCCEEDED"))
                                                              .thenReturn(
                                                                  EmailChangeStore.Result.ok());
                                                        });
                                              })
                                          .defaultIfEmpty(
                                              EmailChangeStore.Result.fail("RESOURCE_NOT_FOUND"))
                                          .flatMap(
                                              result ->
                                                  email.save(
                                                      key,
                                                      "ADMIN_CONFIRM",
                                                      target,
                                                      body,
                                                      result)))))
              .as(tx::transactional)
              .onErrorMap(
                  org.springframework.dao.DuplicateKeyException.class,
                  e -> EmailChangeStore.error("EMAIL_IN_USE"))
              .flatMap(r -> email.unwrap(r, c -> true))
              .then();
        });
  }

  private Mono<Void> revoke(UUID user) {
    Map<String, ?> b = Map.of("u", user);
    return exec(
            "UPDATE taska.email_change_challenges SET revoked_at=now() WHERE user_id=:u AND used_at"
                + " IS NULL AND revoked_at IS NULL",
            b)
        .then(
            exec(
                "UPDATE taska.web_sessions SET state='REVOKED',revoked_at=now() WHERE user_id=:u"
                    + " AND revoked_at IS NULL",
                b))
        .then(
            exec(
                "UPDATE taska.tenant_sessions SET revoked_at=now(),version=version+1 WHERE"
                    + " user_id=:u AND revoked_at IS NULL",
                b))
        .then(
            exec(
                "UPDATE taska.refresh_tokens SET revoked_at=now() WHERE user_id=:u AND revoked_at"
                    + " IS NULL",
                b))
        .then(
            exec(
                "UPDATE taska.integration_grants SET revoked_at=now(),version=version+1 WHERE"
                    + " user_id=:u AND revoked_at IS NULL",
                b))
        .then(
            exec(
                "UPDATE taska.password_recovery_tokens SET revoked_at=now() WHERE user_id=:u AND"
                    + " revoked_at IS NULL",
                b))
        .then(
            exec(
                "UPDATE taska.confirmation_challenges SET consumed_at=now(),enqueue_after=NULL"
                    + " WHERE user_id=:u AND consumed_at IS NULL",
                b));
  }
}
