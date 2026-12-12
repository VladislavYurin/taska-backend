package ru.taska.security.account;

import static ru.taska.exception.DomainStatus.*;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.*;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;

/** Account state and accepted commands are stored together. No profile is returned or logged. */
@Component
@ConditionalOnProperty(name = "taska.b2b.sessions.enabled", havingValue = "true")
final class GlobalAccountStore {
  private final DatabaseClient db;
  private final TransactionalOperator tx;

  GlobalAccountStore(
      DatabaseClient db,
      @org.springframework.beans.factory.annotation.Qualifier("transactionalOperator")
          TransactionalOperator tx) {
    this.db = db;
    this.tx = tx;
  }

  static DomainException error(DomainStatus status, String code) {
    return new DomainException(status, code, Map.of("code", code));
  }

  static UUID uuid(String text) {
    try {
      UUID id = UUID.fromString(text);
      if (id.toString().equals(text)) return id;
    } catch (IllegalArgumentException ignored) {
    }
    throw error(INVALID_ARGUMENT, "VALIDATION_FAILED");
  }

  static long version(String text) {
    try {
      long n = Long.parseLong(text);
      if (n > 0 && Long.toString(n).equals(text)) return n;
    } catch (NumberFormatException ignored) {
    }
    throw error(INVALID_ARGUMENT, "VALIDATION_FAILED");
  }

  record Actor(UUID id, UUID credential, long generation, UUID grant, long grantVersion) {}

  static Actor actor(TrustedTenantContext c, String action) {
    if (!"api-gateway".equals(c.getIssuerService())
        || !"auth-service".equals(c.getAudienceService())
        || !c.getAction().equals(action)
        || !c.hasActorUserId()
        || !c.hasCredentialId()
        || c.hasTenantId()
        || c.hasMembershipGeneration()
        || c.hasServiceIdentity()
        || c.hasServicePurpose()) throw error(PERMISSION_DENIED, "SCOPE_DENIED");
    UUID actor = uuid(c.getActorUserId()), credential = uuid(c.getCredentialId());
    long generation = version(c.getActorGeneration());
    if (c.getCredentialKind() == CredentialKind.CREDENTIAL_KIND_WEB_GLOBAL
        && c.hasSessionId()
        && c.getSessionId().equals(c.getCredentialId())
        && !c.hasGrantId()
        && !c.hasGrantGeneration()
        && !c.hasAdministrativeScope()
        && !c.hasAdministrativeLevel()
        && !c.getManageGlobalAccounts()
        && c.getScopesList().equals(List.of("account:write")))
      return new Actor(actor, credential, generation, null, 0);
    if ((c.getCredentialKind() == CredentialKind.CREDENTIAL_KIND_ADMIN_PAT
            || c.getCredentialKind() == CredentialKind.CREDENTIAL_KIND_ADMIN_OAUTH)
        && !c.hasSessionId()
        && c.hasGrantId()
        && c.hasGrantGeneration()
        && c.getAdministrativeScope().getKind() == AdminScope.KindValue.KIND_PLATFORM
        && c.getAdministrativeScope().getTenantIdsCount() == 0
        && c.getAdministrativeLevel() == AdminGrant.LevelValue.LEVEL_MODIFY
        && c.getManageGlobalAccounts()
        && c.getScopesList().equals(List.of("accounts:manage")))
      return new Actor(
          actor, credential, generation, uuid(c.getGrantId()), version(c.getGrantGeneration()));
    throw error(PERMISSION_DENIED, "SCOPE_DENIED");
  }

  private Mono<Void> authorize(Actor a) {
    // The transport verifies the live credential. Recheck account/session or the exact
    // grant under lock so demotion and revocation cannot race the receipt lookup.
    var check =
        a.grant() == null
            ? db.sql(
                    """
                    SELECT u.id FROM taska.users u JOIN taska.web_sessions w ON w.user_id=u.id
                    WHERE u.id=:actor AND u.status='ACTIVE' AND u.global_role='GLOBAL_ADMIN'
                      AND u.auth_version=:generation AND u.account_deleted_at IS NULL
                      AND w.id=:credential AND w.state='ACTIVE' AND w.auth_version=u.auth_version
                      AND w.assurance='ADMIN_EMAIL_MFA' AND w.expires_at>clock_timestamp() AND w.revoked_at IS NULL
                    FOR SHARE OF w
                    """)
                .bind("credential", a.credential())
            : db.sql(
                    """
                    SELECT u.id FROM taska.users u JOIN taska.integration_grants g ON g.user_id=u.id
                    WHERE u.id=:actor AND u.status='ACTIVE' AND u.global_role='GLOBAL_ADMIN'
                      AND u.auth_version=:generation AND u.account_deleted_at IS NULL
                      AND g.id=:grant AND g.version=:grantVersion AND g.kind='ADMIN'
                      AND g.scope_type='PLATFORM' AND g.tenant_id IS NULL AND g.access_level='MODIFY'
                      AND 'ACCOUNT_ADMIN'=ANY(g.permissions) AND g.revoked_at IS NULL
                      AND (g.expires_at IS NULL OR g.expires_at>clock_timestamp())
                    FOR SHARE OF g
                    """)
                .bind("grant", a.grant())
                .bind("grantVersion", a.grantVersion());
    return check
        .bind("actor", a.id())
        .bind("generation", a.generation())
        .fetch()
        .one()
        .switchIfEmpty(Mono.error(error(PERMISSION_DENIED, "SCOPE_DENIED")))
        .then();
  }

  Mono<Void> lock(Actor a, UUID target, boolean write) {
    // Serialize the last-admin decision even for two unrelated targets.
    Mono<Void> fence = write ? db.sql("SELECT pg_advisory_xact_lock(485,1)").then() : Mono.empty();
    return fence
        .then(
            db.sql(
                    "SELECT id FROM taska.users WHERE id IN (:actor,:target) ORDER BY id "
                        + (write ? "FOR UPDATE" : "FOR SHARE"))
                .bind("actor", a.id())
                .bind("target", target)
                .fetch()
                .all()
                .then())
        .then(Mono.defer(() -> authorize(a)));
  }

  private static AdminAccount view(UUID id, String role, String status, long version) {
    return AdminAccount.newBuilder()
        .setUserId(id.toString())
        .setRole(AdminAccount.RoleValue.valueOf("ROLE_" + role))
        .setState(AdminAccount.StateValue.valueOf("STATE_" + status))
        .setVersion(Long.toString(version))
        .build();
  }

  Mono<AdminAccount> current(UUID target) {
    return db.sql(
            """
            SELECT global_role, account_version,
              CASE WHEN account_deleted_at IS NOT NULL THEN 'DELETED' ELSE status END AS state
            FROM taska.users WHERE id=:target
            """)
        .bind("target", target)
        .map(
            (r, m) ->
                view(
                    target,
                    r.get("global_role", String.class),
                    r.get("state", String.class),
                    r.get("account_version", Long.class)))
        .one()
        .switchIfEmpty(Mono.error(error(NOT_FOUND, "RESOURCE_NOT_FOUND")));
  }

  Mono<AdminAccount> read(TrustedTenantContext claims, UUID target) {
    return Mono.defer(
        () -> {
          var a = actor(claims, "getGlobalAccount");
          return tx.transactional(lock(a, target, false).then(current(target)));
        });
  }

  static byte[] digest(UUID target, com.google.protobuf.MessageLite payload, long expected) {
    try {
      var hash = MessageDigest.getInstance("SHA-256");
      hash.update((target + "/" + expected + "/").getBytes(StandardCharsets.UTF_8));
      return hash.digest(payload.toByteArray());
    } catch (java.security.NoSuchAlgorithmException impossible) {
      throw new IllegalStateException(impossible);
    }
  }

  Mono<AdminAccount> change(
      TrustedTenantContext claims,
      UUID target,
      AdminAccountRequest payload,
      MutationOptions mutation) {
    return Mono.defer(
        () -> {
          var a = actor(claims, "changeGlobalAccount");
          if (!payload.getConfirmed()
              || payload.getReason().isBlank()
              || payload.getReason().length() > 1000
              || payload.getReason().indexOf(0) >= 0
              || payload.getActionValue() < 1
              || payload.getActionValue() > 4
              || !payload.getUnknownFields().asMap().isEmpty()
              || !mutation.getUnknownFields().asMap().isEmpty())
            throw error(INVALID_ARGUMENT, "VALIDATION_FAILED");
          if (!mutation.hasExpectedVersion()) throw error(FAILED_PRECONDITION, "VERSION_CONFLICT");
          UUID key = uuid(mutation.getIdempotencyKey());
          long expected = version(mutation.getExpectedVersion());
          var hash = digest(target, payload, expected);
          return tx.transactional(
              lock(a, target, true)
                  .then(current(target))
                  .flatMap(
                      before ->
                          replay(a, key, target, hash)
                              .switchIfEmpty(
                                  Mono.defer(
                                      () -> {
                                        if (Long.parseLong(before.getVersion()) != expected)
                                          throw error(ABORTED, "VERSION_CONFLICT");
                                        return apply(target, before, payload.getAction())
                                            .flatMap(
                                                after ->
                                                    audit(
                                                            a, key, target, payload, hash, before,
                                                            after)
                                                        .thenReturn(after));
                                      }))));
        });
  }

  private Mono<AdminAccount> replay(Actor a, UUID key, UUID target, byte[] hash) {
    return db.sql(
            """
            SELECT request_hash,result_role,result_status,result_version
            FROM taska.global_account_audit WHERE actor_id=:actor AND idempotency_key=:key
            """)
        .bind("actor", a.id())
        .bind("key", key)
        .map(
            (r, m) -> {
              if (!MessageDigest.isEqual(r.get("request_hash", byte[].class), hash))
                throw error(ABORTED, "IDEMPOTENCY_CONFLICT");
              return view(
                  target,
                  r.get("result_role", String.class),
                  r.get("result_status", String.class),
                  r.get("result_version", Long.class));
            })
        .one();
  }

  private Mono<AdminAccount> apply(
      UUID target, AdminAccount before, AdminAccountRequest.ActionValue action) {
    String role = before.getRole().name().substring(5),
        state = before.getState().name().substring(6);
    String assignment =
        switch (action) {
          case ACTION_BLOCK -> {
            if (!Set.of("ACTIVE", "INVITED").contains(state)) throw error(ABORTED, "INVALID_STATE");
            yield "blocked_from_status=status,status='BLOCKED'";
          }
          case ACTION_UNBLOCK -> {
            if (!state.equals("BLOCKED")) throw error(ABORTED, "INVALID_STATE");
            yield "status=coalesce(blocked_from_status,'INVITED'),blocked_from_status=NULL";
          }
          case ACTION_SET_USER_ROLE, ACTION_SET_GLOBAL_ADMIN_ROLE -> {
            if (!state.equals("ACTIVE")) throw error(ABORTED, "INVALID_STATE");
            boolean promote =
                action == AdminAccountRequest.ActionValue.ACTION_SET_GLOBAL_ADMIN_ROLE;
            if (role.equals("GLOBAL_ADMIN") == promote) yield null;
            yield promote ? "global_role='GLOBAL_ADMIN'" : "global_role='USER'";
          }
          default -> throw error(INVALID_ARGUMENT, "VALIDATION_FAILED");
        };
    if (assignment == null) return Mono.just(before);
    Mono<Void> integrity = protectLastAdmin(target, before);
    return integrity
        .then(
            db.sql(
                    "UPDATE taska.users SET "
                        + assignment
                        + ", auth_version=auth_version+1,updated_at=clock_timestamp() WHERE"
                        + " id=:target AND account_version=:version AND account_deleted_at IS NULL")
                .bind("target", target)
                .bind("version", Long.parseLong(before.getVersion()))
                .fetch()
                .rowsUpdated())
        .flatMap(
            n ->
                n == 1
                    ? revoke(target).then(current(target))
                    : Mono.error(error(ABORTED, "VERSION_CONFLICT")));
  }

  Mono<Void> revoke(UUID user) {
    return reactor.core.publisher.Flux.fromIterable(
            List.of(
                "UPDATE taska.web_sessions SET state='REVOKED',revoked_at=now() WHERE user_id=:u"
                    + " AND revoked_at IS NULL",
                "UPDATE taska.tenant_sessions SET revoked_at=now(),version=version+1 WHERE"
                    + " user_id=:u AND revoked_at IS NULL",
                "UPDATE taska.refresh_tokens SET revoked_at=now() WHERE user_id=:u AND revoked_at"
                    + " IS NULL",
                "UPDATE taska.integration_grants SET revoked_at=now(),version=version+1 WHERE"
                    + " user_id=:u AND revoked_at IS NULL",
                "UPDATE taska.personal_access_tokens SET"
                    + " revoked_at=now(),revoked_reason='ACCOUNT_CHANGED' WHERE user_id=:u AND"
                    + " revoked_at IS NULL",
                "UPDATE taska.password_recovery_tokens SET revoked_at=now() WHERE user_id=:u AND"
                    + " revoked_at IS NULL AND used_at IS NULL",
                "UPDATE taska.email_change_challenges SET revoked_at=now() WHERE user_id=:u AND"
                    + " revoked_at IS NULL AND used_at IS NULL",
                "UPDATE taska.confirmation_challenges SET consumed_at=now(),enqueue_after=NULL"
                    + " WHERE user_id=:u AND consumed_at IS NULL"))
        .concatMap(sql -> db.sql(sql).bind("u", user).then())
        .then();
  }

  private static String role(AdminAccount v) {
    return v.getRole().name().substring(5);
  }

  private static String state(AdminAccount v) {
    return v.getState().name().substring(6);
  }

  private Mono<Void> audit(
      Actor a,
      UUID key,
      UUID target,
      AdminAccountRequest payload,
      byte[] hash,
      AdminAccount before,
      AdminAccount after) {
    UUID operation = UUID.randomUUID();
    var saved =
        db.sql(
                """
                INSERT INTO taska.global_account_audit(id,actor_id,credential_id,target_id,action,reason,
                  idempotency_key,request_hash,previous_role,previous_status,previous_version,
                  result_role,result_status,result_version)
                VALUES(:id,:actor,:credential,:target,:action,:reason,:key,:hash,:oldRole,:oldState,:oldVersion,
                  :role,:state,:version)
                """)
            .bind("id", operation)
            .bind("actor", a.id())
            .bind("credential", a.credential())
            .bind("target", target)
            .bind("action", payload.getAction().name().substring(7))
            .bind("reason", payload.getReason())
            .bind("key", key)
            .bind("hash", hash)
            .bind("oldRole", role(before))
            .bind("oldState", state(before))
            .bind("oldVersion", Long.parseLong(before.getVersion()))
            .bind("role", role(after))
            .bind("state", state(after))
            .bind("version", Long.parseLong(after.getVersion()))
            .then();
    if (after.getState() == before.getState()) return saved;
    return saved.then(
        db.sql(
                """
                INSERT INTO taska.outbox_events(id,aggregate_type,aggregate_id,event_type,payload,request_id)
                VALUES(:id,'USER',:target,:event,jsonb_build_object('userId',:target::text,'actorUserId',:actor::text,
                  'oldStatus',:old::text,'newStatus',:new::text,'reason','ADMIN_ACTION'),:request)
                """)
            .bind("id", operation)
            .bind("target", target)
            .bind("actor", a.id())
            .bind("old", state(before))
            .bind("new", state(after))
            .bind("event", state(after).equals("BLOCKED") ? "USER_BLOCKED" : "USER_UNBLOCKED")
            .bind("request", operation.toString())
            .then());
  }

  Mono<Void> protectLastAdmin(UUID target, AdminAccount before) {
    String role = before.getRole().name().substring(5),
        state = before.getState().name().substring(6);
    Mono<Void> integrity = Mono.empty();
    if (role.equals("GLOBAL_ADMIN") && state.equals("ACTIVE"))
      integrity =
          db.sql(
                  """
                  SELECT id FROM taska.users WHERE status='ACTIVE' AND global_role='GLOBAL_ADMIN'
                    AND id<>:target AND account_deleted_at IS NULL ORDER BY id LIMIT 1 FOR SHARE
                  """)
              .bind("target", target)
              .fetch()
              .one()
              .switchIfEmpty(Mono.error(error(FAILED_PRECONDITION, "LAST_ADMIN")))
              .then();
    return integrity;
  }
}
