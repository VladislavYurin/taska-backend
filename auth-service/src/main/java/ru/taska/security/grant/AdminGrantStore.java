package ru.taska.security.grant;

import static ru.taska.exception.DomainStatus.ABORTED;
import static ru.taska.exception.DomainStatus.NOT_FOUND;
import static ru.taska.exception.DomainStatus.UNAVAILABLE;
import static ru.taska.security.grant.AdminGrantCommands.checked;
import static ru.taska.security.grant.AdminGrantCommands.denied;
import static ru.taska.security.grant.AdminGrantCommands.fail;
import static ru.taska.security.grant.AdminGrantCommands.id;
import static ru.taska.security.grant.AdminGrantCommands.invalid;
import static ru.taska.security.grant.AdminGrantCommands.version;
import ru.taska.security.grant.AdminGrantCommands.Actor;
import ru.taska.security.grant.AdminGrantCommands.Grant;

import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.Arrays;
import java.util.Base64;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import javax.crypto.Cipher;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import org.apache.commons.codec.digest.DigestUtils;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.AdminGrant;
import ru.taska.api.b2b.v1.AdminGrantCreated;
import ru.taska.api.b2b.v1.AdminGrantPage;
import ru.taska.api.b2b.v1.AdminGrantRequest;
import ru.taska.api.b2b.v1.AdminScope;
import ru.taska.api.b2b.v1.MutationOptions;
import ru.taska.api.b2b.v1.PageRequest;

@Component
@ConditionalOnProperty(name = "taska.rpc.context.enabled", havingValue = "true")
final class AdminGrantStore {
  private static final String READ =
      """
      SELECT g.id,g.user_id,d.kind,d.name,d.issued_auth_version,g.scope_type,g.access_level,g.version,g.expires_at,g.revoked_at,
        'ACCOUNT_ADMIN'=ANY(g.permissions) AS accounts,d.oauth_client_id,
        (g.revoked_at IS NULL AND g.expires_at>clock_timestamp()
          AND d.issued_auth_version=u.auth_version AND u.status='ACTIVE' AND u.global_role='GLOBAL_ADMIN'
          AND ((g.scope_type='TENANT_SET')=EXISTS(SELECT 1 FROM taska.integration_grant_tenants t WHERE t.grant_id=g.id))) AS active,
        ARRAY(SELECT tenant_id FROM taska.integration_grant_tenants t WHERE t.grant_id=g.id ORDER BY tenant_id) AS tenants
      FROM taska.integration_grants g JOIN taska.admin_integration_details d ON g.id=d.grant_id
        JOIN taska.users u ON u.id=g.user_id
      WHERE g.kind='ADMIN' AND g.user_id=:user
      """;
  private static final SecureRandom RANDOM = new SecureRandom();
  private final DatabaseClient db;
  private final TransactionalOperator tx;
  private final byte[] receiptKey;

  AdminGrantStore(
      DatabaseClient db,
      @Qualifier("transactionalOperator") TransactionalOperator tx,
      @Value("${taska.b2b.sessions.refresh-receipt-key:}") String encoded) {
    this.db = db;
    this.tx = tx;
    this.receiptKey = Base64.getDecoder().decode(encoded);
  }

  private Mono<Void> privileged(Actor actor) {
    return db.sql(
            """
            SELECT u.id FROM taska.users u JOIN taska.web_sessions w ON w.user_id=u.id
              WHERE u.id=:user AND u.status='ACTIVE' AND u.global_role='GLOBAL_ADMIN'
                AND u.auth_version=:generation AND w.auth_version=:generation AND w.id=:session
                AND w.state='ACTIVE' AND w.expires_at>clock_timestamp() AND w.revoked_at IS NULL
                AND w.assurance='ADMIN_EMAIL_MFA' FOR UPDATE OF u,w
            """)
        .bind("user", actor.id())
        .bind("session", actor.session())
        .bind("generation", actor.generation())
        .fetch()
        .one()
        .switchIfEmpty(Mono.error(denied()))
        .then();
  }

  private static AdminGrant grant(Map<String, Object> row) {
    var scope =
        AdminScope.newBuilder()
            .setKind(AdminScope.KindValue.valueOf("KIND_" + row.get("scope_type")));
    for (var tenant : (UUID[]) row.get("tenants")) scope.addTenantIds(tenant.toString());
    if (scope.getKind() == AdminScope.KindValue.KIND_PLATFORM != (scope.getTenantIdsCount() == 0))
      throw denied();
    var result = AdminGrant.newBuilder()
        .setId(row.get("id").toString())
        .setActorUserId(row.get("user_id").toString())
        .setScope(scope)
        .setName((String) row.get("name"))
        .setKind(AdminGrant.KindValue.valueOf("KIND_" + row.get("kind")))
        .setLevel(AdminGrant.LevelValue.valueOf("LEVEL_" + row.get("access_level")))
        .setManageGlobalAccounts(Boolean.TRUE.equals(row.get("accounts")))
        .setVersion(row.get("version").toString())
        .setExpiresAt(((OffsetDateTime) row.get("expires_at")).toInstant().toString())
        .setRevoked(row.get("revoked_at") != null)
        .setActive(Boolean.TRUE.equals(row.get("active")));
    if (row.get("oauth_client_id") instanceof String client) result.setOauthClientId(client);
    return result.build();
  }

  Mono<AdminGrantPage> list(Actor actor, PageRequest p) {
    int limit = p.getLimit() == 0 ? 50 : p.getLimit();
    if (limit < 1 || limit > 100 || !p.getUnknownFields().asMap().isEmpty()) throw invalid();
    var q =
        db.sql(READ + (p.hasCursor() ? " AND g.id>:cursor" : "") + " ORDER BY g.id LIMIT :limit")
            .bind("user", actor.id())
            .bind("limit", limit + 1);
    if (p.hasCursor()) q = q.bind("cursor", id(p.getCursor()));
    return tx.transactional(
        privileged(actor)
            .then(q.fetch().all().map(AdminGrantStore::grant).collectList())
            .map(
                list -> {
                  var page =
                      AdminGrantPage.newBuilder()
                          .addAllItems(list.subList(0, Math.min(limit, list.size())));
                  if (list.size() > limit) page.setNextCursor(list.get(limit - 1).getId());
                  return page.build();
                }));
  }

  private Mono<Map<String, Object>> read(Actor actor, UUID grant) {
    return db.sql(READ + " AND g.id=:id FOR UPDATE OF g,d")
        .bind("user", actor.id())
        .bind("id", grant)
        .fetch()
        .one()
        .switchIfEmpty(Mono.error(fail(NOT_FOUND, "RESOURCE_NOT_FOUND")));
  }

  private Mono<Void> targets(UUID grant, Grant value) {
    return db.sql("DELETE FROM taska.integration_grant_tenants WHERE grant_id=:id")
        .bind("id", grant)
        .fetch()
        .rowsUpdated()
        .then(
            db.sql(
                    """
                    INSERT INTO taska.integration_grant_tenants(grant_id,tenant_id)
                      SELECT :id,t FROM unnest(CAST(:targets AS uuid[])) t
                    """)
                .bind("id", grant)
                .bind("targets", value.tenants().toArray(UUID[]::new))
                .fetch()
                .rowsUpdated())
        .then();
  }

  private static byte[] entropy(int count) {
    byte[] b = new byte[count];
    RANDOM.nextBytes(b);
    return b;
  }

  private byte[] seal(boolean encrypt, byte[] value, UUID actor, UUID key, UUID grant) {
    if (receiptKey.length != 32) throw fail(UNAVAILABLE, "POLICY_NOT_CONFIGURED");
    try {
      var cipher = Cipher.getInstance("AES/GCM/NoPadding");
      byte[] nonce = encrypt ? entropy(12) : Arrays.copyOf(value, 12);
      cipher.init(
          encrypt ? Cipher.ENCRYPT_MODE : Cipher.DECRYPT_MODE,
          new SecretKeySpec(receiptKey, "AES"),
          new GCMParameterSpec(128, nonce));
      cipher.updateAAD(
          ("admin-pat:" + actor + ":" + key + ":" + grant).getBytes(StandardCharsets.US_ASCII));
      if (!encrypt) return cipher.doFinal(value, 12, value.length - 12);
      byte[] payload = cipher.doFinal(value);
      return java.nio.ByteBuffer.allocate(12 + payload.length).put(nonce).put(payload).array();
    } catch (GeneralSecurityException error) {
      throw fail(UNAVAILABLE, "DEPENDENCY_UNAVAILABLE");
    }
  }

  @Scheduled(fixedDelayString = "PT30S")
  Mono<Void> cleanup() {
    return Mono.defer(
        () ->
            db.sql(
                    "UPDATE taska.admin_grant_receipts SET sealed_secret=NULL WHERE sealed_secret"
                        + " IS NOT NULL AND created_at<=now()-interval '60 seconds'")
                .fetch()
                .rowsUpdated()
                .then());
  }

  private Mono<String> create(Actor actor, UUID grant, Grant value, Instant expiry) {
    String secret =
        "PAT".equals(value.kind())
            ? "tsk_pat_" + Base64.getUrlEncoder().withoutPadding().encodeToString(entropy(32))
            : "";
    return db.sql(
            """
            INSERT INTO taska.integration_grants(id,user_id,kind,scope_type,access_level,permissions,version,created_at,expires_at)
            VALUES(:id,:user,'ADMIN',:scope,:level,:permissions,1,now(),:expires)
            """)
        .bind("id", grant)
        .bind("user", actor.id())
        .bind("scope", value.scope())
        .bind("level", value.level())
        .bind("permissions", value.permissions())
        .bind("expires", expiry)
        .fetch()
        .rowsUpdated()
        .then(
            db.sql(
                    """
                    INSERT INTO taska.admin_integration_details(grant_id,name,kind,oauth_client_id,issued_auth_version)
                    VALUES(:id,:name,:kind,NULLIF(:client,''),:version)
                    """)
                .bind("id", grant)
                .bind("name", value.name())
                .bind("kind", value.kind())
                .bind("client", value.client())
                .bind("version", actor.generation())
                .fetch()
                .rowsUpdated())
        .then(targets(grant, value))
        .then(
            secret.isEmpty()
                ? Mono.empty()
                : db.sql(
                        """
                        INSERT INTO taska.personal_access_tokens(user_id,name,token_prefix,token_hash,scopes,created_at,expires_at,integration_grant_id)
                         VALUES(:user,:name,:prefix,:hash,:scopes,now(),:expires,:id)
                        """)
                    .bind("user", actor.id())
                    .bind("name", value.name())
                    .bind("prefix", secret.substring(0, 12))
                    .bind("hash", DigestUtils.sha256Hex(secret))
                    .bind("scopes", value.scopes())
                    .bind("expires", expiry)
                    .bind("id", grant)
                    .fetch()
                    .rowsUpdated())
        .thenReturn(secret);
  }

  private Mono<String> update(Actor actor, UUID grant, Grant value, long expected, Instant expiry) {
    return read(actor, grant)
        .flatMap(
            row -> {
              if ((Long) row.get("version") != expected) throw fail(ABORTED, "VERSION_CONFLICT");
              if (row.get("revoked_at") != null) throw fail(ABORTED, "TOKEN_REVOKED");
              if (value == null) {
                return db.sql(
                        "UPDATE taska.integration_grants SET revoked_at=now(),version=version+1"
                            + " WHERE id=:id")
                    .bind("id", grant)
                    .fetch()
                    .rowsUpdated()
                    .then(
                        db.sql(
                                "UPDATE taska.personal_access_tokens SET"
                                    + " revoked_at=now(),revoked_reason='ADMIN_REVOKED' WHERE"
                                    + " integration_grant_id=:id AND revoked_at IS NULL")
                            .bind("id", grant)
                            .fetch()
                            .rowsUpdated())
                    .thenReturn("");
              }
              if (!value.kind().equals(row.get("kind"))) throw invalid("kind");
              if (!value.client().equals(Objects.toString(row.get("oauth_client_id"), "")))
                throw invalid("oauthClientId");
              if (!((OffsetDateTime) row.get("expires_at")).toInstant().isAfter(Instant.now()))
                throw invalid();
              return db.sql(
                      """
                      UPDATE taska.integration_grants SET version=version+1,scope_type=:scope,access_level=:level,
                          permissions=:permissions,expires_at=:expires WHERE id=:id
                      """)
                  .bind("id", grant)
                  .bind("scope", value.scope())
                  .bind("level", value.level())
                  .bind("permissions", value.permissions())
                  .bind("expires", expiry)
                  .fetch()
                  .rowsUpdated()
                  .then(
                      db.sql(
                              "UPDATE taska.admin_integration_details SET name=:name WHERE"
                                  + " grant_id=:id AND issued_auth_version=:version")
                          .bind("name", value.name())
                          .bind("id", grant)
                          .bind("version", actor.generation())
                          .fetch()
                          .rowsUpdated())
                  .flatMap(n -> n == 1 ? targets(grant, value) : Mono.error(denied()))
                  .then(
                      db.sql(
                              """
                              UPDATE taska.personal_access_tokens SET name=:name,scopes=:scopes,expires_at=:expires
                                WHERE integration_grant_id=:id AND revoked_at IS NULL
                              """)
                          .bind("name", value.name())
                          .bind("scopes", value.scopes())
                          .bind("expires", expiry)
                          .bind("id", grant)
                          .fetch()
                          .rowsUpdated())
                  .thenReturn("");
            })
        .flatMap(
            secret ->
                db.sql(
                        "UPDATE taska.admin_oauth_credentials SET revoked_at=now() WHERE"
                            + " integration_grant_id=:id AND revoked_at IS NULL")
                    .bind("id", grant)
                    .fetch()
                    .rowsUpdated()
                    .thenReturn(secret));
  }

  private static AdminGrantCreated response(AdminGrant grant, String secret) {
    var out = AdminGrantCreated.newBuilder().setGrant(grant);
    if (!secret.isEmpty()) out.setSecret(secret);
    return out.build();
  }

  Mono<AdminGrantCreated> mutate(
      Actor actor,
      String action,
      String grantId,
      AdminGrantRequest payload,
      MutationOptions mutation) {
    var key = id(mutation.getIdempotencyKey());
    boolean create = grantId == null;
    if (create == mutation.hasExpectedVersion() || !mutation.getUnknownFields().asMap().isEmpty())
      throw invalid();
    var grant = create ? UUID.randomUUID() : id(grantId);
    long expected = create ? 0 : version(mutation.getExpectedVersion());
    var value = payload == null ? null : checked(payload);
    byte[] digest =
        DigestUtils.sha256(
            action
                + ":"
                + grantId
                + ":"
                + expected
                + ":"
                + (payload == null
                    ? ""
                    : Base64.getEncoder().encodeToString(payload.toByteArray())));
    var collision = fail(ABORTED, "IDEMPOTENCY_CONFLICT");
    return tx.transactional(
        privileged(actor)
            .then(
                db.sql(
                        """
                        SELECT r.*,r.created_at>clock_timestamp()-interval '60 seconds' AS fresh
                        FROM taska.admin_grant_receipts r WHERE actor_id=:user AND request_key=:key
                        """)
                    .bind("user", actor.id())
                    .bind("key", key)
                    .fetch()
                    .one())
            .flatMap(
                row -> {
                  if (!MessageDigest.isEqual(digest, bytes(row.get("request_digest"))))
                    throw collision;
                  var existing = (UUID) row.get("grant_id");
                  return read(actor, existing)
                      .map(
                          g -> {
                            var state = grant(g);
                            if (!g.get("version").equals(row.get("grant_version"))
                                || !g.get("issued_auth_version").equals(actor.generation()))
                              throw collision;
                            if (!create || state.getKind() != AdminGrant.KindValue.KIND_PAT)
                              return response(state, "");
                            if (state.getRevoked()
                                || !Boolean.TRUE.equals(row.get("fresh"))
                                || row.get("sealed_secret") == null
                                || !Instant.parse(state.getExpiresAt()).isAfter(Instant.now()))
                              throw collision;
                            return response(
                                state,
                                new String(
                                    seal(
                                        false,
                                        bytes(row.get("sealed_secret")),
                                        actor.id(),
                                        key,
                                        existing),
                                    StandardCharsets.US_ASCII));
                          });
                })
            .switchIfEmpty(
                Mono.defer(
                    () -> {
                      var expiry =
                          Instant.now().plus(Duration.ofDays(value == null ? 1 : value.days()));
                      return (create
                              ? create(actor, grant, value, expiry)
                              : update(actor, grant, value, expected, expiry))
                          .flatMap(
                              secret ->
                                  read(actor, grant)
                                      .map(AdminGrantStore::grant)
                                      .flatMap(
                                          current -> {
                                            var receipt =
                                                db.sql(
                                                        """
                                                        INSERT INTO taska.admin_grant_receipts(actor_id,request_key,request_digest,action,grant_id,grant_version,sealed_secret)
                                                          VALUES(:actor,:key,:hash,:action,:grant,:version,:secret)
                                                        """)
                                                    .bind("actor", actor.id())
                                                    .bind("key", key)
                                                    .bind("hash", digest)
                                                    .bind("action", action)
                                                    .bind("grant", grant)
                                                    .bind("version", expected + 1);
                                            receipt =
                                                secret.isEmpty()
                                                    ? receipt.bindNull("secret", byte[].class)
                                                    : receipt.bind(
                                                        "secret",
                                                        seal(
                                                            true,
                                                            secret.getBytes(
                                                                StandardCharsets.US_ASCII),
                                                            actor.id(),
                                                            key,
                                                            grant));
                                            return receipt
                                                .fetch()
                                                .rowsUpdated()
                                                .then(
                                                    db.sql(
                                                            """
                                                            INSERT INTO taska.admin_grant_audit(actor_id,grant_id,grant_version,channel,action)
                                                            VALUES(:actor,:grant,:version,'WEB_GLOBAL',:action)
                                                            """)
                                                        .bind("actor", actor.id())
                                                        .bind("grant", grant)
                                                        .bind("version", expected + 1)
                                                        .bind("action", action)
                                                        .fetch()
                                                        .rowsUpdated())
                                                .thenReturn(response(current, secret));
                                          }));
                    })));
  }

  private static byte[] bytes(Object value) {
    if (value instanceof byte[] data) return data;
    var buffer = ((java.nio.ByteBuffer) value).duplicate();
    byte[] b = new byte[buffer.remaining()];
    buffer.get(b);
    return b;
  }
}
