package ru.taska.security.account;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.*;
import java.time.temporal.ChronoUnit;
import java.util.*;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.exception.*;
import ru.taska.security.gateway.GatewayCredentialResolver;
import tools.jackson.databind.json.JsonMapper;

/** Durable confirmation saga. All remote primary calls are outside auth transactions. */
public final class AccountDeletionStore {
  private static final JsonMapper JSON = JsonMapper.builder().build();
  private final DatabaseClient db;
  private final TransactionalOperator tx;
  private final AccountSecurityKeys keys;
  private final GatewayCredentialResolver credentials;
  private final AccountDeletionDependencies remote;
  private final Clock clock;
  private final boolean dispatchEnabled;

  public AccountDeletionStore(
      DatabaseClient db,
      TransactionalOperator tx,
      AccountSecurityKeys keys,
      GatewayCredentialResolver credentials,
      AccountDeletionDependencies remote,
      Clock clock,
      boolean dispatchEnabled) {
    this.db = db;
    this.tx = tx;
    this.keys = keys;
    this.credentials = credentials;
    this.remote = remote;
    this.clock = clock;
    this.dispatchEnabled = dispatchEnabled;
  }

  static DomainException error(String code) {
    DomainStatus status =
        switch (code) {
          case "SESSION_REQUIRED" -> DomainStatus.PERMISSION_DENIED;
          case "AUTHENTICATION_REQUIRED" -> DomainStatus.UNAUTHENTICATED;
          case "RESOURCE_NOT_FOUND" -> DomainStatus.NOT_FOUND;
          case "OWNER_MEMBERSHIP_PROTECTED",
              "LAST_ADMIN",
              "INVALID_STATE",
              "ACCOUNT_DELETING",
              "IDEMPOTENCY_CONFLICT" ->
              DomainStatus.ALREADY_EXISTS;
          case "CONFIRMATION_EXPIRED" -> DomainStatus.FAILED_PRECONDITION;
          case "RATE_LIMITED" -> DomainStatus.RESOURCE_EXHAUSTED;
          case "DEPENDENCY_UNAVAILABLE", "POLICY_NOT_CONFIGURED" -> DomainStatus.UNAVAILABLE;
          default -> DomainStatus.INVALID_ARGUMENT;
        };
    return new DomainException(
        status,
        code,
        code.equals("RATE_LIMITED")
            ? Map.of("code", code, "retryAfterSeconds", "60")
            : code.equals("POLICY_NOT_CONFIGURED")
                ? Map.of("code", code, "outcome", "NOT_APPLIED")
                : code.equals("DEPENDENCY_UNAVAILABLE")
                    ? Map.of("code", code, "outcome", "UNKNOWN")
                    : Map.of("code", code));
  }

  static DomainException invalidCode() {
    return invalidCode("MISMATCH");
  }

  private static DomainException invalidCode(String violation) {
    return new DomainException(
        DomainStatus.INVALID_ARGUMENT,
        "VALIDATION_FAILED",
        Map.of("code", "VALIDATION_FAILED", "field", "code", "violation", violation));
  }

  static UUID uuid(String s) {
    try {
      UUID id = UUID.fromString(s);
      if (id.toString().equals(s)) return id;
    } catch (RuntimeException ignored) {
    }
    throw error("VALIDATION_FAILED");
  }

  private Instant now() {
    return clock.instant().truncatedTo(ChronoUnit.MICROS);
  }

  private static OffsetDateTime at(Instant i) {
    return i.atOffset(ZoneOffset.UTC);
  }

  private static Instant instant(Map<String, Object> r, String k) {
    return ((OffsetDateTime) r.get(k)).toInstant();
  }

  private static long n(Map<String, Object> r, String k) {
    return ((Number) r.get(k)).longValue();
  }

  private static boolean eq(String a, String b) {
    return a != null
        && b != null
        && MessageDigest.isEqual(
            a.getBytes(StandardCharsets.UTF_8), b.getBytes(StandardCharsets.UTF_8));
  }

  private Mono<Map<String, Object>> row(String sql, Map<String, ?> bindings) {
    var s = db.sql(sql);
    for (var e : bindings.entrySet()) s = s.bind(e.getKey(), e.getValue());
    return s.fetch().one();
  }

  private Mono<Void> exec(String sql, Map<String, ?> bindings) {
    var s = db.sql(sql);
    for (var e : bindings.entrySet()) s = s.bind(e.getKey(), e.getValue());
    return s.fetch().rowsUpdated().then();
  }

  private Mono<Void> lock(String value) {
    return row("SELECT pg_advisory_xact_lock(hashtextextended(:v,461))", Map.of("v", value)).then();
  }

  private record Actor(UUID id, UUID session) {}

  private Mono<Actor> actor(String bearer, boolean write) {
    if (bearer == null || bearer.isBlank() || bearer.length() > 16384)
      return Mono.error(error("AUTHENTICATION_REQUIRED"));
    if (bearer.startsWith("tsk_")) return Mono.error(error("SESSION_REQUIRED"));
    return credentials
        .resolve(bearer)
        .map(
            v -> {
              var c = v.getBinding();
              if (!Set.of(
                          CredentialKind.CREDENTIAL_KIND_WEB_GLOBAL,
                          CredentialKind.CREDENTIAL_KIND_WEB_TENANT)
                      .contains(c.getCredentialKind())
                  || !c.hasSessionId()) throw error("SESSION_REQUIRED");
              String scope =
                  c.hasTenantId()
                      ? (write ? "write" : "read")
                      : (write ? "account:write" : "account:read");
              if (!c.getScopesList().contains(scope)) throw error("SESSION_REQUIRED");
              return new Actor(uuid(c.getActorUserId()), uuid(c.getSessionId()));
            });
  }

  private Mono<Map<String, Object>> own(Actor a, boolean locked) {
    if (locked)
      return row("SELECT id FROM taska.users WHERE id=:u FOR UPDATE", Map.of("u", a.id()))
          .switchIfEmpty(Mono.error(error("SESSION_REQUIRED")))
          .then(Mono.defer(() -> own(a, false)));
    return Mono.defer(
        () ->
            row(
                    "SELECT u.* FROM taska.users u JOIN taska.web_sessions w ON w.user_id=u.id"
                        + " WHERE u.id=:u AND (w.id=:s OR EXISTS(SELECT 1 FROM"
                        + " taska.tenant_sessions t WHERE t.id=:s AND t.web_session_id=w.id AND"
                        + " t.user_id=u.id AND t.revoked_at IS NULL AND t.expires_at>:now)) AND"
                        + " u.status='ACTIVE' AND u.account_deleted_at IS NULL AND w.state='ACTIVE'"
                        + " AND w.revoked_at IS NULL AND w.auth_version=u.auth_version AND"
                        + " w.expires_at>:now",
                    Map.of("u", a.id(), "s", a.session(), "now", at(now())))
                .switchIfEmpty(Mono.error(error("SESSION_REQUIRED"))));
  }

  static Map<String, Object> object(String raw) {
    var tree = JSON.readTree(raw);
    if (!tree.isObject() || !tree.path("allowed").isBoolean())
      throw error("DEPENDENCY_UNAVAILABLE");
    return JSON.convertValue(tree, Map.class);
  }

  private Mono<Map<String, Object>> prerequisites(UUID actor) {
    return remote.prerequisites(actor).map(AccountDeletionStore::object);
  }

  static void allowed(Map<String, Object> p) {
    if (!Boolean.TRUE.equals(p.get("allowed"))) {
      String reason = Objects.toString(p.get("reason"), "");
      throw error(
          Set.of("OWNER_MEMBERSHIP_PROTECTED", "LAST_ADMIN", "ACCOUNT_DELETING").contains(reason)
              ? reason
              : "INVALID_STATE");
    }
  }

  private static String masked(String email) {
    int i = email.indexOf('@');
    return i > 0 ? email.substring(0, 1) + "***" + email.substring(i) : "***";
  }

  private record Channels(List<AccountDeletionChannel> values, Set<String> ready) {}

  private boolean configured() {
    return keys.configured() && dispatchEnabled;
  }

  private void requirePolicy() {
    if (!configured()) throw error("POLICY_NOT_CONFIGURED");
  }

  private Mono<Channels> channels(Map<String, Object> user) {
    return remote
        .channels((UUID) user.get("id"))
        .map(
            r -> {
              var result = new ArrayList<AccountDeletionChannel>();
              // ACTIVE native identities have verified email (signup confirmation or verified
              // social identity).
              result.add(
                  AccountDeletionChannel.newBuilder()
                      .setChannel("EMAIL")
                      .setMaskedDestination(masked((String) user.get("email")))
                      .setBindingVersion(user.get("contact_version").toString())
                      .build());
              for (var c : r.getChannelsList()) {
                if (!c.getChannel().equals("TELEGRAM")
                    || !c.getBindingVersion().matches("[1-9][0-9]*"))
                  throw error("DEPENDENCY_UNAVAILABLE");
                result.add(c.toBuilder().clearMaskedDestination().build());
              }
              var ready = new HashSet<String>();
              if (r.getEmailDeliveryReady()) ready.add("EMAIL");
              if (r.getTelegramDeliveryReady()) ready.add("TELEGRAM");
              return new Channels(result, Set.copyOf(ready));
            });
  }

  public Mono<AccountDeletionPrerequisites> prerequisites(String bearer) {
    return actor(bearer, false)
        .flatMap(
            a ->
                own(a, false)
                    .flatMap(
                        u ->
                            prerequisites(a.id())
                                .flatMap(
                                    p ->
                                        channels(u)
                                            .map(
                                                cs -> {
                                                  var availableChannels =
                                                      configured()
                                                          ? cs.values().stream()
                                                              .filter(
                                                                  c ->
                                                                      cs.ready()
                                                                          .contains(c.getChannel()))
                                                              .toList()
                                                          : List.<AccountDeletionChannel>of();
                                                  boolean ready = !availableChannels.isEmpty();
                                                  p.put("policyReady", ready);
                                                  if (!ready
                                                      && Boolean.TRUE.equals(p.get("allowed"))) {
                                                    p.put("allowed", false);
                                                    p.put("reason", "POLICY_NOT_CONFIGURED");
                                                  }
                                                  p.put(
                                                      "channels",
                                                      availableChannels.stream()
                                                          .map(
                                                              c ->
                                                                  c.getChannel().equals("TELEGRAM")
                                                                      ? Map.of(
                                                                          "channel", "TELEGRAM")
                                                                      : Map.of(
                                                                          "channel",
                                                                          c.getChannel(),
                                                                          "maskedDestination",
                                                                          c.getMaskedDestination()))
                                                          .toList());
                                                  return AccountDeletionPrerequisites.newBuilder()
                                                      .setJson(JSON.writeValueAsString(p))
                                                      .build();
                                                }))));
  }

  private String code(Map<String, Object> c) {
    String seed =
        "DELETE_ACCOUNT\n"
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
            + c.get("channel")
            + "\n"
            + c.get("binding_version")
            + "\n"
            + instant(c, "expires_at");
    byte[] raw = Base64.getUrlDecoder().decode(keys.mac((String) c.get("key_id"), seed));
    return String.format(
        Locale.ROOT,
        "%08d",
        Long.remainderUnsigned(java.nio.ByteBuffer.wrap(raw).getLong(), 100_000_000L));
  }

  private String codeHash(Map<String, Object> c, String candidate) {
    return keys.mac((String) c.get("key_id"), "DELETE_CODE\n" + c.get("id") + "\n" + candidate);
  }

  private AccountDeletionChallenge view(Map<String, Object> c) {
    return AccountDeletionChallenge.newBuilder()
        .setChallengeId(c.get("id").toString())
        .setPurpose("DELETE_ACCOUNT")
        .setExpiresAt(instant(c, "expires_at").toString())
        .setDelivery((String) c.get("channel"))
        .setMaskedDestination(
            c.get("channel").equals("EMAIL")
                ? masked((String) c.get("destination"))
                : (String) c.get("destination"))
        .build();
  }

  private Mono<Map<String, Object>> challenge(UUID id) {
    return row("SELECT * FROM taska.account_deletion_challenges WHERE id=:id", Map.of("id", id));
  }

  private Mono<Void> rate(String kind, String subject, Duration window, int limit) {
    String bucket = kind + ":" + keys.digest("DELETE_RATE", subject);
    Instant start =
        Instant.ofEpochSecond(
            Math.floorDiv(now().getEpochSecond(), window.toSeconds()) * window.toSeconds());
    return row(
            "INSERT INTO taska.account_deletion_rates(bucket,window_start,attempts) VALUES(:b,:t,1)"
                + " ON CONFLICT(bucket) DO UPDATE SET window_start=:t,attempts=CASE WHEN"
                + " account_deletion_rates.window_start=:t THEN account_deletion_rates.attempts+1"
                + " ELSE 1 END RETURNING attempts",
            Map.of("b", bucket, "t", at(start)))
        .flatMap(r -> n(r, "attempts") > limit ? Mono.error(error("RATE_LIMITED")) : Mono.empty());
  }

  public Mono<AccountDeletionChallenge> start(String bearer, String channel, String ip, UUID key) {
    return Mono.defer(
        () -> {
          requirePolicy();
          if (!Set.of("EMAIL", "TELEGRAM").contains(channel)
              || key == null
              || ip == null
              || ip.isBlank()
              || ip.length() > 128) throw error("VALIDATION_FAILED");
          return actor(bearer, true)
              .flatMap(
                  a ->
                      prerequisites(a.id())
                          .doOnNext(AccountDeletionStore::allowed)
                          .then(own(a, false))
                          .flatMap(
                              baseline ->
                                  channels(baseline)
                                      .flatMap(
                                          cs -> {
                                            var selected =
                                                cs.values().stream()
                                                    .filter(c -> c.getChannel().equals(channel))
                                                    .findFirst()
                                                    .orElseThrow(() -> error("INVALID_STATE"));
                                            if (!cs.ready().contains(channel))
                                              throw error("POLICY_NOT_CONFIGURED");
                                            return tx.transactional(
                                                lock("start:" + key)
                                                    .then(own(a, true))
                                                    .flatMap(
                                                        current ->
                                                            exec(
                                                                    "DELETE FROM"
                                                                        + " taska.account_deletion_start_receipts"
                                                                        + " WHERE id=:k AND"
                                                                        + " expires_at<=:now",
                                                                    Map.of(
                                                                        "k", key, "now", at(now())))
                                                                .then(startReplay(a, channel, key))
                                                                .switchIfEmpty(
                                                                    Mono.defer(
                                                                        () ->
                                                                            createChallenge(
                                                                                a, baseline,
                                                                                current, selected,
                                                                                channel, ip,
                                                                                key)))));
                                          })));
        });
  }

  private Mono<AccountDeletionChallenge> startReplay(Actor actor, String channel, UUID key) {
    return row(
            "SELECT * FROM taska.account_deletion_start_receipts WHERE id=:k AND expires_at>:now",
            Map.of("k", key, "now", at(now())))
        .flatMap(
            r -> {
              String kid = (String) r.get("key_id");
              if (!eq(keys.mac(kid, "DELETE_ACTOR\n" + actor.id()), (String) r.get("subject_hash"))
                  || !eq(keys.mac(kid, "DELETE_START\n" + channel), (String) r.get("body_hash")))
                throw error("IDEMPOTENCY_CONFLICT");
              return challenge((UUID) r.get("challenge_id")).map(this::view);
            });
  }

  private Mono<AccountDeletionChallenge> createChallenge(
      Actor actor,
      Map<String, Object> baseline,
      Map<String, Object> user,
      AccountDeletionChannel selected,
      String channel,
      String ip,
      UUID key) {
    if (!versions(baseline, user)) throw error("CONFIRMATION_EXPIRED");
    Instant time = now();
    UUID id = UUID.randomUUID();
    String kid = keys.activeId();
    var c = new HashMap<String, Object>();
    c.putAll(
        Map.of(
            "id",
            id,
            "user_id",
            actor.id(),
            "channel",
            channel,
            "destination",
            channel.equals("EMAIL") ? user.get("email") : selected.getMaskedDestination(),
            "binding_version",
            Long.parseLong(selected.getBindingVersion()),
            "key_id",
            kid));
    for (String version : List.of("auth_version", "contact_version", "password_version"))
      c.put(version, user.get(version));
    c.put("created_at", at(time));
    c.put("expires_at", at(time.plusSeconds(600)));
    c.put("code_hash", codeHash(c, code(c)));
    return row(
            "SELECT id FROM taska.account_deletion_operations WHERE user_id=:u AND state IN"
                + " ('ACCEPTED','RUNNING','MANUAL_REVIEW')",
            Map.of("u", actor.id()))
        .hasElement()
        .flatMap(active -> active ? Mono.error(error("ACCOUNT_DELETING")) : Mono.empty())
        .then(
            row(
                    "SELECT id FROM taska.account_deletion_challenges WHERE user_id=:u AND"
                        + " created_at>:since LIMIT 1",
                    Map.of("u", actor.id(), "since", at(time.minusSeconds(60))))
                .hasElement()
                .flatMap(recent -> recent ? Mono.error(error("RATE_LIMITED")) : Mono.empty()))
        .then(rate("IP", ip, Duration.ofMinutes(1), 5))
        .then(rate("ACCOUNT", actor.id().toString(), Duration.ofHours(1), 10))
        .then(
            exec(
                "UPDATE taska.account_deletion_challenges SET revoked_at=:now WHERE user_id=:u AND"
                    + " used_at IS NULL AND revoked_at IS NULL",
                Map.of("u", actor.id(), "now", at(time))))
        .then(
            exec(
                "INSERT INTO"
                    + " taska.account_deletion_challenges(id,user_id,channel,destination,binding_version,auth_version,contact_version,password_version,key_id,code_hash,created_at,expires_at)"
                    + " VALUES(:id,:user_id,:channel,:destination,:binding_version,:auth_version,:contact_version,:password_version,:key_id,:code_hash,:created_at,:expires_at)",
                c))
        .then(
            exec(
                "INSERT INTO"
                    + " taska.account_deletion_start_receipts(id,key_id,subject_hash,body_hash,challenge_id,expires_at)"
                    + " VALUES(:id,:kid,:actor,:body,:c,:expires)",
                Map.of(
                    "id",
                    key,
                    "kid",
                    kid,
                    "actor",
                    keys.mac(kid, "DELETE_ACTOR\n" + actor.id()),
                    "body",
                    keys.mac(kid, "DELETE_START\n" + channel),
                    "c",
                    id,
                    "expires",
                    at(time.plusSeconds(86400)))))
        .then(
            exec(
                "INSERT INTO"
                    + " taska.account_deletion_outbox(id,user_id,secret_ref,channel,created_at,expires_at)"
                    + " VALUES(:id,:u,:c,:channel,:now,:expires)",
                Map.of(
                    "id",
                    UUID.randomUUID(),
                    "u",
                    actor.id(),
                    "c",
                    id,
                    "channel",
                    channel,
                    "now",
                    at(time),
                    "expires",
                    c.get("expires_at"))))
        .thenReturn(view(c));
  }

  private static String requestProof(
      AccountSecurityKeys keys, String kid, String bearer, UUID challenge, String code) {
    return keys.mac(
        kid,
        "DELETE_REQUEST\n"
            + AccountSecurityKeys.sha(bearer)
            + "\n"
            + challenge
            + "\n"
            + code
            + "\ntrue");
  }

  private Mono<Map<String, Object>> operation(UUID id) {
    return row("SELECT * FROM taska.account_deletion_operations WHERE id=:id", Map.of("id", id));
  }

  private Mono<Void> receipt(UUID key, UUID operation) {
    return row(
            "SELECT id FROM taska.account_deletion_attempt_receipts WHERE id=:k AND"
                + " expires_at>:now",
            Map.of("k", key, "now", at(now())))
        .hasElement()
        .flatMap(used -> used ? Mono.<Void>error(error("IDEMPOTENCY_CONFLICT")) : Mono.empty())
        .then(
            row(
                    "SELECT operation_id FROM taska.account_deletion_confirm_receipts WHERE id=:k"
                        + " AND expires_at>:now",
                    Map.of("k", key, "now", at(now())))
                .flatMap(
                    r ->
                        operation.equals(r.get("operation_id"))
                            ? Mono.<Void>empty()
                            : Mono.error(error("IDEMPOTENCY_CONFLICT")))
                .then(
                    exec(
                        "INSERT INTO"
                            + " taska.account_deletion_confirm_receipts(id,operation_id,expires_at)"
                            + " SELECT :k,id,proof_expires_at FROM"
                            + " taska.account_deletion_operations WHERE id=:o ON CONFLICT(id) DO"
                            + " NOTHING",
                        Map.of("k", key, "o", operation))));
  }

  private record Intent(UUID id, String failure) {}

  private Mono<Void> confirmKey(UUID key) {
    return lock("confirm:" + key)
        .then(
            exec(
                "DELETE FROM taska.account_deletion_confirm_receipts WHERE id=:k AND"
                    + " expires_at<=:now",
                Map.of("k", key, "now", at(now()))))
        .then(
            exec(
                "DELETE FROM taska.account_deletion_attempt_receipts WHERE id=:k AND"
                    + " expires_at<=:now",
                Map.of("k", key, "now", at(now()))));
  }

  private Mono<Intent> attemptReplay(String bearer, UUID challenge, String code, UUID key) {
    return row(
            "SELECT * FROM taska.account_deletion_attempt_receipts WHERE id=:k AND expires_at>:now",
            Map.of("k", key, "now", at(now())))
        .map(
            r -> {
              if (!eq(AccountSecurityKeys.sha(bearer), (String) r.get("credential_hash"))
                  || !eq(
                      requestProof(keys, (String) r.get("key_id"), bearer, challenge, code),
                      (String) r.get("request_hash"))) throw error("IDEMPOTENCY_CONFLICT");
              return new Intent(null, (String) r.get("failure_code"));
            });
  }

  private Mono<Intent> recordFailure(
      Actor actor, String bearer, UUID challenge, String code, UUID key, Intent result) {
    if (result.failure().isEmpty()) return Mono.just(result);
    String kid = keys.activeId();
    return exec(
            "INSERT INTO"
                + " taska.account_deletion_attempt_receipts(id,user_id,key_id,credential_hash,request_hash,failure_code,expires_at)"
                + " VALUES(:k,:u,:kid,:credential,:body,:failure,:expires) ON CONFLICT(id) DO"
                + " NOTHING",
            Map.of(
                "k",
                key,
                "u",
                actor.id(),
                "kid",
                kid,
                "credential",
                AccountSecurityKeys.sha(bearer),
                "body",
                requestProof(keys, kid, bearer, challenge, code),
                "failure",
                result.failure(),
                "expires",
                at(now().plusSeconds(86400))))
        .thenReturn(result);
  }

  private Mono<Void> operationProof(
      Map<String, Object> op, String bearer, UUID challenge, String code, Actor verified) {
    if (!now().isBefore(instant(op, "proof_expires_at")))
      return Mono.error(error("RESOURCE_NOT_FOUND"));
    if (!eq(AccountSecurityKeys.sha(bearer), (String) op.get("credential_hash")))
      return (verified == null ? actor(bearer, true) : Mono.just(verified))
          .onErrorResume(DomainException.class, e -> Mono.error(error("RESOURCE_NOT_FOUND")))
          .flatMap(
              a ->
                  Mono.error(
                      error(
                          a.id().equals(op.get("user_id"))
                              ? "ACCOUNT_DELETING"
                              : "RESOURCE_NOT_FOUND")));
    if (!eq(
        requestProof(keys, (String) op.get("key_id"), bearer, challenge, code),
        (String) op.get("request_hash"))) return Mono.error(error("ACCOUNT_DELETING"));
    return Mono.empty();
  }

  private Mono<Map<String, Object>> previousOperation(
      String bearer, UUID challenge, String code, UUID key) {
    return row(
            "SELECT * FROM taska.account_deletion_operations WHERE challenge_id=:c",
            Map.of("c", challenge))
        .flatMap(
            op -> {
              return operationProof(op, bearer, challenge, code, null)
                  .then(
                      Mono.defer(
                          () ->
                              tx.transactional(
                                  confirmKey(key)
                                      .then(receipt(key, (UUID) op.get("id")))
                                      .thenReturn(op))));
            });
  }

  public Mono<Operation> confirm(
      String bearer, UUID challenge, String code, boolean confirmed, UUID key) {
    return Mono.defer(
        () -> {
          if (bearer == null || bearer.isBlank() || bearer.length() > 16384)
            throw error("AUTHENTICATION_REQUIRED");
          if (challenge == null || key == null || !confirmed) throw error("VALIDATION_FAILED");
          if (code == null || code.isBlank()) throw invalidCode("REQUIRED");
          if (!code.matches("[0-9]{8}")) throw invalidCode("FORMAT");
          if (!keys.configured())
            return row(
                    "SELECT id FROM taska.account_deletion_operations WHERE challenge_id=:c AND"
                        + " credential_hash=:h",
                    Map.of("c", challenge, "h", AccountSecurityKeys.sha(bearer)))
                .hasElement()
                .flatMap(
                    accepted ->
                        Mono.error(
                            error(accepted ? "DEPENDENCY_UNAVAILABLE" : "POLICY_NOT_CONFIGURED")));
          return previousOperation(bearer, challenge, code, key)
              .switchIfEmpty(
                  attemptReplay(bearer, challenge, code, key)
                      .flatMap(
                          i ->
                              Mono.<Map<String, Object>>error(
                                  i.failure().equals("VALIDATION_FAILED")
                                      ? invalidCode()
                                      : error(i.failure()))))
              .switchIfEmpty(
                  Mono.defer(
                      () ->
                          Mono.fromRunnable(this::requirePolicy)
                              .then(actor(bearer, true))
                              .flatMap(
                                  a ->
                                      prerequisites(a.id())
                                          .doOnNext(AccountDeletionStore::allowed)
                                          .then(confirmationPolicy(a, challenge))
                                          .then(createIntent(a, bearer, challenge, code, key))
                                          .flatMap(
                                              result -> {
                                                if (!result.failure().isEmpty())
                                                  return Mono.error(
                                                      result.failure().equals("VALIDATION_FAILED")
                                                          ? invalidCode()
                                                          : error(result.failure()));
                                                return operation(result.id());
                                              }))))
              .onErrorResume(
                  DomainException.class,
                  e ->
                      Set.of(
                                  "SESSION_REQUIRED",
                                  "AUTHENTICATION_REQUIRED",
                                  "TOKEN_REVOKED",
                                  "ACCOUNT_DELETING")
                              .contains(e.getMessage())
                          ? previousOperation(bearer, challenge, code, key)
                              .switchIfEmpty(Mono.error(e))
                          : Mono.error(e))
              .flatMap(this::resume);
        });
  }

  private Mono<Intent> createIntent(
      Actor actor, String bearer, UUID challenge, String code, UUID key) {
    return tx.transactional(
        confirmKey(key)
            .then(row("SELECT id FROM taska.users WHERE id=:u FOR UPDATE", Map.of("u", actor.id())))
            .then(attemptReplay(bearer, challenge, code, key))
            .switchIfEmpty(
                Mono.defer(
                    () ->
                        existingIntent(actor, bearer, challenge, code, key)
                            .switchIfEmpty(
                                Mono.defer(
                                    () -> freshIntent(actor, bearer, challenge, code, key)))))
            .flatMap(result -> recordFailure(actor, bearer, challenge, code, key, result)));
  }

  private Mono<Intent> existingIntent(
      Actor actor, String bearer, UUID challenge, String code, UUID key) {
    return row(
            "SELECT * FROM taska.account_deletion_operations WHERE challenge_id=:c",
            Map.of("c", challenge))
        .flatMap(
            op -> {
              return operationProof(op, bearer, challenge, code, actor)
                  .then(Mono.defer(() -> receipt(key, (UUID) op.get("id"))))
                  .thenReturn(new Intent((UUID) op.get("id"), ""));
            });
  }

  private Mono<Void> confirmationPolicy(Actor actor, UUID id) {
    return own(actor, false)
        .flatMap(
            user ->
                channels(user)
                    .flatMap(
                        cs ->
                            row(
                                    "SELECT channel FROM taska.account_deletion_challenges WHERE"
                                        + " id=:c AND user_id=:u",
                                    Map.of("c", id, "u", actor.id()))
                                .switchIfEmpty(Mono.error(error("RESOURCE_NOT_FOUND")))
                                .flatMap(
                                    c ->
                                        cs.ready().contains(c.get("channel"))
                                            ? Mono.<Void>empty()
                                            : Mono.error(error("POLICY_NOT_CONFIGURED")))));
  }

  private Mono<Intent> freshIntent(
      Actor actor, String bearer, UUID challenge, String code, UUID key) {
    return own(actor, false)
        .flatMap(
            user ->
                row(
                        "SELECT id FROM taska.account_deletion_confirm_receipts WHERE id=:k",
                        Map.of("k", key))
                    .hasElement()
                    .flatMap(
                        used -> {
                          if (used) return Mono.error(error("IDEMPOTENCY_CONFLICT"));
                          return challenge(challenge)
                              .filter(c -> actor.id().equals(c.get("user_id")))
                              .switchIfEmpty(Mono.error(error("RESOURCE_NOT_FOUND")))
                              .flatMap(
                                  c ->
                                      validateIntent(actor, user, c, bearer, challenge, code, key));
                        }));
  }

  private Mono<Intent> validateIntent(
      Actor actor,
      Map<String, Object> user,
      Map<String, Object> c,
      String bearer,
      UUID challenge,
      String code,
      UUID key) {
    if (c.get("used_at") != null || c.get("revoked_at") != null) throw error("RESOURCE_NOT_FOUND");
    if (!now().isBefore(instant(c, "expires_at")) || n(c, "attempts") >= 5 || !versions(user, c))
      return Mono.just(new Intent(null, "CONFIRMATION_EXPIRED"));
    if (!eq(codeHash(c, code), (String) c.get("code_hash")))
      return exec(
              "UPDATE taska.account_deletion_challenges SET attempts=attempts+1 WHERE id=:c",
              Map.of("c", challenge))
          .thenReturn(
              new Intent(
                  null, n(c, "attempts") >= 4 ? "CONFIRMATION_EXPIRED" : "VALIDATION_FAILED"));
    UUID id = UUID.randomUUID();
    Instant time = now();
    String kid = keys.activeId();
    return exec(
            "UPDATE taska.account_deletion_challenges SET used_at=:now WHERE id=:c",
            Map.of("c", challenge, "now", at(time)))
        .then(
            exec(
                "INSERT INTO"
                    + " taska.account_deletion_operations(id,user_id,session_id,challenge_id,state,key_id,credential_hash,request_hash,created_at,updated_at,proof_expires_at)"
                    + " VALUES(:id,:u,:s,:c,'ACCEPTED',:kid,:credential,:body,:now,:now,:expires)",
                Map.of(
                    "id",
                    id,
                    "u",
                    actor.id(),
                    "s",
                    actor.session(),
                    "c",
                    challenge,
                    "kid",
                    kid,
                    "credential",
                    AccountSecurityKeys.sha(bearer),
                    "body",
                    requestProof(keys, kid, bearer, challenge, code),
                    "now",
                    at(time),
                    "expires",
                    at(time.plusSeconds(86400)))))
        .then(receipt(key, id))
        .thenReturn(new Intent(id, ""));
  }

  private static boolean versions(Map<String, Object> user, Map<String, Object> c) {
    return List.of("auth_version", "contact_version", "password_version").stream()
        .allMatch(v -> n(user, v) == n(c, v));
  }

  private record DestinationProof(boolean current, Instant until) {}

  private static final class DestinationLeaseExpired extends RuntimeException {}

  private Mono<DestinationProof> destinationCurrent(Map<String, Object> op) {
    return challenge((UUID) op.get("challenge_id"))
        .flatMap(
            c -> {
              if (c.get("channel").equals("EMAIL"))
                return Mono.just(new DestinationProof(true, Instant.MAX));
              return remote
                  .channels((UUID) op.get("user_id"))
                  .map(
                      r -> {
                        if (r.getChannelsList().stream()
                            .noneMatch(
                                x ->
                                    x.getChannel().equals("TELEGRAM")
                                        && x.getBindingVersion()
                                            .equals(c.get("binding_version").toString())))
                          return new DestinationProof(false, Instant.MAX);
                        Instant until;
                        try {
                          until = Instant.parse(r.getValidUntil());
                        } catch (RuntimeException e) {
                          throw error("DEPENDENCY_UNAVAILABLE");
                        }
                        if (!now().isBefore(until) || until.isAfter(now().plusSeconds(5)))
                          throw error("DEPENDENCY_UNAVAILABLE");
                        return new DestinationProof(true, until);
                      });
            })
        .defaultIfEmpty(new DestinationProof(false, Instant.MAX));
  }

  private Mono<Operation> resume(Map<String, Object> op) {
    if ("FAILED".equals(op.get("state")))
      return releaseFailed(op).then(Mono.error(error((String) op.get("failure_code"))));
    if (op.get("access_closed_at") != null) return Mono.just(operationView(op));
    if (!"ACCEPTED".equals(op.get("state"))) return Mono.error(error("DEPENDENCY_UNAVAILABLE"));
    UUID user = (UUID) op.get("user_id"), id = (UUID) op.get("id");
    return remote
        .close(user, id)
        .map(AccountDeletionStore::object)
        .flatMap(
            p -> {
              try {
                allowed(p);
              } catch (DomainException e) {
                return fail(id, e.getMessage()).flatMap(this::resume);
              }
              return recordFence(id, p)
                  .then(completeWithDestination(op, 0))
                  .flatMap(
                      result ->
                          "FAILED".equals(result.get("state"))
                              ? resume(result)
                              : Mono.just(operationView(result)));
            });
  }

  private Mono<Void> recordFence(UUID operation, Map<String, Object> snapshot) {
    long fence, version;
    try {
      fence = Long.parseLong(Objects.toString(snapshot.get("offboardingFence"), ""));
      version = Long.parseLong(Objects.toString(snapshot.get("offboardingVersion"), ""));
      if (fence < 1 || version < 1) throw new IllegalArgumentException();
    } catch (RuntimeException e) {
      return Mono.error(error("DEPENDENCY_UNAVAILABLE"));
    }
    return exec(
        "UPDATE taska.account_deletion_operations SET"
            + " membership_snapshot_version=:v,steps=steps||jsonb_build_object('admission','CLOSED','offboardingFence',:f::text,'offboardingVersion',:v::text)"
            + " WHERE id=:id AND state='ACCEPTED' AND (membership_snapshot_version=0 OR"
            + " membership_snapshot_version=:v)",
        Map.of("id", operation, "f", fence, "v", version));
  }

  private Mono<Map<String, Object>> completeWithDestination(Map<String, Object> op, int retries) {
    return destinationCurrent(op)
        .flatMap(
            p ->
                p.current()
                    ? finalizeOperation(op, p.until())
                    : fail((UUID) op.get("id"), "CONFIRMATION_EXPIRED"))
        .onErrorResume(
            DestinationLeaseExpired.class,
            e ->
                retries < 2
                    ? completeWithDestination(op, retries + 1)
                    : Mono.error(error("DEPENDENCY_UNAVAILABLE")));
  }

  private Mono<Void> releaseFailed(Map<String, Object> op) {
    if (op.get("fence_released_at") != null) return Mono.empty();
    UUID id = (UUID) op.get("id");
    return remote
        .release((UUID) op.get("user_id"), id)
        .then(
            exec(
                "UPDATE taska.account_deletion_operations SET fence_released_at=:now WHERE id=:id"
                    + " AND state='FAILED' AND access_closed_at IS NULL",
                Map.of("id", id, "now", at(now()))));
  }

  public Mono<Integer> recoverPending() {
    return db.sql(
            "SELECT * FROM taska.account_deletion_operations WHERE state='ACCEPTED' OR"
                + " (state='FAILED' AND fence_released_at IS NULL) ORDER BY created_at,id LIMIT 10")
        .fetch()
        .all()
        .collectList()
        .flatMap(
            rows ->
                reactor.core.publisher.Flux.fromIterable(rows)
                    .concatMap(op -> resume(op).onErrorResume(e -> Mono.empty()))
                    .then(Mono.just(rows.size())));
  }

  private Mono<Map<String, Object>> fail(UUID id, String reason) {
    return tx.transactional(
        exec(
                "UPDATE taska.account_deletion_operations SET"
                    + " state='FAILED',failure_code=:code,updated_at=:now WHERE id=:id AND"
                    + " state='ACCEPTED'",
                Map.of("id", id, "code", reason, "now", at(now())))
            .then(operation(id)));
  }

  private Mono<Map<String, Object>> finalizeOperation(
      Map<String, Object> original, Instant destinationUntil) {
    UUID user = (UUID) original.get("user_id"), id = (UUID) original.get("id");
    return tx.transactional(
        db.sql("SELECT pg_advisory_xact_lock(485,1)")
            .then()
            .then(row("SELECT id FROM taska.users WHERE id=:u FOR UPDATE", Map.of("u", user)))
            .then(operation(id))
            .flatMap(
                op -> {
                  if (!"ACCEPTED".equals(op.get("state"))) return Mono.just(op);
                  if (!now().isBefore(destinationUntil))
                    return Mono.error(new DestinationLeaseExpired());
                  return own(new Actor(user, (UUID) op.get("session_id")), false)
                      .flatMap(
                          current -> {
                            if (!"GLOBAL_ADMIN".equals(current.get("global_role")))
                              return Mono.just(current);
                            return db.sql(
                                    """
                                    SELECT id FROM taska.users WHERE global_role='GLOBAL_ADMIN' AND status='ACTIVE'
                                    AND id<>:u AND account_deleted_at IS NULL ORDER BY id LIMIT 1 FOR SHARE
                                    """)
                                .bind("u", user)
                                .fetch()
                                .one()
                                .switchIfEmpty(Mono.error(error("LAST_ADMIN")))
                                .thenReturn(current);
                          })
                      .flatMap(
                          u ->
                              challenge((UUID) op.get("challenge_id"))
                                  .flatMap(
                                      c -> {
                                        if (!versions(u, c))
                                          return fail(id, "CONFIRMATION_EXPIRED");
                                        Instant time = now();
                                        return exec(
                                                "UPDATE taska.users SET"
                                                    + " status='BLOCKED',account_deleted_at=:now,auth_version=auth_version+1,updated_at=:now"
                                                    + " WHERE id=:u",
                                                Map.of("u", user, "now", at(time)))
                                            .then(
                                                exec(
                                                    "UPDATE taska.web_sessions SET"
                                                        + " state='REVOKED',revoked_at=:now WHERE"
                                                        + " user_id=:u AND revoked_at IS NULL",
                                                    Map.of("u", user, "now", at(time))))
                                            .then(
                                                exec(
                                                    "UPDATE taska.tenant_sessions SET"
                                                        + " revoked_at=:now,version=version+1 WHERE"
                                                        + " user_id=:u AND revoked_at IS NULL",
                                                    Map.of("u", user, "now", at(time))))
                                            .then(
                                                exec(
                                                    "UPDATE taska.refresh_tokens SET"
                                                        + " revoked_at=:now WHERE user_id=:u AND"
                                                        + " revoked_at IS NULL",
                                                    Map.of("u", user, "now", at(time))))
                                            .then(revokeCredentials(user))
                                            .then(
                                                exec(
                                                    "UPDATE taska.account_deletion_operations SET"
                                                        + " state='REMOVING_MEMBERSHIPS',access_closed_at=:now,updated_at=:now,steps=steps||jsonb_build_object('admission','CLOSED','access','CLOSED','credentials','REVOKED','cleanup','PENDING')"
                                                        + " WHERE id=:id",
                                                    Map.of("id", id, "now", at(time))))
                                            .then(operation(id));
                                      }))
                      .onErrorResume(
                          DomainException.class,
                          e ->
                              e.getMessage().equals("LAST_ADMIN")
                                  ? fail(id, "LAST_ADMIN")
                                  : e.getMessage().equals("SESSION_REQUIRED")
                                      ? fail(id, "CONFIRMATION_EXPIRED")
                                      : Mono.error(e));
                }));
  }

  static Operation operationView(Map<String, Object> op) {
    var b =
        Operation.newBuilder()
            .setId(op.get("id").toString())
            .setType("DELETE_ACCOUNT")
            .setState(
                switch ((String) op.get("state")) {
                  case "ACCEPTED" -> Operation.StateValue.STATE_PENDING;
                  case "COMPLETED" -> Operation.StateValue.STATE_SUCCEEDED;
                  case "FAILED" -> Operation.StateValue.STATE_FAILED;
                  case "POLICY_HOLD" -> Operation.StateValue.STATE_MANUAL_REVIEW;
                  default -> Operation.StateValue.STATE_RUNNING;
                })
            .setCreatedAt(instant(op, "created_at").toString())
            .setUpdatedAt(instant(op, "updated_at").toString());
    return b.build();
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
          if (q.getPurpose() != PrivateDeliveryPurpose.DELETE_ACCOUNT
              || !q.getIdentityId().equals(q.getSecretRef())) return Mono.just(base.build());
          return row(
                  "SELECT c.*,u.status,u.account_deleted_at,u.auth_version AS"
                      + " current_auth,u.contact_version AS current_contact,u.password_version AS"
                      + " current_password FROM taska.account_deletion_challenges c JOIN"
                      + " taska.users u ON u.id=c.user_id JOIN taska.account_deletion_outbox o ON"
                      + " o.secret_ref=c.id WHERE c.id=:c AND o.id=:e",
                  Map.of("c", uuid(q.getSecretRef()), "e", uuid(q.getEventId())))
              .flatMap(
                  c -> {
                    if (!"ACTIVE".equals(c.get("status"))
                        || c.get("used_at") != null
                        || c.get("revoked_at") != null
                        || c.get("account_deleted_at") != null
                        || n(c, "attempts") >= 5
                        || !now().isBefore(instant(c, "expires_at"))
                        || n(c, "auth_version") != n(c, "current_auth")
                        || n(c, "contact_version") != n(c, "current_contact")
                        || n(c, "password_version") != n(c, "current_password"))
                      return Mono.just(base.build());
                    return Mono.just(
                        base.setActive(true)
                            .setValidUntil(now().plusSeconds(5).toString())
                            .setExpiresAt(instant(c, "expires_at").toString())
                            .setChannel((String) c.get("channel"))
                            .setUserId(c.get("user_id").toString())
                            .setBindingVersion(c.get("binding_version").toString())
                            .setEmail(
                                c.get("channel").equals("EMAIL")
                                    ? (String) c.get("destination")
                                    : "")
                            .setSecret(code(c))
                            .build());
                  })
              .defaultIfEmpty(base.build());
        });
  }

  private Mono<Void> revokeCredentials(UUID user) {
    return reactor.core.publisher.Flux.fromIterable(
            List.of(
                "UPDATE taska.integration_grants SET revoked_at=now(),version=version+1 WHERE"
                    + " user_id=:u AND revoked_at IS NULL",
                "UPDATE taska.personal_access_tokens SET"
                    + " revoked_at=now(),revoked_reason='ACCOUNT_DELETED' WHERE user_id=:u AND"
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

  // Pending work survives process loss. Lease expiry can repeat any primary call:
  // every effect is conditional and the tenant owns the durable acknowledgement.
  public Mono<Integer> cleanupAccounts() {
    return db.sql(
            """
            WITH candidates AS (
              SELECT o.id FROM taska.account_deletion_operations o JOIN taska.users u ON u.id=o.user_id
              WHERE o.state='REMOVING_MEMBERSHIPS' AND o.access_closed_at=u.account_deleted_at
                AND u.status='BLOCKED' AND o.steps->>'access'='CLOSED'
                AND (o.steps->>'retryAfter' IS NULL OR (o.steps->>'retryAfter')::timestamptz<=clock_timestamp())
              ORDER BY o.updated_at,o.id LIMIT 8 FOR UPDATE OF o SKIP LOCKED
            ) UPDATE taska.account_deletion_operations o SET updated_at=clock_timestamp(),
              steps=o.steps||jsonb_build_object('retryAfter',clock_timestamp()+interval '60 seconds')
              FROM candidates c WHERE o.id=c.id RETURNING o.id,o.user_id
            """)
        .fetch()
        .all()
        .collectList()
        .flatMapMany(reactor.core.publisher.Flux::fromIterable)
        .flatMap(
            row -> {
              UUID id = (UUID) row.get("id"), user = (UUID) row.get("user_id");
              return tx.transactional(revokeCredentials(user))
                  .then(Mono.defer(() -> advanceCleanup(user, id, null, 8)))
                  .timeout(Duration.ofSeconds(30))
                  .onErrorResume(
                      error -> {
                        org.slf4j.LoggerFactory.getLogger(AccountDeletionStore.class)
                            .warn("Account cleanup remains pending");
                        String code = io.grpc.Status.fromThrowable(error).getCode().name();
                        return db.sql(
                                """
                                UPDATE taska.account_deletion_operations
                                SET steps=steps||jsonb_build_object('retryCode',:code::text)
                                WHERE id=:id AND state='REMOVING_MEMBERSHIPS'
                                """)
                            .bind("id", id)
                            .bind("code", code)
                            .then()
                            .thenReturn(0);
                      });
            },
            2)
        .reduce(0, Integer::sum);
  }

  private Mono<Integer> advanceCleanup(UUID user, UUID operation, UUID ack, int budget) {
    return remote
        .advance(user, operation, ack)
        .switchIfEmpty(Mono.error(error("DEPENDENCY_UNAVAILABLE")))
        .flatMap(
            step -> {
              if (step.getCompleted() == step.hasPendingTenantId())
                return Mono.error(error("DEPENDENCY_UNAVAILABLE"));
              if (step.getCompleted()) {
                return db.sql(
                        """
                        UPDATE taska.account_deletion_operations SET state='ANONYMIZING', updated_at=clock_timestamp(),
                            steps=(steps-'retryAfter'-'retryCode')||jsonb_build_object('credentials','REVOKED','memberships','REMOVED',
                                'invitations','REVOKED','assignments','CLEARED','free','MINIMIZED','cleanup','RETENTION_PENDING')
                        WHERE id=:o AND user_id=:u AND state='REMOVING_MEMBERSHIPS'
                        """)
                    .bind("u", user)
                    .bind("o", operation)
                    .fetch()
                    .rowsUpdated()
                    .map(Long::intValue);
              }
              if (budget == 0)
                return db.sql(
                        "UPDATE taska.account_deletion_operations SET"
                            + " steps=steps-'retryAfter',updated_at=clock_timestamp() WHERE id=:id"
                            + " AND state='REMOVING_MEMBERSHIPS'")
                    .bind("id", operation)
                    .then()
                    .thenReturn(0);
              UUID tenant = UUID.fromString(step.getPendingTenantId());
              return remote
                  .clearAssignments(user, operation, tenant)
                  .then(Mono.defer(() -> advanceCleanup(user, operation, tenant, budget - 1)));
            });
  }

  public Mono<Void> cleanup() {
    return exec(
            "UPDATE taska.account_deletion_operations SET credential_hash=NULL,request_hash=NULL"
                + " WHERE proof_expires_at<:now AND credential_hash IS NOT NULL",
            Map.of("now", at(now())))
        .then(
            exec(
                "DELETE FROM taska.account_deletion_confirm_receipts WHERE expires_at<:now",
                Map.of("now", at(now()))))
        .then(
            exec(
                "DELETE FROM taska.account_deletion_attempt_receipts WHERE expires_at<:now",
                Map.of("now", at(now()))))
        .then(
            exec(
                "DELETE FROM taska.account_deletion_challenges c WHERE expires_at<:cutoff AND NOT"
                    + " EXISTS(SELECT 1 FROM taska.account_deletion_operations o WHERE"
                    + " o.challenge_id=c.id AND o.state='ACCEPTED')",
                Map.of("cutoff", at(now().minusSeconds(86400)))))
        .then(
            exec(
                "DELETE FROM taska.account_deletion_rates WHERE window_start<:cutoff",
                Map.of("cutoff", at(now().minusSeconds(7200)))));
  }
}
