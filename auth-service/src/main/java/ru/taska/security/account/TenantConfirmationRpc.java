package ru.taska.security.account;

import static ru.taska.security.account.EmailChangeStore.error;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.*;
import java.util.*;
import mapper.GrpcExceptionMapper;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.*;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.grpc.server.service.GrpcService;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.publisher.*;
import ru.taska.api.b2b.v1.*;
import ru.taska.capability.ManagedDomainReads;
import ru.taska.exception.*;
import ru.taska.security.tenant.*;

@GrpcService
@ConditionalOnProperty(name = "taska.b2b.sessions.enabled", havingValue = "true")
public class TenantConfirmationRpc
    extends ReactorTenantConfirmationServiceGrpc.TenantConfirmationServiceImplBase {
  private final DatabaseClient db;
  private final TransactionalOperator tx;
  private final AccountSecurityKeys keys;
  private final AccountDeletionDependencies remote;
  private final ObjectProvider<ManagedDomainReads> reads;
  private final boolean enabled;

  public TenantConfirmationRpc(
      DatabaseClient db,
      @Qualifier("transactionalOperator") TransactionalOperator tx,
      AccountSecurityKeys keys,
      AccountDeletionDependencies remote,
      ObjectProvider<ManagedDomainReads> reads,
      @Value("${taska.b2b.account-security.dispatch-enabled:false}") boolean enabled) {
    this.db = db;
    this.tx = tx;
    this.keys = keys;
    this.remote = remote;
    this.reads = reads;
    this.enabled = enabled;
  }

  private Mono<UUID> tenant(String action) {
    return VerifiedTenantContext.current()
        .map(
            c -> {
              var claim = RpcContextBridge.details(c).getContext();
              if (!enabled || !keys.configured()) throw error("POLICY_NOT_CONFIGURED");
              if (c.tenantId() == null
                  || c.actorId() != null
                  || !action.equals(c.action())
                  || !Set.of("tenant:confirm").equals(c.scopes())
                  || claim.getCredentialKind() != CredentialKind.CREDENTIAL_KIND_SERVICE
                  || !"ACCOUNT_SECURITY".equals(claim.getServicePurpose())
                  || !"tenant-service".equals(claim.getServiceIdentity())
                  || !"tenant-service".equals(claim.getIssuerService()))
                throw new DomainException(DomainStatus.PERMISSION_DENIED, "SCOPE_DENIED");
              return UUID.fromString(c.tenantId());
            });
  }

  private Mono<Map<String, Object>> user(UUID id) {
    return db.sql(
            "SELECT id,auth_version,contact_version,email FROM taska.users WHERE id=:u "
                + "AND status='ACTIVE' AND account_deleted_at IS NULL FOR UPDATE")
        .bind("u", id)
        .fetch()
        .one()
        .switchIfEmpty(Mono.error(error("SESSION_REQUIRED")));
  }

  private static Instant expiry(Map<String, Object> r) {
    return ((OffsetDateTime) r.get("expires_at")).toInstant();
  }

  private static long n(Map<String, Object> r, String key) {
    return ((Number) r.get(key)).longValue();
  }

  private static long binding(
      String channel, Map<String, Object> user, AccountDeletionChannels channels) {
    if (!Instant.now().isBefore(Instant.parse(channels.getValidUntil())))
      throw error("DEPENDENCY_UNAVAILABLE");
    if ("EMAIL".equals(channel) && channels.getEmailDeliveryReady())
      return n(user, "contact_version");
    if ("TELEGRAM".equals(channel) && channels.getTelegramDeliveryReady())
      for (var c : channels.getChannelsList())
        if ("TELEGRAM".equals(c.getChannel())) return Long.parseLong(c.getBindingVersion());
    throw error("INVALID_STATE");
  }

  private String code(String kid, UUID id, UUID actor, UUID tenant, long version) {
    byte[] digest =
        Base64.getUrlDecoder()
            .decode(
                keys.mac(
                    kid, "DELETE_TENANT\n" + id + "\n" + actor + "\n" + tenant + "\n" + version));
    return String.format(
        Locale.ROOT, "%08d", Long.remainderUnsigned(ByteBuffer.wrap(digest).getLong(), 100000000L));
  }

  private static byte[] binary(Object value) {
    if (value instanceof byte[] data) return data;
    var buffer = ((java.nio.ByteBuffer) value).duplicate();
    byte[] data = new byte[buffer.remaining()];
    buffer.get(data);
    return data;
  }

  private byte[] proof(String kid, UUID id, String value) {
    return keys.mac(kid, "DELETE_TENANT_PROOF\n" + id + "\n" + value)
        .getBytes(StandardCharsets.US_ASCII);
  }

  private ConfirmationChallenge view(
      Map<String, Object> c,
      Map<String, Object> user,
      TenantConfirmationRequest q,
      UUID t,
      long binding) {
    if (!t.equals(c.get("target_id"))
        || n(c, "target_version") != q.getTenantVersion()
        || !q.getChannel().equals(c.get("channel"))
        || binding != n(c, "tenant_binding_version")
        || n(c, "tenant_auth_version") != n(user, "auth_version")
        || n(c, "contact_version") != n(user, "contact_version"))
      throw error("IDEMPOTENCY_CONFLICT");
    String email = user.get("email").toString();
    return ConfirmationChallenge.newBuilder()
        .setChallengeId(c.get("id").toString())
        .setDelivery(ConfirmationChallenge.DeliveryValue.valueOf("DELIVERY_" + q.getChannel()))
        .setPurpose(ConfirmationChallenge.PurposeValue.PURPOSE_DELETE_TENANT)
        .setMaskedDestination(
            q.getChannel().equals("EMAIL")
                ? email.substring(0, 1) + "***" + email.substring(email.indexOf('@'))
                : "Telegram")
        .setExpiresAt(expiry(c).toString())
        .build();
  }

  @Override
  public Mono<ConfirmationChallenge> start(Mono<TenantConfirmationRequest> input) {
    return RpcContextBridge.inbound(
            input.flatMap(
                q ->
                    tenant("startTenantConfirmation")
                        .flatMap(
                            t -> {
                              UUID actor = UUID.fromString(q.getActorId()),
                                  key = UUID.fromString(q.getOperationKey());
                              return remote
                                  .channels(actor)
                                  .flatMap(
                                      channels ->
                                          tx.transactional(
                                              user(actor)
                                                  .flatMap(
                                                      u -> {
                                                        long version =
                                                            binding(q.getChannel(), u, channels);
                                                        return db.sql(
                                                                "SELECT * FROM"
                                                                    + " taska.confirmation_challenges"
                                                                    + " WHERE user_id=:u AND"
                                                                    + " purpose='DELETE_TENANT' AND"
                                                                    + " attempt_id=:key")
                                                            .bind("u", actor)
                                                            .bind("key", key)
                                                            .fetch()
                                                            .one()
                                                            .switchIfEmpty(
                                                                Mono.defer(
                                                                    () ->
                                                                        issue(
                                                                            actor, key, t, q, u,
                                                                            version)))
                                                            .map(r -> view(r, u, q, t, version));
                                                      })));
                            })))
        .onErrorMap(DomainException.class, GrpcExceptionMapper::toStatusRuntimeException)
        .onErrorMap(GrpcExceptionMapper::toGrpcStatus);
  }

  Mono<Map<String, Object>> issue(
      UUID actor,
      UUID key,
      UUID t,
      TenantConfirmationRequest q,
      Map<String, Object> u,
      long binding) {
    UUID id = UUID.randomUUID();
    String kid = keys.activeId();
    var hash = proof(kid, id, code(kid, id, actor, t, q.getTenantVersion()));
    String mailName = q.getTenantName();
    if (!"EMAIL".equals(q.getChannel()) || mailName.codePointCount(0, mailName.length()) > 120
        || mailName.codePoints().anyMatch(Character::isISOControl)) {
      mailName = "";
    }
    return db.sql(
            """
            INSERT INTO taska.confirmation_challenges
            (id,user_id,purpose,channel,target_id,target_version,contact_version,attempt_id,code_hash,secret_ref,event_id,
              max_attempts,last_sent_at,issued_at,expires_at,enqueue_after,tenant_key_id,tenant_auth_version,tenant_binding_version,tenant_mail_name)
            SELECT :id,:u,'DELETE_TENANT',:channel,:t,:v,:contact,:key,:hash,:ref,:event,5,now(),now(),now()+interval '10 minutes',
              now(),:kid,:generation,:binding,NULLIF(:mailName,'')
            WHERE NOT EXISTS(SELECT 1 FROM taska.confirmation_challenges WHERE purpose='DELETE_TENANT'
              AND user_id=:u AND issued_at>now()-interval '60 seconds')
            RETURNING *
            """)
        .bind("id", id)
        .bind("u", actor)
        .bind("channel", q.getChannel())
        .bind("t", t)
        .bind("v", q.getTenantVersion())
        .bind("contact", n(u, "contact_version"))
        .bind("key", key)
        .bind("hash", hash)
        .bind("ref", UUID.randomUUID())
        .bind("event", UUID.randomUUID())
        .bind("kid", kid)
        .bind("generation", n(u, "auth_version"))
        .bind("binding", binding)
        .bind("mailName", mailName)
        .fetch()
        .one()
        .switchIfEmpty(Mono.error(error("RATE_LIMITED")));
  }

  @Override
  public Mono<TenantConfirmationResult> consume(Mono<TenantConfirmationRequest> input) {
    return RpcContextBridge.inbound(
            input.flatMap(
                q ->
                    tenant("consumeTenantConfirmation")
                        .flatMap(
                            t -> {
                              UUID actor = UUID.fromString(q.getActorId()),
                                  id = UUID.fromString(q.getChallengeId());
                              return remote
                                  .channels(actor)
                                  .flatMap(
                                      channels ->
                                          tx.transactional(
                                              user(actor)
                                                  .flatMap(
                                                      u ->
                                                          db.sql(
                                                                  "SELECT * FROM"
                                                                      + " taska.confirmation_challenges"
                                                                      + " WHERE id=:id AND"
                                                                      + " user_id=:u AND"
                                                                      + " purpose='DELETE_TENANT'"
                                                                      + " AND target_id=:t AND"
                                                                      + " target_version=:v FOR"
                                                                      + " UPDATE")
                                                              .bind("id", id)
                                                              .bind("u", actor)
                                                              .bind("t", t)
                                                              .bind("v", q.getTenantVersion())
                                                              .fetch()
                                                              .one()
                                                              .flatMap(
                                                                  row ->
                                                                      consume(row, u, q, channels))
                                                              .defaultIfEmpty(false))));
                            })))
        .map(ok -> TenantConfirmationResult.newBuilder().setAccepted(ok).build())
        .onErrorMap(DomainException.class, GrpcExceptionMapper::toStatusRuntimeException)
        .onErrorMap(GrpcExceptionMapper::toGrpcStatus);
  }

  Mono<Boolean> consume(
      Map<String, Object> row,
      Map<String, Object> u,
      TenantConfirmationRequest q,
      AccountDeletionChannels channels) {
    UUID id = (UUID) row.get("id"), key = UUID.fromString(q.getOperationKey());
    if (!Instant.now().isBefore(expiry(row))
        || n(row, "attempts") >= n(row, "max_attempts")
        || n(row, "tenant_auth_version") != n(u, "auth_version")
        || n(row, "contact_version") != n(u, "contact_version")
        || n(row, "tenant_binding_version") != binding((String) row.get("channel"), u, channels))
      return Mono.just(false);
    var kid = (String) row.get("tenant_key_id");
    byte[] digest = proof(kid, id, q.getCode());
    if (row.get("consumed_at") != null)
      return Mono.just(
          key.equals(row.get("tenant_receipt_key"))
              && MessageDigest.isEqual(binary(row.get("tenant_proof")), digest));
    if (!MessageDigest.isEqual(binary(row.get("code_hash")), digest)) {
      return db.sql(
              "UPDATE taska.confirmation_challenges SET"
                  + " attempts=attempts+1,rejected_keys=array_append(rejected_keys,:key) WHERE"
                  + " id=:id AND NOT (:key=ANY(rejected_keys))")
          .bind("id", id)
          .bind("key", key)
          .fetch()
          .rowsUpdated()
          .thenReturn(false);
    }
    return db.sql(
            "UPDATE taska.confirmation_challenges SET"
                + " consumed_at=clock_timestamp(),enqueue_after=NULL,tenant_receipt_key=:key,tenant_proof=:proof"
                + " WHERE id=:id AND consumed_at IS NULL AND expires_at>clock_timestamp() AND NOT"
                + " (:key=ANY(rejected_keys))")
        .bind("id", id)
        .bind("key", key)
        .bind("proof", digest)
        .fetch()
        .rowsUpdated()
        .map(n -> n == 1);
  }

  public Mono<PreparedPrivateDelivery> prepare(PreparePrivateDeliveryRequest q) {
    var base =
        PreparedPrivateDelivery.newBuilder()
            .setDeliveryId(q.getDeliveryId())
            .setEventId(q.getEventId())
            .setIdentityId(q.getIdentityId())
            .setSecretRef(q.getSecretRef())
            .setPurpose(q.getPurpose());
    if (q.getPurpose() != PrivateDeliveryPurpose.DELETE_TENANT
        || !q.getIdentityId().equals(q.getSecretRef())) return Mono.just(base.build());
    return db.sql(
            """
            SELECT c.*,u.email FROM taska.confirmation_challenges c JOIN taska.users u ON u.id=c.user_id
            WHERE c.purpose='DELETE_TENANT' AND c.event_id=:event AND c.secret_ref=:ref AND c.expires_at>clock_timestamp()
              AND c.consumed_at IS NULL AND c.attempts<c.max_attempts AND u.status='ACTIVE' AND u.account_deleted_at IS NULL
              AND c.tenant_auth_version=u.auth_version AND c.contact_version=u.contact_version
            """)
        .bind("event", UUID.fromString(q.getEventId()))
        .bind("ref", UUID.fromString(q.getSecretRef()))
        .fetch()
        .one()
        .map(
            c -> {
              boolean email = "EMAIL".equals(c.get("channel"));
              if (email && c.get("tenant_mail_name") instanceof String name) {
                base.setTenantName(name);
              }
              return base.setActive(true)
                    .setValidUntil(Instant.now().plusSeconds(5).toString())
                    .setExpiresAt(expiry(c).toString())
                    .setChannel((String) c.get("channel"))
                    .setUserId(c.get("user_id").toString())
                    .setBindingVersion(c.get("tenant_binding_version").toString())
                    .setEmail(email ? (String) c.get("email") : "")
                    .setSecret(
                        code(
                            (String) c.get("tenant_key_id"),
                            (UUID) c.get("id"),
                            (UUID) c.get("user_id"),
                            (UUID) c.get("target_id"),
                            n(c, "target_version")))
                    .build();
            })
        .defaultIfEmpty(base.build());
  }

  @Scheduled(fixedDelayString = "${taska.b2b.tenant-confirmation.dispatch-ms:5000}")
  public Mono<Void> dispatch() {
    return Mono.defer(
        () -> {
          var client = reads.getIfAvailable();
          if (!enabled || client == null) return Mono.empty();
          return db.sql(
                  """
                  WITH due AS (SELECT id FROM taska.confirmation_challenges WHERE purpose='DELETE_TENANT' AND
                   consumed_at IS NULL AND expires_at>clock_timestamp() AND enqueue_after<=clock_timestamp()
                   ORDER BY enqueue_after LIMIT 10 FOR UPDATE SKIP LOCKED)
                  UPDATE taska.confirmation_challenges c SET enqueue_after=clock_timestamp()+interval '30 seconds'
                  FROM due WHERE c.id=due.id RETURNING c.event_id,c.secret_ref,c.expires_at,c.channel
                  """)
              .fetch()
              .all()
              .concatMap(r -> send(client, r))
              .then();
        });
  }

  private Mono<Void> send(ManagedDomainReads client, Map<String, Object> r) {
    String ref = r.get("secret_ref").toString();
    return client
        .service(
            "NOTIFICATION_INGEST",
            "notification-service",
            NotificationDeliveryServiceGrpc.getEnqueueAccountPrivateMethod().getFullMethodName(),
            "enqueueAccountPrivateDelivery",
            null,
            Set.of("notifications:publish"),
            c ->
                EnqueuePrivateDeliveryRequest.newBuilder()
                    .setContext(c)
                    .setEventId(r.get("event_id").toString())
                    .setIdentityId(ref)
                    .setSecretRef(ref)
                    .setPurpose(PrivateDeliveryPurpose.DELETE_TENANT)
                    .setChannel((String) r.get("channel"))
                    .setExpiresAt(expiry(r).toString())
                    .build(),
            (q, auth) ->
                ReactorNotificationDeliveryServiceGrpc.newReactorStub(
                        client.channel("notification-service"))
                    .withInterceptors(auth)
                    .enqueueAccountPrivate(q))
        .then(
            db.sql(
                    "UPDATE taska.confirmation_challenges SET enqueue_after=NULL WHERE"
                        + " purpose='DELETE_TENANT' AND event_id=:event")
                .bind("event", r.get("event_id"))
                .fetch()
                .rowsUpdated())
        .then();
  }
}
