package ru.taska.notificationstorage;

import ru.taska.jobs.TenantWorkMetrics;
import ru.taska.jobs.TenantWorkMetrics.Lane;
import ru.taska.jobs.TenantWorkMetrics.Failure;
import java.time.*;
import java.util.*;
import java.util.function.Function;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.publisher.*;
import ru.taska.api.b2b.v1.EnqueuePrivateDeliveryRequest;
import ru.taska.api.b2b.v1.PrivateDeliveryReceipt;
import ru.taska.api.b2b.v1.TenantInvitationDeliveryState;
import ru.taska.exception.*;
import ru.taska.jobs.TenantWorkScheduler;
import ru.taska.r2dbc.TenantTransactionExecutor;
import ru.taska.security.tenant.VerifiedTenantContext;

/** Each tenant operation uses the verified scope and FORCE RLS, never a global table scan. */
public final class NativeDeliveryStore {
  public enum Queue {
    TENANT("notification_delivery_requests", true, false),
    INVITATION("invitation_email_deliveries", true, true),
    ACCOUNT("account_message_deliveries", false, false),
    PRIVATE_ACCOUNT("account_private_deliveries", false, true);
    final String table;
    final boolean tenant, privateSource;

    Queue(String table, boolean tenant, boolean privateSource) {
      this.table = table;
      this.tenant = tenant;
      this.privateSource = privateSource;
    }

    int attemptLimit() {
      return tenant ? TenantWorkScheduler.MAX_FAILURES : 8;
    }

    String backoff() {
      return tenant
          ? "(random()*LEAST(300,POWER(2,LEAST(attempts-1,9))))*interval '1 second'"
          : "make_interval(secs=>LEAST(3600,30*POWER(2,LEAST(attempts-1,7)))::integer)";
    }
  }

  public record Job(
      Queue queue,
      UUID tenant,
      UUID id,
      UUID event,
      String producer,
      UUID user,
      UUID project,
      UUID issue,
      String channel,
      String purpose,
      long contactVersion,
      Long bindingVersion,
      UUID identity,
      UUID secretRef,
      Instant expires,
      long epoch,
      int attempts,
      boolean accepted,
      Long replyChat,
      String replyText,
      String bot,
      String notificationType) {}

  private final TenantTransactionExecutor tenants;
  private final DatabaseClient global;
  private final TransactionalOperator transactions;

  public NativeDeliveryStore(
      TenantTransactionExecutor tenants,
      DatabaseClient global,
      TransactionalOperator transactions) {
    this.tenants = tenants;
    this.global = global;
    this.transactions = transactions;
  }

  <T> Mono<T> execute(Queue q, UUID tenant, Function<DatabaseClient, Mono<T>> body) {
    return VerifiedTenantContext.current()
        .flatMap(
            c -> {
              if (!Objects.equals(c.tenantId(), tenant == null ? null : tenant.toString())
                  || q.tenant != (tenant != null)) return Mono.error(denied());
              Instant expiry = RpcExpiry.until(c);
              Function<DatabaseClient, Mono<T>> guarded =
                  db ->
                      Mono.defer(
                          () -> {
                            RpcExpiry.check(expiry);
                            return Mono.deferContextual(
                                current -> {
                                  var lease =
                                      current.<TenantWorkScheduler.Lease>getOrEmpty(
                                          TenantWorkScheduler.Lease.class);
                                  if (lease.isPresent()
                                      && (!lease.get().tenantId().equals(tenant)
                                          || !"EMAIL".equals(lease.get().purpose())))
                                    return Mono.error(denied());
                                  Mono<Void> fence =
                                      lease.isPresent() ? lease.get().fence(db) : Mono.empty();
                                  return fence
                                      .then(Mono.defer(() -> body.apply(db)))
                                      .doOnNext(value -> RpcExpiry.check(expiry));
                                });
                          });
              return q.tenant
                  ? tenants.execute(guarded)
                  : guarded.apply(global).as(transactions::transactional);
            });
  }

  public Mono<List<Job>> claim(Queue q, UUID tenant) {
    return execute(
        q,
        tenant,
        db -> {
          String scope =
              q.tenant
                  ? " AND tenant_id=:tenant AND (sending_at IS NULL"
                      + (q.privateSource ? " OR expires_at<=clock_timestamp()" : "")
                      + ")"
                  : "";
          String expiry = q.privateSource ? " AND expires_at>clock_timestamp()" : "";
          String table = "taska." + q.table;
          var cleanup =
              db.sql(
                  "UPDATE "
                      + table
                      + " SET status=CASE WHEN attempts>="
                      + q.attemptLimit()
                      + " THEN 'FAILED' ELSE 'CANCELLED'"
                      + " END,last_error=CASE WHEN attempts>="
                      + q.attemptLimit()
                      + " THEN 'ATTEMPTS_EXHAUSTED' ELSE"
                      + " 'EXPIRED' END,lease_until=NULL,updated_at=clock_timestamp() WHERE status"
                      + " IN ('PENDING','ACCEPTED') AND (lease_until IS NULL OR"
                      + " lease_until<clock_timestamp()) AND (attempts>="
                      + q.attemptLimit()
                      + (q.privateSource ? " OR expires_at<=clock_timestamp()" : "")
                      + ")"
                      + scope);
          if (q.tenant) cleanup = cleanup.bind("tenant", tenant);
          var s =
              db.sql(
                  "WITH due AS (SELECT id FROM "
                      + table
                      + " WHERE status IN ('PENDING','ACCEPTED') AND attempts<"
                      + q.attemptLimit()
                      + " AND"
                      + " next_attempt_at<=clock_timestamp() AND (lease_until IS NULL OR"
                      + " lease_until<clock_timestamp())"
                      + scope
                      + expiry
                      + " ORDER BY next_attempt_at,id LIMIT 10 FOR UPDATE SKIP LOCKED) UPDATE "
                      + table
                      + " d SET lease_epoch=d.lease_epoch+1,lease_until=clock_timestamp()+interval"
                      + " '2 minutes',attempts=d.attempts+1,updated_at=clock_timestamp() FROM due"
                      + " WHERE d.id=due.id RETURNING d.*"
                      + (q == Queue.ACCOUNT
                          ? ",(SELECT source_event_id FROM taska.account_notifications WHERE"
                              + " id=d.notification_id) AS origin_event_id,(SELECT"
                              + " notification_type FROM taska.account_notifications WHERE"
                              + " id=d.notification_id) AS account_kind"
                          : ""));
          if (q.tenant) s = s.bind("tenant", tenant);
          return cleanup
              .fetch()
              .rowsUpdated()
              .thenMany(s.map((r, m) -> job(q, tenant, r)).all())
              .collectList();
        });
  }

  public Mono<Boolean> accept(Job j, Instant until) {
    return execute(
        j.queue,
        j.tenant,
        db -> {
          boolean ordinary = j.queue == Queue.TENANT && j.purpose.equals("ORDINARY");
          String pref =
              ordinary
                  ? " AND (accepted_at IS NOT NULL OR COALESCE((SELECT "
                      + (j.channel.equals("EMAIL") ? "email_enabled" : "telegram_enabled")
                      + " FROM taska.notification_preferences WHERE tenant_id=:tenant AND"
                      + " user_id=:user),"
                      + (j.channel.equals("EMAIL") ? "true" : "false")
                      + "))"
                  : "";
          String destination =
              !j.queue.privateSource && j.user != null
                  ? " AND EXISTS(SELECT 1 FROM taska.account_notification_settings a WHERE"
                      + " a.user_id=:user AND a.contact_version=:contact"
                      + (j.channel.equals("TELEGRAM")
                          ? " AND a.telegram_version=:binding AND a.telegram_enabled AND"
                              + " a.telegram_chat_id IS NOT NULL AND a.telegram_error IS NULL"
                          : "")
                      + ")"
                  : "";
          var s =
              db.sql(
                      "UPDATE taska."
                          + j.queue.table
                          + " SET status='ACCEPTED',accepted_at=COALESCE(accepted_at,clock_timestamp()),updated_at=clock_timestamp()"
                          + " WHERE id=:id AND lease_epoch=:epoch AND lease_until>clock_timestamp()"
                          + " AND status IN ('PENDING','ACCEPTED') AND clock_timestamp()<:until"
                          + (j.queue.tenant ? " AND tenant_id=:tenant" : "")
                          + (j.queue.privateSource ? " AND expires_at>clock_timestamp()" : "")
                          + pref
                          + destination)
                  .bind("id", j.id)
                  .bind("epoch", j.epoch)
                  .bind("until", at(until));
          if (j.queue.tenant) s = s.bind("tenant", j.tenant);
          if (ordinary || !destination.isEmpty()) s = s.bind("user", j.user);
          if (!destination.isEmpty()) s = s.bind("contact", j.contactVersion);
          if (!destination.isEmpty() && j.channel.equals("TELEGRAM"))
            s = s.bind("binding", j.bindingVersion);
          Mono<Void> lock =
              ordinary
                  ? db.sql("SELECT pg_advisory_xact_lock(hashtextextended(:k,0))")
                      .bind("k", j.tenant + "/preferences/" + j.user)
                      .then()
                  : Mono.empty();
          return lock.then(s.fetch().rowsUpdated()).map(n -> n == 1);
        });
  }

  // SMTP has no idempotency key. A persisted marker preceding the call prevents an
  // ambiguous timeout or process crash from automatically sending the message twice.
  Mono<Boolean> beginSend(Job j) {
    if (j.tenant() == null || !"EMAIL".equals(j.channel())) return Mono.just(true);
    return execute(
        j.queue,
        j.tenant,
        db ->
            db.sql(
                    "UPDATE taska."
                        + j.queue.table
                        + " SET sending_at=clock_timestamp() WHERE tenant_id=:tenant AND id=:id AND"
                        + " lease_epoch=:epoch AND lease_until>clock_timestamp() AND"
                        + " status='ACCEPTED' AND sending_at IS NULL")
                .bind("tenant", j.tenant())
                .bind("id", j.id())
                .bind("epoch", j.epoch())
                .fetch()
                .rowsUpdated()
                .map(n -> n == 1L));
  }

  Mono<Void> nextWake(TenantWorkScheduler.Lease lease) {
    return execute(
        Queue.TENANT,
        lease.tenantId(),
        db ->
            db.sql(
                    """
                    SELECT min(due) AS wake FROM (
                      SELECT greatest(next_attempt_at,lease_until) AS due
                        FROM taska.notification_delivery_requests WHERE tenant_id=:tenant
                        AND status IN ('PENDING','ACCEPTED') AND sending_at IS NULL
                      UNION ALL
                      SELECT CASE WHEN sending_at IS NOT NULL THEN greatest(expires_at,lease_until)
                                  ELSE greatest(next_attempt_at,lease_until) END
                        FROM taska.invitation_email_deliveries WHERE tenant_id=:tenant
                        AND status IN ('PENDING','ACCEPTED')
                    ) queues
                    """)
                .bind("tenant", lease.tenantId())
                .fetch()
                .one()
                .doOnNext(
                    row -> {
                      if (row.get("wake") instanceof OffsetDateTime wake)
                        lease.next(wake.toInstant());
                    })
                .then());
  }

  /** RETRY is an attempt outcome, not a delivered job. No payload/exception strings enter SQL. */
  public Mono<Boolean> finish(Job j, String outcome, String error) {
    if (!Set.of("DELIVERED", "RETRY", "FAILED", "CANCELLED").contains(outcome)
        || error != null
            && !Set.of(
                    "TEMPORARY",
                    "ATTEMPTS_EXHAUSTED",
                    "DESTINATION_CHANGED",
                    "ACCESS_REVOKED",
                    "CHANNEL_DISABLED",
                    "EXPIRED",
                    "SOURCE_REVOKED",
                    "PERMANENT")
                .contains(error))
      return Mono.error(new IllegalArgumentException("Invalid delivery outcome"));
    return execute(
        j.queue,
        j.tenant,
        db -> {
          var s =
              db.sql(
                      "UPDATE taska."
                          + j.queue.table
                          + " SET status=CASE WHEN :outcome='RETRY' THEN CASE WHEN attempts>="
                          + j.queue.attemptLimit()
                          + " THEN"
                          + " 'FAILED' WHEN accepted_at IS NULL THEN 'PENDING' ELSE 'ACCEPTED' END"
                          + " ELSE :outcome END,"
                          + (j.queue.tenant ? "sending_at=NULL," : "")
                          + " last_error=CASE WHEN :outcome='RETRY' AND"
                          + " attempts>="
                          + j.queue.attemptLimit()
                          + " THEN 'ATTEMPTS_EXHAUSTED' ELSE :error"
                          + " END,lease_until=NULL,next_attempt_at=clock_timestamp()+"
                          + j.queue.backoff()
                          + ",updated_at=clock_timestamp()"
                          + " WHERE id=:id AND lease_epoch=:epoch AND lease_until>clock_timestamp()"
                          + " AND status IN ('PENDING','ACCEPTED')"
                          + (j.queue.tenant ? " AND tenant_id=:tenant" : "")
                          + (j.queue.privateSource && outcome.equals("DELIVERED")
                              ? " AND expires_at>clock_timestamp()"
                              : ""))
                  .bind("id", j.id)
                  .bind("epoch", j.epoch)
                  .bind("outcome", outcome);
          s = error == null ? s.bindNull("error", String.class) : s.bind("error", error);
          if (j.queue.tenant) s = s.bind("tenant", j.tenant);
          return s.fetch()
              .rowsUpdated()
              .flatMap(
                  n -> {
                    if (n != 1) return Mono.just(false);
                    if (j.queue == Queue.TENANT
                        && j.channel.equals("TELEGRAM")
                        && "PERMANENT".equals(error)) {
                      return db.sql(
                              "UPDATE taska.account_notification_settings SET"
                                  + " telegram_error='DELIVERY_UNAVAILABLE',telegram_version=telegram_version+1,updated_at=clock_timestamp()"
                                  + " WHERE user_id=:u AND telegram_version=:v")
                          .bind("u", j.user)
                          .bind("v", j.bindingVersion)
                          .fetch()
                          .rowsUpdated()
                          .thenReturn(true);
                    }
                    if (!j.queue.tenant || !j.channel.equals("EMAIL")) return Mono.just(true);
                    var a =
                        db.sql(
                                "INSERT INTO"
                                    + " taska.email_delivery_attempts(tenant_id,delivery_id,queue_kind,source_event_id,purpose,lease_epoch,status,error_code)"
                                    + " VALUES(:t,:id,:q,:e,:p,:epoch,:status,:error)")
                            .bind("t", j.tenant)
                            .bind("id", j.id)
                            .bind("q", j.queue.name())
                            .bind("e", j.event)
                            .bind("p", j.purpose)
                            .bind("epoch", j.epoch)
                            .bind(
                                "status",
                                outcome.equals("RETRY") && j.attempts >= j.queue.attemptLimit()
                                    ? "FAILED"
                                    : outcome);
                    a =
                        error == null
                            ? a.bindNull("error", String.class)
                            : a.bind(
                                "error",
                                outcome.equals("RETRY") && j.attempts >= j.queue.attemptLimit()
                                    ? "ATTEMPTS_EXHAUSTED"
                                    : error);
                    return a.fetch().rowsUpdated().thenReturn(true);
                  });
        }).doOnNext(updated->{
           if (!updated || j.tenant()==null) return;
           Failure failure=switch (outcome) {
             case "FAILED" -> Failure.PERMANENT;
             case "RETRY" -> j.attempts()>=j.queue().attemptLimit() ? Failure.QUARANTINED : Failure.RETRY;
             default -> null;
           };
           if(failure!=null) TenantWorkMetrics.current().failed(Lane.EMAIL,failure,j.tenant(),j.id());
        });
  }

  public Mono<NativeNotificationStore.Preferences> preferences(Job j) {
    return execute(
        j.queue,
        j.tenant,
        db ->
            db.sql(
                    "SELECT in_app_enabled,email_enabled,telegram_enabled,version FROM"
                        + " taska.notification_preferences WHERE tenant_id=:t AND user_id=:u")
                .bind("t", j.tenant)
                .bind("u", j.user)
                .map(
                    (r, m) ->
                        new NativeNotificationStore.Preferences(
                            r.get("in_app_enabled", Boolean.class),
                            r.get("email_enabled", Boolean.class),
                            r.get("telegram_enabled", Boolean.class),
                            r.get("version", Long.class)))
                .one()
                .defaultIfEmpty(new NativeNotificationStore.Preferences(true, true, false, 1)));
  }

  public record Destination(
      String email, Long chat, long bindingVersion, String bot, boolean ready) {}

  public Mono<Destination> destination(UUID user) {
    return global
        .sql("SELECT * FROM taska.account_notification_settings WHERE user_id=:u")
        .bind("u", user)
        .map(
            (r, m) ->
                new Destination(
                    r.get("email", String.class),
                    r.get("telegram_chat_id", Long.class),
                    r.get("telegram_version", Long.class),
                    r.get("telegram_bot_username", String.class),
                    Boolean.TRUE.equals(r.get("telegram_enabled", Boolean.class))
                        && r.get("telegram_error", String.class) == null))
        .one();
  }

  public Mono<Boolean> telegramSlot() {
    // One platform Bot API budget for all native purposes and tenants; no recipient data.
    return global
        .sql(
            "INSERT INTO"
                + " taska.notification_channel_throttle(scope_key,purpose,channel,next_send_at)"
                + " VALUES('PLATFORM','BOT_API','TELEGRAM',clock_timestamp()+interval '1100"
                + " milliseconds') ON CONFLICT(scope_key,purpose,channel) DO UPDATE SET"
                + " next_send_at=EXCLUDED.next_send_at WHERE"
                + " notification_channel_throttle.next_send_at<=clock_timestamp()")
        .fetch()
        .rowsUpdated()
        .map(n -> n == 1);
  }

  /** Capacity waiting is not a failed transport attempt and must not consume its retry budget. */
  public Mono<Void> postponeTelegram(Job j) {
    if (!j.channel.equals("TELEGRAM"))
      return Mono.error(new IllegalArgumentException("Telegram capacity required"));
    return execute(
        j.queue,
        j.tenant,
        db -> {
          var s =
              db.sql(
                      "UPDATE taska."
                          + j.queue.table
                          + " SET lease_until=NULL,attempts=GREATEST(0,attempts-1),next_attempt_at=GREATEST(clock_timestamp()+interval"
                          + " '1 second',COALESCE((SELECT next_send_at FROM"
                          + " taska.notification_channel_throttle WHERE scope_key='PLATFORM' AND"
                          + " purpose='BOT_API' AND channel='TELEGRAM'),clock_timestamp()+interval"
                          + " '1 second')),updated_at=clock_timestamp() WHERE id=:id AND"
                          + " lease_epoch=:epoch AND status='ACCEPTED' AND"
                          + " lease_until>clock_timestamp()"
                          + (j.queue.tenant ? " AND tenant_id=:tenant" : ""))
                  .bind("id", j.id)
                  .bind("epoch", j.epoch);
          if (j.queue.tenant) s = s.bind("tenant", j.tenant);
          return s.fetch().rowsUpdated().then();
        });
  }

  public Mono<Void> telegramBackoff(long seconds) {
    return global
        .sql(
            "UPDATE taska.notification_channel_throttle SET"
                + " next_send_at=GREATEST(next_send_at,clock_timestamp()+make_interval(secs=>:seconds))"
                + " WHERE scope_key='PLATFORM' AND purpose='BOT_API' AND channel='TELEGRAM'")
        .bind("seconds", Math.max(1, Math.min(86400, seconds)))
        .fetch()
        .rowsUpdated()
        .then();
  }

  public Mono<PrivateDeliveryReceipt> enqueue(
      Queue q, UUID tenant, String producer, EnqueuePrivateDeliveryRequest r, String hash) {
    return execute(
        q,
        tenant,
        db -> {
          var s =
              db.sql(
                      "INSERT INTO taska."
                          + q.table
                          + "("
                          + (q.tenant ? "tenant_id," : "")
                          + "producer_service,source_event_id,identity_id,secret_ref,purpose,payload_hash,expires_at"
                          + (q == Queue.PRIVATE_ACCOUNT ? ",channel" : "")
                          + ")"
                          + " VALUES("
                          + (q.tenant ? ":t," : "")
                          + ":p,:e,:identity,:ref,:purpose,:hash,:expires"
                          + (q == Queue.PRIVATE_ACCOUNT ? ",:channel" : "")
                          + ") ON CONFLICT DO NOTHING")
                  .bind("p", producer)
                  .bind("e", UUID.fromString(r.getEventId()))
                  .bind("identity", UUID.fromString(r.getIdentityId()))
                  .bind("ref", UUID.fromString(r.getSecretRef()))
                  .bind("purpose", r.getPurpose().name())
                  .bind("hash", hash)
                  .bind("expires", at(Instant.parse(r.getExpiresAt())));
          if (q == Queue.PRIVATE_ACCOUNT)
            s = s.bind("channel", r.getChannel().isEmpty() ? "EMAIL" : r.getChannel());
          if (q.tenant) s = s.bind("t", tenant);
          var read =
              db.sql(
                      "SELECT id,source_event_id,payload_hash,created_at FROM taska."
                          + q.table
                          + " WHERE producer_service=:p AND source_event_id=:e AND"
                          + " identity_id=:identity AND purpose=:purpose"
                          + (q.tenant ? " AND tenant_id=:t" : ""))
                  .bind("p", producer)
                  .bind("e", UUID.fromString(r.getEventId()))
                  .bind("identity", UUID.fromString(r.getIdentityId()))
                  .bind("purpose", r.getPurpose().name());
          if (q.tenant) read = read.bind("t", tenant);
          return s.fetch()
              .rowsUpdated()
              .then(
                  read.map(
                          (row, m) -> {
                            if (!hash.equals(row.get("payload_hash", String.class)))
                              throw new DomainException(
                                  DomainStatus.ALREADY_EXISTS, "IDEMPOTENCY_CONFLICT");
                            return PrivateDeliveryReceipt.newBuilder()
                                .setDeliveryId(row.get("id", UUID.class).toString())
                                .setEventId(r.getEventId())
                                .setAcceptedAt(time(row, "created_at").toString())
                                .build();
                          })
                      .one());
        });
  }

  Mono<TenantInvitationDeliveryState> invitationDeliveryState(
      UUID tenant, UUID event, UUID invitation, UUID secretRef) {
    return tenants.execute(
        db ->
            db.sql(
                    """
                    SELECT status,updated_at FROM taska.invitation_email_deliveries
                    WHERE tenant_id=:tenant AND producer_service='tenant-service' AND purpose='TENANT_INVITATION'
                      AND source_event_id=:event AND identity_id=:invitation AND secret_ref=:ref
                    """)
                .bind("tenant", tenant)
                .bind("event", event)
                .bind("invitation", invitation)
                .bind("ref", secretRef)
                .map(
                    (row, metadata) -> {
                      var result = TenantInvitationDeliveryState.newBuilder();
                      return switch (row.get("status", String.class)) {
                        case "DELIVERED" ->
                            result
                                .setState(TenantInvitationDeliveryState.State.DELIVERED)
                                .setSentAt(
                                    row.get("updated_at", java.time.OffsetDateTime.class)
                                        .toInstant()
                                        .toString())
                                .build();
                        case "FAILED", "CANCELLED" ->
                            result.setState(TenantInvitationDeliveryState.State.TERMINATED).build();
                        default ->
                            result.setState(TenantInvitationDeliveryState.State.PENDING).build();
                      };
                    })
                .one()
                .switchIfEmpty(
                    Mono.error(
                        new DomainException(
                            DomainStatus.NOT_FOUND, "Квитанция доставки не найдена"))));
  }

  private Job job(Queue q, UUID tenant, io.r2dbc.spi.Row r) {
    boolean p = q.privateSource, t = q == Queue.TENANT, a = q == Queue.ACCOUNT;
    return new Job(
        q,
        tenant,
        r.get("id", UUID.class),
        q == Queue.ACCOUNT
            ? (r.get("origin_event_id", UUID.class) == null
                ? r.get("id", UUID.class)
                : r.get("origin_event_id", UUID.class))
            : r.get("source_event_id", UUID.class),
        p || t ? r.get("producer_service", String.class) : "auth-service",
        p ? null : r.get("user_id", UUID.class),
        t ? r.get("project_id", UUID.class) : null,
        t ? r.get("issue_id", UUID.class) : null,
        q == Queue.PRIVATE_ACCOUNT
            ? r.get("channel", String.class)
            : p ? "EMAIL" : r.get("channel", String.class),
        r.get("purpose", String.class),
        !p && r.get("contact_version", Long.class) != null
            ? r.get("contact_version", Long.class)
            : 0,
        t ? r.get("telegram_version", Long.class) : null,
        p ? r.get("identity_id", UUID.class) : null,
        p ? r.get("secret_ref", UUID.class) : null,
        p ? time(r, "expires_at") : null,
        r.get("lease_epoch", Long.class),
        r.get("attempts", Integer.class),
        r.get("accepted_at", OffsetDateTime.class) != null,
        a ? r.get("reply_chat_id", Long.class) : null,
        a ? r.get("reply_text", String.class) : null,
        a ? r.get("bot_username", String.class) : null,
        a ? r.get("account_kind", String.class) : null);
  }

  static Instant time(io.r2dbc.spi.Row r, String name) {
    return r.get(name, OffsetDateTime.class).toInstant();
  }

  static OffsetDateTime at(Instant i) {
    return i.atOffset(ZoneOffset.UTC);
  }

  private static final class RpcExpiry {
    static Instant until(ru.taska.security.tenant.VerifiedTenantContext c) {
      Instant expiry =
          Instant.parse(
              ru.taska.security.tenant.RpcContextBridge.details(c).getContext().getExpiresAt());
      return expiry.isBefore(Instant.now().plusSeconds(5)) ? expiry : Instant.now().plusSeconds(5);
    }

    static void check(Instant expiry) {
      if (!Instant.now().isBefore(expiry)) throw NativeNotificationPolicy.unavailable();
    }
  }

  static DomainException denied() {
    return new DomainException(DomainStatus.PERMISSION_DENIED, "DELIVERY_SCOPE_DENIED");
  }
}
