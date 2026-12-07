package ru.taska.notificationstorage;

import java.time.*;
import java.util.*;
import java.util.function.Function;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.publisher.*;
import ru.taska.api.b2b.v1.NotificationAdmission;
import ru.taska.api.b2b.v1.NotificationContact;
import ru.taska.domain.*;
import ru.taska.exception.*;
import ru.taska.r2dbc.TenantTransactionExecutor;

/**
 * Tenant and explicitly global storage. All current-authority reads precede these local effects.
 */
public final class NativeNotificationStore {
  public record Preferences(boolean inApp, boolean email, boolean telegram, long version) {}

  public record Counts(int inbox, int deliveries) {
    public Counts plus(Counts other) {
      return new Counts(
          Math.addExact(inbox, other.inbox), Math.addExact(deliveries, other.deliveries));
    }
  }

  private final TenantTransactionExecutor tenants;
  private final DatabaseClient global;
  private final TransactionalOperator globalTx;
  private final Clock clock;

  public NativeNotificationStore(
      TenantTransactionExecutor tenants,
      DatabaseClient global,
      TransactionalOperator globalTx,
      Clock clock) {
    this.tenants = tenants;
    this.global = global;
    this.globalTx = globalTx;
    this.clock = clock;
  }

  public Mono<Void> ensureContact(NotificationContact c) {
    if (!c.getFound() || !NativeNotificationPolicy.positive(c.getContactVersion()))
      return Mono.error(NativeNotificationPolicy.unavailable());
    return global
        .sql(
            """
            INSERT INTO taska.account_notification_settings(user_id,email,contact_version)
            VALUES(:u,:email,:v) ON CONFLICT(user_id) DO UPDATE SET
            email=excluded.email,contact_version=excluded.contact_version,
            email_version=taska.account_notification_settings.email_version+CASE WHEN taska.account_notification_settings.email<>excluded.email THEN 1 ELSE 0 END,
            updated_at=now() WHERE taska.account_notification_settings.contact_version<excluded.contact_version
            RETURNING email,contact_version
            """)
        .bind("u", UUID.fromString(c.getUserId()))
        .bind("email", c.getEmail())
        .bind("v", Long.parseLong(c.getContactVersion()))
        .fetch()
        .one()
        .switchIfEmpty(
            global
                .sql(
                    "SELECT email,contact_version FROM taska.account_notification_settings WHERE"
                        + " user_id=:u")
                .bind("u", UUID.fromString(c.getUserId()))
                .fetch()
                .one())
        .flatMap(
            row ->
                row.get("email").equals(c.getEmail())
                        && row.get("contact_version").toString().equals(c.getContactVersion())
                    ? Mono.<Void>empty()
                    : Mono.error(NativeNotificationPolicy.unavailable()))
        .as(globalTx::transactional);
  }

  public record Binding(boolean ready, long version) {}

  public record Channels(
      boolean inbox,
      boolean email,
      boolean telegram,
      String policyVersion,
      long contactVersion,
      long telegramVersion) {}

  public Mono<Binding> binding(UUID user, String bot) {
    return global
        .sql(
            "SELECT telegram_version, telegram_enabled AND telegram_chat_id IS NOT NULL AND"
                + " telegram_error IS NULL AND telegram_bot_username=:bot AS ready FROM"
                + " taska.account_notification_settings WHERE user_id=:u")
        .bind("u", user)
        .bind("bot", bot)
        .map(
            (r, m) ->
                new Binding(
                    Boolean.TRUE.equals(r.get("ready", Boolean.class)),
                    r.get("telegram_version", Long.class)))
        .one()
        .switchIfEmpty(Mono.error(NativeNotificationPolicy.unavailable()));
  }

  public Mono<Preferences> preferences(UUID tenant, UUID user) {
    return tenants.execute(db -> preferences(db, tenant, user));
  }

  Mono<Preferences> preferences(DatabaseClient db, UUID tenant, UUID user) {
    return db.sql(
            "SELECT in_app_enabled,email_enabled,telegram_enabled,version FROM"
                + " taska.notification_preferences WHERE tenant_id=:t AND user_id=:u")
        .bind("t", tenant)
        .bind("u", user)
        .map(
            (r, m) ->
                new Preferences(
                    r.get("in_app_enabled", Boolean.class),
                    r.get("email_enabled", Boolean.class),
                    r.get("telegram_enabled", Boolean.class),
                    r.get("version", Long.class)))
        .one()
        .defaultIfEmpty(new Preferences(true, true, false, 0));
  }

  public Mono<Preferences> update(
      NativeNotificationPolicy.Principal p, Boolean inApp, Boolean email, Boolean telegram) {
    return checked(
        p,
        db ->
            userLock(db, p.tenant(), p.user())
                .then(
                    Mono.defer(
                        () -> {
                          p.check();
                          var s =
                              db.sql(
                                      """
                                      INSERT INTO taska.notification_preferences(tenant_id,user_id,in_app_enabled,email_enabled,telegram_enabled)
                                      VALUES(:t,:u,COALESCE(:app,true),COALESCE(:email,true),COALESCE(:tg,false))
                                      ON CONFLICT(tenant_id,user_id) DO UPDATE SET
                                      in_app_enabled=COALESCE(:app,taska.notification_preferences.in_app_enabled),
                                      email_enabled=COALESCE(:email,taska.notification_preferences.email_enabled),
                                      telegram_enabled=COALESCE(:tg,taska.notification_preferences.telegram_enabled),
                                      version=taska.notification_preferences.version+CASE WHEN
                                      (:app IS NOT NULL AND :app IS DISTINCT FROM taska.notification_preferences.in_app_enabled) OR
                                      (:email IS NOT NULL AND :email IS DISTINCT FROM taska.notification_preferences.email_enabled) OR
                                      (:tg IS NOT NULL AND :tg IS DISTINCT FROM taska.notification_preferences.telegram_enabled) THEN 1 ELSE 0 END,
                                      updated_at=now()
                                      """)
                                  .bind("t", p.tenant())
                                  .bind("u", p.user());
                          s = nullable(s, "app", inApp, Boolean.class);
                          s = nullable(s, "email", email, Boolean.class);
                          s = nullable(s, "tg", telegram, Boolean.class);
                          return s.fetch()
                              .rowsUpdated()
                              .then(preferences(db, p.tenant(), p.user()))
                              .flatMap(
                                  current ->
                                      db.sql(
                                              """
                                              UPDATE taska.notification_delivery_requests SET status='CANCELLED',updated_at=now()
                                              WHERE tenant_id=:t AND user_id=:u AND purpose='ORDINARY' AND status='PENDING'
                                              AND ((channel='EMAIL' AND :email=false) OR (channel='TELEGRAM' AND :tg=false))
                                              """)
                                          .bind("t", p.tenant())
                                          .bind("u", p.user())
                                          .bind("email", current.email())
                                          .bind("tg", current.telegram())
                                          .fetch()
                                          .rowsUpdated()
                                          .thenReturn(current));
                        })));
  }

  public Mono<List<UUID>> projects(UUID tenant, UUID user) {
    return tenants.execute(
        db ->
            db.sql(
                    "SELECT DISTINCT project_id FROM taska.notifications WHERE tenant_id=:t AND"
                        + " user_id=:u AND project_id IS NOT NULL ORDER BY project_id")
                .bind("t", tenant)
                .bind("u", user)
                .map((r, m) -> r.get("project_id", UUID.class))
                .all()
                .collectList());
  }

  public record Target(UUID project, boolean mandatory) {}

  public Mono<Target> target(NativeNotificationPolicy.Principal p, UUID id) {
    p.check();
    return checked(
        p,
        db ->
            db.sql(
                    "SELECT project_id,purpose FROM taska.notifications WHERE tenant_id=:t AND"
                        + " user_id=:u AND id=:id")
                .bind("t", p.tenant())
                .bind("u", p.user())
                .bind("id", id)
                .map(
                    (r, m) ->
                        new Target(
                            r.get("project_id", UUID.class),
                            "MANDATORY".equals(r.get("purpose", String.class))))
                .one()
                .filter(t -> !t.mandatory() || p.owner())
                .switchIfEmpty(
                    Mono.error(
                        new DomainException(DomainStatus.NOT_FOUND, "NOTIFICATION_NOT_FOUND"))));
  }

  private static final String VISIBLE =
      "tenant_id=:t AND user_id=:u AND ((purpose='MANDATORY' AND :owner) OR (purpose='ORDINARY' AND"
          + " project_id=ANY(:projects)))";

  private DatabaseClient.GenericExecuteSpec visible(
      DatabaseClient db, String sql, NativeNotificationPolicy.Principal p, Set<UUID> projects) {
    p.check();
    return db.sql(sql)
        .bind("t", p.tenant())
        .bind("u", p.user())
        .bind("owner", p.owner())
        .bind("projects", projects.toArray(UUID[]::new));
  }

  public Mono<NotificationListResult> list(
      NativeNotificationPolicy.Principal p,
      Set<UUID> projects,
      boolean unread,
      int size,
      long offset) {
    return checked(
        p,
        db ->
            visible(
                    db,
                    "SELECT * FROM taska.notifications WHERE "
                        + VISIBLE
                        + " AND (:unread=false OR read_at IS NULL) ORDER BY created_at DESC,id DESC"
                        + " LIMIT :limit OFFSET :offset",
                    p,
                    projects)
                .bind("unread", unread)
                .bind("limit", size)
                .bind("offset", offset)
                .map((r, m) -> row(r))
                .all()
                .collectList()
                .flatMap(
                    rows ->
                        visible(
                                db,
                                "SELECT count(*) n FROM taska.notifications WHERE "
                                    + VISIBLE
                                    + " AND read_at IS NULL",
                                p,
                                projects)
                            .map((r, m) -> r.get("n", Long.class))
                            .one()
                            .map(n -> new NotificationListResult(rows, n))));
  }

  public Mono<Notification> mark(
      NativeNotificationPolicy.Principal p, Set<UUID> projects, UUID id) {
    return checked(
        p,
        db ->
            userLock(db, p.tenant(), p.user())
                .then(
                    Mono.defer(
                        () ->
                            visible(
                                    db,
                                    "UPDATE taska.notifications SET read_at=COALESCE(read_at,:now)"
                                        + " WHERE "
                                        + VISIBLE
                                        + " AND id=:id RETURNING *",
                                    p,
                                    projects)
                                .bind("now", at(clock.instant()))
                                .bind("id", id)
                                .map((r, m) -> row(r))
                                .one()
                                .switchIfEmpty(
                                    Mono.error(
                                        new DomainException(
                                            DomainStatus.NOT_FOUND, "NOTIFICATION_NOT_FOUND"))))));
  }

  public Mono<Long> markAll(NativeNotificationPolicy.Principal p, Set<UUID> projects) {
    return checked(
        p,
        db ->
            userLock(db, p.tenant(), p.user())
                .then(
                    Mono.defer(
                        () ->
                            visible(
                                    db,
                                    "UPDATE taska.notifications SET read_at=:now WHERE "
                                        + VISIBLE
                                        + " AND read_at IS NULL",
                                    p,
                                    projects)
                                .bind("now", at(clock.instant()))
                                .fetch()
                                .rowsUpdated())));
  }

  public Mono<NotificationAdmission> receipt(
      UUID tenant, String producer, UUID event, String hash) {
    return tenants.execute(db -> receipt(db, tenant, producer, event, hash));
  }

  private Mono<NotificationAdmission> receipt(
      DatabaseClient db, UUID tenant, String producer, UUID event, String hash) {
    return db.sql(
            "SELECT p.*,n.id AS mandatory_inbox_id,n.created_at AS inbox_created_at"
                + " FROM taska.processed_events p LEFT JOIN LATERAL (SELECT id,created_at"
                + " FROM taska.notifications WHERE tenant_id=p.tenant_id AND"
                + " producer_service=p.producer_service AND source_event_id=p.event_id"
                + " AND purpose='MANDATORY' ORDER BY id LIMIT 1) n ON true"
                + " WHERE p.tenant_id=:t AND p.producer_service=:p AND p.event_id=:e")
        .bind("t", tenant)
        .bind("p", producer)
        .bind("e", event)
        .fetch()
        .one()
        .map(r -> admission(r, event, hash));
  }

  public Mono<NotificationAdmission> admit(
      UUID tenant,
      String producer,
      UUID event,
      String hash,
      String type,
      Instant until,
      Function<DatabaseClient, Mono<Counts>> effects) {
    return tenants.execute(
        db ->
            lock(db, tenant + "/event/" + producer + "/" + event)
                .then(receipt(db, tenant, producer, event, hash))
                .switchIfEmpty(
                    Mono.defer(
                        () -> {
                          live(until);
                          return effects
                              .apply(db)
                              .flatMap(
                                  counts ->
                                      db.sql(
                                              """
                                              INSERT INTO taska.processed_events(tenant_id,producer_service,event_id,payload_hash,source_type,inbox_created,delivery_requests_created,processed_at)
                                              VALUES(:t,:p,:e,:hash,:type,:inbox,:deliveries,:now) RETURNING *
                                              """)
                                          .bind("t", tenant)
                                          .bind("p", producer)
                                          .bind("e", event)
                                          .bind("hash", hash)
                                          .bind("type", type)
                                          .bind("inbox", counts.inbox())
                                          .bind("deliveries", counts.deliveries())
                                          .bind("now", at(clock.instant()))
                                          .fetch()
                                          .one()
                                          .flatMap(r -> receipt(db, tenant, producer, event, hash))
                                          .doOnNext(accepted -> live(until)));
                        })));
  }

  public Mono<Counts> insert(
      DatabaseClient db,
      UUID tenant,
      String producer,
      UUID event,
      Notification n,
      String purpose,
      Channels channelsPlan) {
    boolean inbox = channelsPlan.inbox(),
        email = channelsPlan.email(),
        telegram = channelsPlan.telegram();
    String policyVersion = channelsPlan.policyVersion();
    UUID id = UUID.randomUUID();
    Mono<Void> write = Mono.empty();
    if (inbox) {
      var s =
          db.sql(
                  """
                  INSERT INTO taska.notifications(tenant_id,id,user_id,notification_type,title,body,issue_id,issue_key,project_id,purpose,source_event_id,producer_service,created_at)
                  VALUES(:t,:id,:u,:type,:title,:body,:issue,:key,:project,:purpose,:e,:p,:now)
                  """)
              .bind("t", tenant)
              .bind("id", id)
              .bind("u", n.getUserId())
              .bind("type", n.getNotificationType().name())
              .bind("title", n.getTitle())
              .bind("purpose", purpose)
              .bind("e", event)
              .bind("p", producer)
              .bind("now", at(clock.instant()));
      s = nullable(s, "body", n.getBody(), String.class);
      s = nullable(s, "issue", n.getIssueId(), UUID.class);
      s = nullable(s, "key", n.getIssueKey(), String.class);
      s = nullable(s, "project", n.getProjectId(), UUID.class);
      write = s.fetch().rowsUpdated().then();
    }
    UUID notification = inbox ? id : null;
    int count = (email ? 1 : 0) + (telegram ? 1 : 0);
    var channels = new ArrayList<String>();
    if (email) channels.add("EMAIL");
    if (telegram) channels.add("TELEGRAM");
    return write
        .thenMany(
            Flux.fromIterable(channels)
                .concatMap(
                    channel -> {
                      var s =
                          db.sql(
                                  """
                                  INSERT INTO taska.notification_delivery_requests(tenant_id,user_id,notification_id,producer_service,source_event_id,channel,purpose,project_id,issue_id,notification_type,policy_version,contact_version,telegram_version)
                                  VALUES(:t,:u,:n,:p,:e,:channel,:purpose,:project,:issue,:type,:version,:contact,:binding)
                                  """)
                              .bind("t", tenant)
                              .bind("u", n.getUserId())
                              .bind("p", producer)
                              .bind("e", event)
                              .bind("channel", channel)
                              .bind("purpose", purpose)
                              .bind("type", n.getNotificationType().name())
                              .bind("version", policyVersion)
                              .bind("contact", channelsPlan.contactVersion());
                      s =
                          nullable(
                              s,
                              "binding",
                              channel.equals("TELEGRAM") ? channelsPlan.telegramVersion() : null,
                              Long.class);
                      s = nullable(s, "n", notification, UUID.class);
                      s = nullable(s, "project", n.getProjectId(), UUID.class);
                      s = nullable(s, "issue", n.getIssueId(), UUID.class);
                      return s.fetch().rowsUpdated();
                    }))
        .then(Mono.just(new Counts(inbox ? 1 : 0, count)));
  }

  public Mono<Void> userLock(DatabaseClient db, UUID tenant, UUID user) {
    return lock(db, tenant + "/preferences/" + user);
  }

  public Mono<NotificationAdmission> accountReceipt(String producer, UUID event, String hash) {
    return accountReceipt(global, producer, event, hash);
  }

  private Mono<NotificationAdmission> accountReceipt(
      DatabaseClient db, String producer, UUID event, String hash) {
    return db.sql("SELECT * FROM taska.account_processed_events WHERE consumer=:p AND event_id=:e")
        .bind("p", producer + ":ACCOUNT_SECURITY")
        .bind("e", event)
        .fetch()
        .one()
        .map(r -> admission(r, event, hash));
  }

  public Mono<NotificationAdmission> admitAccount(
      String producer,
      UUID event,
      String hash,
      NotificationContact contact,
      Notification notification,
      Instant until) {
    return lock(global, "account-event/" + producer + "/" + event)
        .then(accountReceipt(global, producer, event, hash))
        .switchIfEmpty(
            Mono.defer(
                () -> {
                  live(until);
                  UUID user = UUID.fromString(contact.getUserId());
                  boolean create = contact.getFound() && notification != null;
                  UUID id = UUID.randomUUID();
                  Mono<Void> effects = Mono.empty();
                  if (create)
                    effects =
                        global
                            .sql(
                                """
                                INSERT INTO taska.account_notifications(id,user_id,notification_type,title,body,producer_service,source_event_id,created_at)
                                VALUES(:id,:u,:type,:title,:body,:p,:e,:now)
                                """)
                            .bind("id", id)
                            .bind("u", user)
                            .bind("type", notification.getNotificationType().name())
                            .bind("title", notification.getTitle())
                            .bind("body", notification.getBody())
                            .bind("p", producer)
                            .bind("e", event)
                            .bind("now", at(clock.instant()))
                            .fetch()
                            .rowsUpdated()
                            .then()
                            .then(
                                global
                                    .sql(
                                        """
                                        INSERT INTO taska.account_message_deliveries(dedup_key,channel,purpose,user_id,notification_id,contact_version)
                                        VALUES(:key,'EMAIL','SECURITY',:u,:n,:v)
                                        """)
                                    .bind("key", producer + ":" + event + ":SECURITY_EMAIL")
                                    .bind("u", user)
                                    .bind("n", id)
                                    .bind("v", Long.parseLong(contact.getContactVersion()))
                                    .fetch()
                                    .rowsUpdated())
                            .then();
                  return effects.then(
                      global
                          .sql(
                              """
                              INSERT INTO taska.account_processed_events(consumer,event_id,payload_hash,user_id,inbox_created,delivery_requests_created,processed_at)
                              VALUES(:p,:e,:hash,:u,:count,:count,:now) RETURNING *
                              """)
                          .bind("p", producer + ":ACCOUNT_SECURITY")
                          .bind("e", event)
                          .bind("hash", hash)
                          .bind("u", user)
                          .bind("count", create ? 1 : 0)
                          .bind("now", at(clock.instant()))
                          .fetch()
                          .one()
                          .map(r -> admission(r, event, hash)));
                }))
        .doOnNext(accepted -> live(until))
        .as(globalTx::transactional);
  }

  private <T> Mono<T> checked(
      NativeNotificationPolicy.Principal principal, Function<DatabaseClient, Mono<T>> work) {
    return tenants.execute(db -> work.apply(db).doOnNext(result -> principal.check()));
  }

  private Mono<Void> lock(DatabaseClient db, String key) {
    return db.sql("SELECT pg_advisory_xact_lock(hashtextextended(:k,0))").bind("k", key).then();
  }

  private static void live(Instant until) {
    if (!Instant.now().isBefore(until)) throw NativeNotificationPolicy.unavailable();
  }

  private NotificationAdmission admission(Map<String, Object> row, UUID event, String hash) {
    if (!hash.equals(row.get("payload_hash")))
      throw new DomainException(DomainStatus.ALREADY_EXISTS, "IDEMPOTENCY_CONFLICT");
    var out =
        NotificationAdmission.newBuilder()
            .setEventId(event.toString())
            .setInboxCreated(((Number) row.get("inbox_created")).intValue())
            .setDeliveryRequestsCreated(((Number) row.get("delivery_requests_created")).intValue())
            .setAcceptedAt(((OffsetDateTime) row.get("processed_at")).toInstant().toString());
    if (row.get("mandatory_inbox_id") != null && row.get("inbox_created_at") != null)
      out.setMandatoryInboxId(row.get("mandatory_inbox_id").toString())
          .setInboxCreatedAt(((OffsetDateTime) row.get("inbox_created_at")).toInstant().toString());
    return out.build();
  }

  private Notification row(io.r2dbc.spi.Row r) {
    return Notification.builder()
        .id(r.get("id", UUID.class))
        .tenantId(r.get("tenant_id", UUID.class))
        .userId(r.get("user_id", UUID.class))
        .notificationType(NotificationType.valueOf(r.get("notification_type", String.class)))
        .title(r.get("title", String.class))
        .body(r.get("body", String.class))
        .issueId(r.get("issue_id", UUID.class))
        .issueKey(r.get("issue_key", String.class))
        .projectId(r.get("project_id", UUID.class))
        .sourceEventId(r.get("source_event_id", UUID.class))
        .createdAt(instant(r.get("created_at", OffsetDateTime.class)))
        .readAt(instant(r.get("read_at", OffsetDateTime.class)))
        .build();
  }

  static Instant instant(OffsetDateTime time) {
    return time == null ? null : time.toInstant();
  }

  static OffsetDateTime at(Instant time) {
    return time.atOffset(ZoneOffset.UTC);
  }

  static DatabaseClient.GenericExecuteSpec nullable(
      DatabaseClient.GenericExecuteSpec s, String key, Object value, Class<?> type) {
    return value == null ? s.bindNull(key, type) : s.bind(key, value);
  }
}
