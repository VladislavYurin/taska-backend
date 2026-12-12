package ru.taska.notificationstorage;

import static org.junit.jupiter.api.Assertions.*;
import static ru.taska.security.tenant.NotificationTestContext.as;

import io.r2dbc.pool.*;
import io.r2dbc.spi.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.*;
import org.springframework.r2dbc.connection.R2dbcTransactionManager;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.transaction.reactive.TransactionalOperator;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.*;
import org.testcontainers.utility.MountableFile;
import reactor.core.publisher.*;
import ru.taska.api.b2b.v1.NotificationContact;
import ru.taska.domain.*;
import ru.taska.exception.DomainException;
import ru.taska.r2dbc.TenantTransactionExecutor;
import ru.taska.security.tenant.NotificationTestContext;

@Testcontainers
@Timeout(90)
class NativeNotificationStorageIntegrationTest {
  @Container static final PostgreSQLContainer<?> pg = new PostgreSQLContainer<>("postgres:16");
  static final Duration WAIT = Duration.ofSeconds(20);
  static final UUID A = UUID.randomUUID(),
      B = UUID.randomUUID(),
      USER = UUID.randomUUID(),
      PROJECT = UUID.randomUUID();
  static final String APP = UUID.randomUUID().toString(), DEPLOY = UUID.randomUUID().toString();
  static DatabaseClient operator, raw;
  static ConnectionPool pool;
  static TenantTransactionExecutor tenants;
  static NativeNotificationStore store;

  static ConnectionFactory factory(String user, String password) {
    return ConnectionFactories.get(
        ConnectionFactoryOptions.builder()
            .option(ConnectionFactoryOptions.DRIVER, "postgresql")
            .option(ConnectionFactoryOptions.HOST, pg.getHost())
            .option(ConnectionFactoryOptions.PORT, pg.getMappedPort(5432))
            .option(ConnectionFactoryOptions.DATABASE, pg.getDatabaseName())
            .option(ConnectionFactoryOptions.USER, user)
            .option(ConnectionFactoryOptions.PASSWORD, password)
            .build());
  }

  @BeforeAll
  static void setup() throws Exception {
    for (String ext : List.of("sql", "psql"))
      pg.copyFileToContainer(
          MountableFile.forClasspathResource("db/tenant/bootstrap." + ext),
          "/tmp/bootstrap." + ext);
    var result =
        pg.execInContainer(
            "psql",
            "-X",
            "-v",
            "ON_ERROR_STOP=1",
            "-U",
            pg.getUsername(),
            "-d",
            pg.getDatabaseName(),
            "-v",
            "service=notification",
            "-v",
            "schema=taska",
            "-f",
            "/tmp/bootstrap.psql");
    assertEquals(0, result.getExitCode(), result.getStderr());
    operator = DatabaseClient.create(factory(pg.getUsername(), pg.getPassword()));
    sql("CREATE SCHEMA notification_liquibase AUTHORIZATION taska_notification_migrator");
    sql("ALTER ROLE taska_notification_app PASSWORD '" + APP + "'");
    sql("ALTER ROLE taska_notification_deployer PASSWORD '" + DEPLOY + "'");
    var migration =
        new NotificationStorageConfiguration()
            .notificationTenantLiquibase(pg.getJdbcUrl(), "taska_notification_deployer", DEPLOY);
    migration.setResourceLoader(new org.springframework.core.io.DefaultResourceLoader());
    migration.afterPropertiesSet();
    migration.afterPropertiesSet();
    pool =
        new ConnectionPool(
            ConnectionPoolConfiguration.builder(factory("taska_notification_app", APP))
                .maxSize(4)
                .initialSize(1)
                .build());
    raw = DatabaseClient.create(pool);
    tenants = new TenantTransactionExecutor(pool);
    store =
        new NativeNotificationStore(
            tenants,
            raw,
            TransactionalOperator.create(new R2dbcTransactionManager(pool)),
            Clock.systemUTC());
    new NotificationStorageConfiguration().safeNotificationRuntime(pool, true).afterPropertiesSet();
  }

  static void sql(String value) {
    operator.sql(value).fetch().rowsUpdated().block(WAIT);
  }

  @BeforeEach
  void reset() {
    sql(
        "TRUNCATE"
            + " taska.tenant_cleanup_receipts,taska.email_delivery_attempts,taska.invitation_email_deliveries,taska.account_private_deliveries,taska.notification_channel_throttle,taska.notifications,taska.processed_events,taska.notification_preferences,taska.notification_delivery_requests,taska.account_notification_settings,taska.account_processed_events,taska.account_notifications,taska.account_message_deliveries,taska.telegram_link_requests,taska.telegram_updates"
            + " CASCADE");
  }

  @AfterAll
  static void close() {
    if (pool != null) pool.disposeLater().block(WAIT);
  }

  NativeNotificationPolicy.Principal principal(UUID tenant, boolean owner) {
    return new NativeNotificationPolicy.Principal(
        NotificationTestContext.context(
            tenant, USER, "api-gateway", "test", Set.of("read", "write"), "USER"),
        USER,
        tenant,
        owner,
        Instant.now().plusSeconds(10));
  }

  Notification notification(UUID tenant) {
    return Notification.builder()
        .tenantId(tenant)
        .userId(USER)
        .projectId(PROJECT)
        .notificationType(NotificationType.ISSUE_CREATED)
        .title("Private title")
        .body("Private body")
        .build();
  }

  Mono<ru.taska.api.b2b.v1.NotificationAdmission> admit(
      UUID tenant, UUID event, String producer, boolean inbox) {
    return store.admit(
        tenant,
        producer,
        event,
        "a".repeat(64),
        "ISSUE_CREATED",
        Instant.now().plusSeconds(10),
        db ->
            store
                .userLock(db, tenant, USER)
                .then(
                    store.insert(
                        db,
                        tenant,
                        producer,
                        event,
                        notification(tenant),
                        "ORDINARY",
                        new NativeNotificationStore.Channels(inbox, true, false, "v1", 1, 0))));
  }

  @Test
  void roleAndForcedRlsRejectUnscopedAndForeignRows() throws Exception {
    as(A, USER, admit(A, UUID.randomUUID(), "issue-service", true)).block(WAIT);
    assertEquals(
        0L,
        raw.sql("SELECT count(*) n FROM taska.notifications")
            .map((r, m) -> r.get("n", Long.class))
            .one()
            .block(WAIT));
    assertEquals(
        0L,
        as(
                B,
                USER,
                tenants.execute(
                    db ->
                        db.sql("SELECT count(*) n FROM taska.notifications")
                            .map((r, m) -> r.get("n", Long.class))
                            .one()))
            .block(WAIT));
    assertThrows(
        Exception.class,
        () -> as(B, USER, admit(A, UUID.randomUUID(), "issue-service", true)).block(WAIT));
    assertThrows(
        Exception.class,
        () ->
            new NotificationStorageConfiguration()
                .safeNotificationRuntime(factory(pg.getUsername(), pg.getPassword()), true)
                .afterPropertiesSet());
    assertThrows(
        Exception.class,
        () ->
            new NotificationStorageConfiguration()
                .safeNotificationRuntime(pool, false)
                .afterPropertiesSet());
    assertEquals(
        7L,
        operator
            .sql(
                "SELECT count(*) n FROM pg_class WHERE relnamespace='taska'::regnamespace AND"
                    + " relforcerowsecurity")
            .map((r, m) -> r.get("n", Long.class))
            .one()
            .block(WAIT));
  }

  @Test
  void preferencesAndReadAllAKeepBAndForeignIdPrivate() {
    UUID event = UUID.randomUUID();
    as(A, USER, admit(A, event, "issue-service", true)).block(WAIT);
    as(B, USER, admit(B, event, "issue-service", true)).block(WAIT);
    var pa = principal(A, true);
    var pb = principal(B, true);
    var foreign =
        as(B, USER, store.list(pb, Set.of(PROJECT), false, 10, 0))
            .block(WAIT)
            .notifications()
            .getFirst();
    as(A, USER, store.update(pa, false, false, null)).block(WAIT);
    assertFalse(as(A, USER, store.preferences(A, USER)).block(WAIT).inApp());
    assertTrue(as(B, USER, store.preferences(B, USER)).block(WAIT).inApp());
    assertThrows(
        DomainException.class, () -> as(A, USER, store.target(pa, foreign.getId())).block(WAIT));
    assertEquals(1L, as(A, USER, store.markAll(pa, Set.of(PROJECT))).block(WAIT));
    assertEquals(
        1L, as(B, USER, store.list(pb, Set.of(PROJECT), false, 10, 0)).block(WAIT).unreadCount());
    assertEquals(0L, as(A, USER, store.markAll(pa, Set.of(PROJECT))).block(WAIT));
  }

  @Test
  void concurrentReplayAndProducerKeysAreAtomic() {
    UUID event = UUID.randomUUID();
    var results =
        Flux.range(0, 4)
            .flatMap(i -> as(A, USER, admit(A, event, "issue-service", true)))
            .collectList()
            .block(WAIT);
    assertTrue(results.stream().allMatch(results.getFirst()::equals));
    as(A, USER, admit(A, event, "project-service", true)).block(WAIT);
    assertEquals(
        2L,
        as(A, USER, store.list(principal(A, false), Set.of(PROJECT), false, 10, 0))
            .block(WAIT)
            .unreadCount());
    var calls = new AtomicInteger();
    assertThrows(
        DomainException.class,
        () ->
            as(
                    A,
                    USER,
                    store.admit(
                        A,
                        "issue-service",
                        event,
                        "b".repeat(64),
                        "ISSUE_CREATED",
                        Instant.now().plusSeconds(5),
                        db -> {
                          calls.incrementAndGet();
                          return Mono.just(new NativeNotificationStore.Counts(9, 9));
                        }))
                .block(WAIT));
    assertEquals(0, calls.get());
    assertEquals(
        2L,
        operator
            .sql("SELECT count(*) n FROM taska.notification_delivery_requests")
            .map((r, m) -> r.get("n", Long.class))
            .one()
            .block(WAIT));
  }

  @Test
  void receiptAndPartialEffectsRollbackTogether() {
    UUID event = UUID.randomUUID();
    assertThrows(
        IllegalStateException.class,
        () ->
            as(
                    A,
                    USER,
                    store.admit(
                        A,
                        "issue-service",
                        event,
                        "a".repeat(64),
                        "ISSUE_CREATED",
                        Instant.now().plusSeconds(5),
                        db ->
                            store
                                .insert(
                                    db,
                                    A,
                                    "issue-service",
                                    event,
                                    notification(A),
                                    "ORDINARY",
                                    new NativeNotificationStore.Channels(
                                        true, true, false, "v1", 1, 0))
                                .then(Mono.error(new IllegalStateException("rollback")))))
                .block(WAIT));
    assertNull(as(A, USER, store.receipt(A, "issue-service", event, "a".repeat(64))).block(WAIT));
    assertEquals(
        0L,
        as(A, USER, store.list(principal(A, false), Set.of(PROJECT), false, 10, 0))
            .block(WAIT)
            .unreadCount());
  }

  @Test
  void aclFilterAppliesBeforePaginationCountAndReadAll() {
    as(A, USER, admit(A, UUID.randomUUID(), "issue-service", true)).block(WAIT);
    assertEquals(
        0L,
        as(A, USER, store.list(principal(A, false), Set.of(), false, 1, 0))
            .block(WAIT)
            .unreadCount());
    assertEquals(0L, as(A, USER, store.markAll(principal(A, false), Set.of())).block(WAIT));
    assertEquals(
        1L,
        as(A, USER, store.list(principal(A, false), Set.of(PROJECT), true, 1, 0))
            .block(WAIT)
            .unreadCount());
  }

  @Test
  void channelRequestDoesNotCreateHiddenInboxAndReplayCannotBackfill() {
    UUID event = UUID.randomUUID();
    var first = as(A, USER, admit(A, event, "issue-service", false)).block(WAIT);
    assertEquals(0, first.getInboxCreated());
    assertEquals(1, first.getDeliveryRequestsCreated());
    assertEquals(first, as(A, USER, admit(A, event, "issue-service", true)).block(WAIT));
    assertEquals(
        0L,
        as(A, USER, store.list(principal(A, false), Set.of(PROJECT), false, 10, 0))
            .block(WAIT)
            .unreadCount());
  }

  @Test
  void contactVersionNeverRegressesOrAcceptsChangedEmailAtSameVersion() {
    var current =
        NotificationContact.newBuilder()
            .setUserId(USER.toString())
            .setFound(true)
            .setActive(true)
            .setEmail("current@harness.invalid")
            .setContactVersion("2")
            .build();
    store.ensureContact(current).block(WAIT);
    store.ensureContact(current).block(WAIT);
    assertThrows(
        DomainException.class,
        () ->
            store
                .ensureContact(
                    current.toBuilder()
                        .setEmail("stale@harness.invalid")
                        .setContactVersion("1")
                        .build())
                .block(WAIT));
    assertThrows(
        DomainException.class,
        () ->
            store
                .ensureContact(current.toBuilder().setEmail("forged@harness.invalid").build())
                .block(WAIT));
    assertEquals(
        "current@harness.invalid",
        raw.sql("SELECT email FROM taska.account_notification_settings WHERE user_id=:u")
            .bind("u", USER)
            .map((r, m) -> r.get("email", String.class))
            .one()
            .block(WAIT));
  }

  @Test
  void authorityExpiringAfterEffectsRollsBackInboxDeliveryAndReceipt() {
    UUID event = UUID.randomUUID();
    assertThrows(
        DomainException.class,
        () ->
            as(
                    A,
                    USER,
                    store.admit(
                        A,
                        "issue-service",
                        event,
                        "a".repeat(64),
                        "ISSUE_CREATED",
                        Instant.now().plusMillis(100),
                        db ->
                            store
                                .insert(
                                    db,
                                    A,
                                    "issue-service",
                                    event,
                                    notification(A),
                                    "ORDINARY",
                                    new NativeNotificationStore.Channels(
                                        true, true, false, "v1", 1, 0))
                                .delayElement(Duration.ofMillis(200))))
                .block(WAIT));
    assertNull(as(A, USER, store.receipt(A, "issue-service", event, "a".repeat(64))).block(WAIT));
    assertEquals(
        0L,
        as(A, USER, store.list(principal(A, false), Set.of(PROJECT), false, 10, 0))
            .block(WAIT)
            .unreadCount());
    assertEquals(
        0L,
        operator
            .sql("SELECT count(*) n FROM taska.notification_delivery_requests")
            .map((r, m) -> r.get("n", Long.class))
            .one()
            .block(WAIT));
  }

  private Mono<ru.taska.api.b2b.v1.NotificationAdmission> channelRequest(
      UUID tenant, UUID event, boolean mandatory) {
    String producer = mandatory ? "billing-service" : "issue-service",
        purpose = mandatory ? "MANDATORY" : "ORDINARY";
    Notification n = notification(tenant);
    if (mandatory) {
      n.setProjectId(null);
      n.setNotificationType(NotificationType.PLAN_TERMS_NOTICE);
    }
    var channels =
        new NativeNotificationStore.Channels(true, true, !mandatory, "v1", 1, mandatory ? 0 : 9);
    return store.admit(
        tenant,
        producer,
        event,
        "a".repeat(64),
        n.getNotificationType().name(),
        Instant.now().plusSeconds(10),
        db ->
            store
                .userLock(db, tenant, USER)
                .then(store.insert(db, tenant, producer, event, n, purpose, channels)));
  }

  private long rows(String condition) {
    return operator
        .sql("SELECT count(*) n FROM taska.notification_delivery_requests WHERE " + condition)
        .map((r, m) -> r.get("n", Long.class))
        .one()
        .block(WAIT);
  }

  @Test
  void mandatoryReceiptUsesActualInboxIdentityAndTimeAndReplaysAcrossTenantBoundary() {
    UUID event = UUID.randomUUID();
    var first = as(A, USER, channelRequest(A, event, true)).block(WAIT);
    assertNotNull(first);
    assertTrue(first.hasMandatoryInboxId());
    assertTrue(first.hasInboxCreatedAt());
    var actual =
        operator
            .sql(
                "SELECT id,created_at FROM taska.notifications WHERE tenant_id=:t AND"
                    + " source_event_id=:e AND purpose='MANDATORY'")
            .bind("t", A)
            .bind("e", event)
            .fetch()
            .one()
            .block(WAIT);
    assertNotNull(actual);
    assertEquals(actual.get("id").toString(), first.getMandatoryInboxId());
    assertEquals(
        ((java.time.OffsetDateTime) actual.get("created_at")).toInstant().toString(),
        first.getInboxCreatedAt());
    assertEquals(first, as(A, USER, channelRequest(A, event, true)).block(WAIT));
    assertNull(as(B, USER, store.receipt(B, "billing-service", event, "a".repeat(64))).block(WAIT));
    assertEquals(1L, rows("tenant_id='" + A + "' AND source_event_id='" + event + "'"));
    var ordinary = as(B, USER, channelRequest(B, UUID.randomUUID(), false)).block(WAIT);
    assertNotNull(ordinary);
    assertFalse(ordinary.hasMandatoryInboxId());
    assertFalse(ordinary.hasInboxCreatedAt());
  }

  @Test
  void optOutCancelsOnlyOwnOrdinaryPendingAndOptInNeverReactivatesThem() {
    UUID event = UUID.randomUUID(), accepted = UUID.randomUUID();
    as(A, USER, channelRequest(A, event, false)).block(WAIT);
    as(B, USER, channelRequest(B, event, false)).block(WAIT);
    as(A, USER, channelRequest(A, accepted, false)).block(WAIT);
    as(A, USER, channelRequest(A, UUID.randomUUID(), true)).block(WAIT);
    sql(
        "UPDATE taska.notification_delivery_requests SET status='ACCEPTED' WHERE tenant_id='"
            + A
            + "' AND source_event_id='"
            + accepted
            + "'");
    as(A, USER, store.update(principal(A, false), null, false, false)).block(WAIT);
    assertEquals(2, rows("tenant_id='" + A + "' AND purpose='ORDINARY' AND status='CANCELLED'"));
    assertEquals(2, rows("tenant_id='" + B + "' AND status='PENDING'"));
    assertEquals(2, rows("tenant_id='" + A + "' AND status='ACCEPTED'"));
    assertEquals(1, rows("tenant_id='" + A + "' AND purpose='MANDATORY' AND status='PENDING'"));
    assertEquals(
        2,
        rows(
            "tenant_id='"
                + A
                + "' AND channel='TELEGRAM' AND contact_version=1 AND telegram_version=9"));
    as(A, USER, store.update(principal(A, false), null, true, true)).block(WAIT);
    assertEquals(2, rows("tenant_id='" + A + "' AND status='CANCELLED'"));
    assertEquals(1, rows("tenant_id='" + A + "' AND status='PENDING'"));
  }


  @Test void closedTenantRejectsLateDeliveriesAndKeepsTheOtherInbox() {
    var event=UUID.randomUUID();
    as(A,USER,admit(A,event,"issue-service",true)).block(WAIT);
    as(B,USER,admit(B,event,"issue-service",true)).block(WAIT);
    var readers=new org.springframework.beans.factory.support.StaticListableBeanFactory()
        .getBeanProvider(ru.taska.capability.ManagedDomainReads.class);
    var cleanup=new NotificationTenantCleanup(readers,pool);
    var operation=UUID.randomUUID();
    assertThrows(Exception.class,()->as(B,USER,cleanup.clean(A,operation,USER)).block(WAIT));
    assertTrue(as(A,USER,cleanup.clean(A,operation,USER)).block(WAIT));
    assertTrue(as(A,USER,cleanup.clean(A,operation,USER)).block(WAIT));
    assertThrows(Exception.class,()->as(A,USER,admit(A,UUID.randomUUID(),"issue-service",true)).block(WAIT));
    assertEquals(1L,as(B,USER,store.list(principal(B,true),Set.of(PROJECT),false,10,0)).block(WAIT).unreadCount());
    assertEquals(0L,as(A,USER,store.list(principal(A,true),Set.of(PROJECT),false,10,0)).block(WAIT).unreadCount());
  }

}
