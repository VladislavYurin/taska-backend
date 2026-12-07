package ru.taska.notificationstorage;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import static ru.taska.security.tenant.NotificationTestContext.as;
import static ru.taska.security.tenant.NotificationTestContext.service;

import io.r2dbc.pool.*;
import io.r2dbc.spi.*;
import java.time.*;
import java.util.*;
import org.junit.jupiter.api.*;
import org.springframework.r2dbc.connection.R2dbcTransactionManager;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.transaction.reactive.TransactionalOperator;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.*;
import org.testcontainers.utility.MountableFile;
import reactor.core.publisher.*;
import ru.taska.api.b2b.v1.*;
import ru.taska.api.b2b.v1.NotificationContact;
import ru.taska.capability.CapabilityFacts.Flag;
import ru.taska.config.props.TelegramProperties;
import ru.taska.configuration.PlatformConfigurationSnapshotCache;
import ru.taska.domain.*;
import ru.taska.exception.DomainException;
import ru.taska.r2dbc.TenantTransactionExecutor;
import tools.jackson.databind.ObjectMapper;

@Testcontainers
@Timeout(90)
class NativeDeliveryIntegrationTest {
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
  static NativeDeliveryStore deliveries;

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
    deliveries =
        new NativeDeliveryStore(
            tenants, raw, TransactionalOperator.create(new R2dbcTransactionManager(pool)));
    new NotificationStorageConfiguration().safeNotificationRuntime(pool, true).afterPropertiesSet();
  }

  static void sql(String value) {
    operator.sql(value).fetch().rowsUpdated().block(WAIT);
  }

  @BeforeEach
  void reset() {
    sql(
        "TRUNCATE"
            + " taska.email_delivery_attempts,taska.invitation_email_deliveries,taska.account_private_deliveries,taska.notification_channel_throttle,taska.notifications,taska.processed_events,taska.notification_preferences,taska.notification_delivery_requests,taska.account_notification_settings,taska.account_processed_events,taska.account_notifications,taska.account_message_deliveries,taska.telegram_link_requests,taska.telegram_updates"
            + " CASCADE");
  }

  @AfterAll
  static void close() {
    if (pool != null) pool.disposeLater().block(WAIT);
  }

  NativeNotificationPolicy policy;
  NativeDeliveryTransport transport;
  NativePrivateDeliverySource source;
  NativeDeliveryWorker worker;

  @BeforeEach
  void worker() {
    policy = mock(NativeNotificationPolicy.class);
    transport = mock(NativeDeliveryTransport.class);
    source = mock(NativePrivateDeliverySource.class);
    when(policy.contact(any())).thenAnswer(i -> Mono.just(contact(i.getArgument(0), 1)));
    when(policy.recipients(any(), any(), any()))
        .thenAnswer(i -> Mono.just(Set.copyOf(i.<Collection<UUID>>getArgument(2))));
    when(policy.owner(any(), any())).thenReturn(Mono.just(true));
    flags(true);
    when(transport.send(any())).thenReturn(Mono.empty());
    TelegramProperties tg = new TelegramProperties();
    tg.setEnabled(true);
    tg.setBotUsername("TaskaTestBot");
    tg.setBotToken("fake-only");
    tg.setWebhookSecret("fake-only");
    worker = new NativeDeliveryWorker(deliveries, store, policy, transport, source, tg);
  }

  NotificationContact contact(UUID user, long v) {
    return NotificationContact.newBuilder()
        .setUserId(user.toString())
        .setFound(true)
        .setActive(true)
        .setEmail("owned@example.test")
        .setContactVersion("" + v)
        .build();
  }

  void flags(boolean on) {
    var lease = mock(PlatformConfigurationSnapshotCache.Lease.class);
    when(lease.flags()).thenReturn(Map.of(Flag.EMAIL, on, Flag.TELEGRAM, on, Flag.INBOX, on));
    when(lease.validUntil()).thenReturn(Instant.now().plusSeconds(30));
    when(policy.flags()).thenReturn(Mono.just(lease));
  }

  <T> T run(UUID t, Mono<T> m) {
    return service(
            t,
            "notification-service",
            t == null ? "runAccountNotificationDelivery" : "runTenantNotificationDelivery",
            Set.of("notifications:deliver"),
            "NOTIFICATION_DELIVERY",
            m)
        .block(WAIT);
  }

  List<NativeDeliveryStore.Job> claim(UUID t, NativeDeliveryStore.Queue q) {
    return run(t, deliveries.claim(q, t));
  }

  UUID enqueue(UUID t, UUID event, boolean telegram) {
    if (telegram)
      sql(
          "INSERT INTO taska.notification_preferences(tenant_id,user_id,telegram_enabled) VALUES('"
              + t
              + "','"
              + USER
              + "',true) ON CONFLICT(tenant_id,user_id) DO UPDATE SET telegram_enabled=true");
    Notification n =
        Notification.builder()
            .userId(USER)
            .projectId(PROJECT)
            .notificationType(NotificationType.ISSUE_CREATED)
            .title("Private inbox title")
            .body("Private body must not enter transport")
            .build();
    as(
            t,
            USER,
            store.admit(
                t,
                "issue-service",
                event,
                "a".repeat(64),
                "IssueCreated",
                Instant.now().plusSeconds(10),
                db ->
                    store.insert(
                        db,
                        t,
                        "issue-service",
                        event,
                        n,
                        "ORDINARY",
                        new NativeNotificationStore.Channels(true, true, telegram, "1", 1, 1L))))
        .block(WAIT);
    return event;
  }

  String status(NativeDeliveryStore.Job j) {
    return operator
        .sql("SELECT status FROM taska." + j.queue().table + " WHERE id=:id")
        .bind("id", j.id())
        .map((r, m) -> r.get("status", String.class))
        .one()
        .block(WAIT);
  }

  long count(String table) {
    return operator
        .sql("SELECT count(*) AS n FROM taska." + table)
        .map((r, m) -> r.get("n", Long.class))
        .one()
        .block(WAIT);
  }

  void due(NativeDeliveryStore.Job j) {
    sql(
        "UPDATE taska."
            + j.queue().table
            + " SET next_attempt_at=now()-interval '1 second',lease_until=now()-interval '1 second'"
            + " WHERE id='"
            + j.id()
            + "'");
  }

  @Test
  void concurrentTenantClaimsAndStaleEpochCannotComplete() {
    UUID event = UUID.randomUUID();
    enqueue(A, event, false);
    enqueue(B, event, false);
    var pair =
        Mono.zip(
                service(
                    A,
                    "notification-service",
                    "runTenantNotificationDelivery",
                    Set.of("notifications:deliver"),
                    "NOTIFICATION_DELIVERY",
                    deliveries.claim(NativeDeliveryStore.Queue.TENANT, A)),
                service(
                    A,
                    "notification-service",
                    "runTenantNotificationDelivery",
                    Set.of("notifications:deliver"),
                    "NOTIFICATION_DELIVERY",
                    deliveries.claim(NativeDeliveryStore.Queue.TENANT, A)))
            .block(WAIT);
    assertEquals(1, pair.getT1().size() + pair.getT2().size());
    var old = pair.getT1().isEmpty() ? pair.getT2().getFirst() : pair.getT1().getFirst();
    var b = claim(B, NativeDeliveryStore.Queue.TENANT).getFirst();
    assertEquals(event, b.event());
    assertEquals(B, b.tenant());
    due(old);
    var fresh = claim(A, NativeDeliveryStore.Queue.TENANT).getFirst();
    assertEquals(old.epoch() + 1, fresh.epoch());
    assertEquals(event, fresh.event());
    assertFalse(run(A, deliveries.finish(old, "DELIVERED", null)));
    assertFalse(run(A, deliveries.accept(old, Instant.now().plusSeconds(5))));
    run(A, worker.attempt(fresh));
    assertEquals("DELIVERED", status(fresh));
    assertEquals("PENDING", status(b));
    assertEquals(1, count("email_delivery_attempts"));
    assertThrows(
        Exception.class, () -> run(B, deliveries.claim(NativeDeliveryStore.Queue.TENANT, A)));
  }

  @Test
  void retryIsAcceptedAndIndependentOfTelegramAndFlagSwitch() {
    store.ensureContact(contact(USER, 1)).block(WAIT);
    sql(
        "UPDATE taska.account_notification_settings SET"
            + " telegram_enabled=true,telegram_chat_id=123,telegram_bot_username='TaskaTestBot'"
            + " WHERE user_id='"
            + USER
            + "'");
    enqueue(A, UUID.randomUUID(), true);
    var jobs = claim(A, NativeDeliveryStore.Queue.TENANT);
    when(transport.send(any()))
        .thenAnswer(
            i ->
                i.<NativeDeliveryTransport.Message>getArgument(0).channel().equals("EMAIL")
                    ? Mono.error(new RuntimeException("SECRET_SMTP_BODY"))
                    : Mono.empty());
    for (var j : jobs) run(A, worker.attempt(j));
    var email = jobs.stream().filter(j -> j.channel().equals("EMAIL")).findFirst().orElseThrow();
    var tg = jobs.stream().filter(j -> j.channel().equals("TELEGRAM")).findFirst().orElseThrow();
    assertEquals("ACCEPTED", status(email));
    assertEquals("DELIVERED", status(tg));
    assertEquals(1, count("notifications"));
    flags(false);
    doReturn(Mono.empty()).when(transport).send(any());
    due(email);
    var retry = claim(A, NativeDeliveryStore.Queue.TENANT).getFirst();
    assertTrue(retry.accepted());
    run(A, worker.attempt(retry));
    assertEquals("DELIVERED", status(retry));
    assertEquals(1, count("notifications"));
    assertEquals(2, count("email_delivery_attempts"));
    assertEquals(
        "TEMPORARY",
        operator
            .sql("SELECT error_code FROM taska.email_delivery_attempts WHERE status='RETRY'")
            .map((r, m) -> r.get("error_code", String.class))
            .one()
            .block(WAIT));
  }

  @Test
  void flagOffDoesNotBuildBacklogAndRevocationsCancel() {
    enqueue(A, UUID.randomUUID(), false);
    var j = claim(A, NativeDeliveryStore.Queue.TENANT).getFirst();
    flags(false);
    run(A, worker.attempt(j));
    assertEquals("CANCELLED", status(j));
    flags(true);
    assertTrue(claim(A, NativeDeliveryStore.Queue.TENANT).isEmpty());
    verifyNoInteractions(transport);
    enqueue(A, UUID.randomUUID(), false);
    j = claim(A, NativeDeliveryStore.Queue.TENANT).getFirst();
    doReturn(Mono.just(Set.of())).when(policy).recipients(eq(A), any(), any());
    run(A, worker.attempt(j));
    assertEquals("CANCELLED", status(j));
    verifyNoInteractions(transport);
  }

  @Test
  void contactChangeAndFormerOwnerNeverReceiveOldQueuedData() {
    enqueue(A, UUID.randomUUID(), false);
    var j = claim(A, NativeDeliveryStore.Queue.TENANT).getFirst();
    when(policy.contact(USER)).thenReturn(Mono.just(contact(USER, 2)));
    run(A, worker.attempt(j));
    assertEquals("CANCELLED", status(j));
    sql(
        "UPDATE taska.notification_delivery_requests SET purpose='MANDATORY' WHERE id='"
            + j.id()
            + "'");
    enqueue(B, UUID.randomUUID(), false);
    j = claim(B, NativeDeliveryStore.Queue.TENANT).getFirst();
    sql(
        "UPDATE taska.notification_delivery_requests SET"
            + " purpose='MANDATORY',status='PENDING',lease_until=NULL WHERE id='"
            + j.id()
            + "'");
    j = claim(B, NativeDeliveryStore.Queue.TENANT).getFirst();
    when(policy.owner(B, USER)).thenReturn(Mono.just(false));
    run(B, worker.attempt(j));
    assertEquals("CANCELLED", status(j));
    verifyNoInteractions(transport);
  }

  @Test
  void primaryOutageRetriesWithoutSendAndBudgetExhausts() {
    enqueue(A, UUID.randomUUID(), false);
    when(policy.contact(USER)).thenReturn(Mono.error(new RuntimeException("private-primary-body")));
    NativeDeliveryStore.Job j = null;
    for (int n = 0; n < 8; n++) {
      j = claim(A, NativeDeliveryStore.Queue.TENANT).getFirst();
      run(A, worker.attempt(j));
      if (n < 7) due(j);
    }
    assertEquals("FAILED", status(j));
    assertEquals(8, count("email_delivery_attempts"));
    assertEquals(1, count("notifications"));
    verifyNoInteractions(transport);
  }

  NativeDeliveryRpc rpc() {
    return new NativeDeliveryRpc(
        deliveries,
        worker,
        new NativeNotificationEvents(null, null, null, new ObjectMapper(), null));
  }

  EnqueuePrivateDeliveryRequest privateRequest(UUID event) {
    return EnqueuePrivateDeliveryRequest.newBuilder()
        .setEventId(event.toString())
        .setIdentityId(UUID.randomUUID().toString())
        .setSecretRef(UUID.randomUUID().toString())
        .setPurpose(PrivateDeliveryPurpose.TENANT_INVITATION)
        .setExpiresAt(Instant.now().plusSeconds(120).toString())
        .build();
  }

  <T> T producer(UUID t, Mono<T> m) {
    return service(
            t,
            t == null ? "auth-service" : "tenant-service",
            t == null ? "enqueueAccountPrivateDelivery" : "enqueueTenantPrivateDelivery",
            Set.of("notifications:publish"),
            "NOTIFICATION_INGEST",
            m)
        .block(WAIT);
  }

  PreparedPrivateDelivery prepared(NativeDeliveryStore.Job j) {
    var b =
        PreparedPrivateDelivery.newBuilder()
            .setDeliveryId(j.id().toString())
            .setEventId(j.event().toString())
            .setIdentityId(j.identity().toString())
            .setSecretRef(j.secretRef().toString())
            .setPurpose(PrivateDeliveryPurpose.valueOf(j.purpose()))
            .setActive(true)
            .setExpiresAt(j.expires().toString())
            .setValidUntil(Instant.now().plusSeconds(4).toString())
            .setEmail("same@example.test")
            .setSecret("OWNED_PRIVATE_TOKEN_" + j.tenant());
    if (j.tenant() != null) b.setTenantId(j.tenant().toString());
    return b.build();
  }

  @Test
  void invitationsTwoCompaniesSameEmailHaveIndependentHandlesAndNoReplayEffects() {
    var r = privateRequest(UUID.randomUUID());
    var one = producer(A, rpc().enqueue(r, true));
    var again = producer(A, rpc().enqueue(r, true));
    assertEquals(one, again);
    var two =
        producer(
            B,
            rpc().enqueue(r.toBuilder().setSecretRef(UUID.randomUUID().toString()).build(), true));
    assertNotEquals(one.getDeliveryId(), two.getDeliveryId());
    assertThrows(
        DomainException.class,
        () ->
            producer(
                A,
                rpc()
                    .enqueue(
                        r.toBuilder().setSecretRef(UUID.randomUUID().toString()).build(), true)));
    when(source.prepare(any())).thenAnswer(i -> Mono.just(prepared(i.getArgument(0))));
    var ja = claim(A, NativeDeliveryStore.Queue.INVITATION).getFirst();
    var jb = claim(B, NativeDeliveryStore.Queue.INVITATION).getFirst();
    run(A, worker.attempt(ja));
    run(B, worker.attempt(jb));
    var messages = org.mockito.ArgumentCaptor.forClass(NativeDeliveryTransport.Message.class);
    verify(transport, times(2)).send(messages.capture());
    assertTrue(messages.getAllValues().get(0).body().contains(A.toString()));
    assertTrue(messages.getAllValues().get(1).body().contains(B.toString()));
    assertFalse(messages.getAllValues().get(0).toString().contains("TOKEN"));
    assertEquals(0, count("notifications"));
    assertEquals(2, count("email_delivery_attempts"));
  }

  @Test
  void expiredAndRevokedInvitationCannotBeRevived() {
    var r = privateRequest(UUID.randomUUID());
    producer(A, rpc().enqueue(r, true));
    var old = claim(A, NativeDeliveryStore.Queue.INVITATION).getFirst();
    sql(
        "UPDATE taska.invitation_email_deliveries SET expires_at=now()-interval '1"
            + " second',lease_until=now()-interval '1 second' WHERE id='"
            + old.id()
            + "'");
    assertTrue(claim(A, NativeDeliveryStore.Queue.INVITATION).isEmpty());
    assertEquals("CANCELLED", status(old));
    assertFalse(run(A, deliveries.finish(old, "DELIVERED", null)));
    verifyNoInteractions(transport);
    producer(B, rpc().enqueue(privateRequest(UUID.randomUUID()), true));
    var j = claim(B, NativeDeliveryStore.Queue.INVITATION).getFirst();
    when(source.prepare(any()))
        .thenReturn(Mono.just(prepared(j).toBuilder().setActive(false).build()));
    run(B, worker.attempt(j));
    assertEquals("CANCELLED", status(j));
    verifyNoInteractions(transport);
  }

  @Test
  void wrongSourceTenantCannotMixSecretAndGlobalPurposeIsSeparate() {
    var r = privateRequest(UUID.randomUUID());
    producer(A, rpc().enqueue(r, true));
    var j = claim(A, NativeDeliveryStore.Queue.INVITATION).getFirst();
    when(source.prepare(any()))
        .thenReturn(Mono.just(prepared(j).toBuilder().setTenantId(B.toString()).build()));
    run(A, worker.attempt(j));
    assertEquals("PENDING", status(j));
    verifyNoInteractions(transport);
    var global = r.toBuilder().setPurpose(PrivateDeliveryPurpose.ACCOUNT_RECOVERY).build();
    producer(null, rpc().enqueue(global, false));
    var g = claim(null, NativeDeliveryStore.Queue.PRIVATE_ACCOUNT).getFirst();
    assertNull(g.tenant());
    assertEquals("ACCOUNT_RECOVERY", g.purpose());
    when(source.prepare(any())).thenAnswer(i -> Mono.just(prepared(i.getArgument(0))));
    run(null, worker.attempt(g));
    assertEquals("DELIVERED", status(g));
    assertEquals(0, count("account_notifications"));
  }

  @Test
  void wrongIdentityPurposeScopeAndMissingTenantAreDenied() {
    var r = privateRequest(UUID.randomUUID());
    for (var bad :
        List.of(
            service(
                A,
                "issue-service",
                "enqueueTenantPrivateDelivery",
                Set.of("notifications:publish"),
                "NOTIFICATION_INGEST",
                rpc().enqueue(r, true)),
            service(
                A,
                "tenant-service",
                "enqueueTenantPrivateDelivery",
                Set.of("notifications:publish"),
                "outbox",
                rpc().enqueue(r, true)),
            service(
                A,
                "tenant-service",
                "enqueueTenantPrivateDelivery",
                Set.of("notifications:publish", "write"),
                "NOTIFICATION_INGEST",
                rpc().enqueue(r, true)),
            service(
                null,
                "tenant-service",
                "enqueueTenantPrivateDelivery",
                Set.of("notifications:publish"),
                "NOTIFICATION_INGEST",
                rpc().enqueue(r, true))))
      assertThrows(DomainException.class, () -> bad.block(WAIT));
    assertThrows(
        DomainException.class,
        () ->
            service(
                    A,
                    "api-gateway",
                    "runTenantNotificationDelivery",
                    Set.of("notifications:deliver"),
                    "NOTIFICATION_DELIVERY",
                    worker.run(true))
                .block(WAIT));
    assertEquals(0, count("invitation_email_deliveries"));
  }

  @Test
  void globalSecurityKeepsOriginalEventAndMandatoryRetriesKeepInbox() {
    UUID event = UUID.randomUUID();
    Notification n =
        Notification.builder()
            .userId(USER)
            .notificationType(NotificationType.USER_BLOCKED)
            .title("Security")
            .body("Safe account text")
            .build();
    run(
        null,
        store.admitAccount(
            "auth-service",
            event,
            "b".repeat(64),
            contact(USER, 1),
            n,
            Instant.now().plusSeconds(10)));
    var global = claim(null, NativeDeliveryStore.Queue.ACCOUNT).getFirst();
    assertEquals(event, global.event());
    assertNull(global.tenant());
    flags(false);
    run(null, worker.attempt(global));
    assertEquals("DELIVERED", status(global));
    assertEquals(1, count("account_notifications"));
    UUID notice = UUID.randomUUID();
    n = n.toBuilder().notificationType(NotificationType.BILLING_NOTICE).build();
    final Notification noticeMessage = n;
    as(
            A,
            USER,
            store.admit(
                A,
                "billing-service",
                notice,
                "c".repeat(64),
                "OwnerNotice",
                Instant.now().plusSeconds(10),
                db ->
                    store.insert(
                        db,
                        A,
                        "billing-service",
                        notice,
                        noticeMessage,
                        "MANDATORY",
                        new NativeNotificationStore.Channels(
                            true, true, false, "mandatory", 1, 1))))
        .block(WAIT);
    var job = claim(A, NativeDeliveryStore.Queue.TENANT).getFirst();
    doReturn(Mono.error(new RuntimeException("SECRET_SMTP_BODY"))).when(transport).send(any());
    run(A, worker.attempt(job));
    assertEquals("ACCEPTED", status(job));
    due(job);
    doReturn(Mono.empty()).when(transport).send(any());
    run(A, worker.attempt(claim(A, NativeDeliveryStore.Queue.TENANT).getFirst()));
    assertEquals("DELIVERED", status(job));
    assertEquals(1, count("notifications"));
    assertEquals(1, count("processed_events"));
  }

  @Test
  void acceptanceFencesDestinationAndPreferenceRaces() {
    enqueue(A, UUID.randomUUID(), false);
    var j = claim(A, NativeDeliveryStore.Queue.TENANT).getFirst();
    store.ensureContact(contact(USER, 1)).block(WAIT);
    sql(
        "UPDATE taska.account_notification_settings SET contact_version=2 WHERE user_id='"
            + USER
            + "'");
    assertFalse(run(A, deliveries.accept(j, Instant.now().plusSeconds(5))));
    sql(
        "UPDATE taska.account_notification_settings SET contact_version=1 WHERE user_id='"
            + USER
            + "'");
    sql(
        "INSERT INTO taska.notification_preferences(tenant_id,user_id,email_enabled) VALUES('"
            + A
            + "','"
            + USER
            + "',false)");
    assertFalse(run(A, deliveries.accept(j, Instant.now().plusSeconds(5))));
    verifyNoInteractions(transport);
  }

  @Test
  void expiredPrivateCompletionAndOldPermanentResultCannotMutateCurrentBinding() {
    producer(A, rpc().enqueue(privateRequest(UUID.randomUUID()), true));
    var invitation = claim(A, NativeDeliveryStore.Queue.INVITATION).getFirst();
    when(source.prepare(any())).thenAnswer(i -> Mono.just(prepared(i.getArgument(0))));
    doAnswer(
            i ->
                Mono.fromRunnable(
                    () ->
                        sql(
                            "UPDATE taska.invitation_email_deliveries SET expires_at=now()-interval"
                                + " '1 second' WHERE id='"
                                + invitation.id()
                                + "'")))
        .when(transport)
        .send(any());
    run(A, worker.attempt(invitation));
    assertNotEquals("DELIVERED", status(invitation));
    due(invitation);
    assertTrue(claim(A, NativeDeliveryStore.Queue.INVITATION).isEmpty());
    assertEquals("CANCELLED", status(invitation));
    store.ensureContact(contact(USER, 1)).block(WAIT);
    sql(
        "UPDATE taska.account_notification_settings SET"
            + " telegram_enabled=true,telegram_chat_id=123,telegram_bot_username='TaskaTestBot'"
            + " WHERE user_id='"
            + USER
            + "'");
    enqueue(B, UUID.randomUUID(), true);
    var old =
        claim(B, NativeDeliveryStore.Queue.TENANT).stream()
            .filter(j -> j.channel().equals("TELEGRAM"))
            .findFirst()
            .orElseThrow();
    due(old);
    var fresh = claim(B, NativeDeliveryStore.Queue.TENANT).getFirst();
    assertEquals(old.id(), fresh.id());
    assertFalse(run(B, deliveries.finish(old, "FAILED", "PERMANENT")));
    assertEquals(1L, deliveries.destination(USER).block(WAIT).bindingVersion());
    assertTrue(run(B, deliveries.finish(fresh, "FAILED", "PERMANENT")));
    assertEquals(2L, deliveries.destination(USER).block(WAIT).bindingVersion());
    assertFalse(deliveries.destination(USER).block(WAIT).ready());
  }

  @Test
  void botCapacityWaitDoesNotExhaustTransportBudget() {
    store.ensureContact(contact(USER, 1)).block(WAIT);
    sql(
        "UPDATE taska.account_notification_settings SET"
            + " telegram_enabled=true,telegram_chat_id=123,telegram_bot_username='TaskaTestBot'"
            + " WHERE user_id='"
            + USER
            + "'");
    enqueue(A, UUID.randomUUID(), true);
    var j =
        claim(A, NativeDeliveryStore.Queue.TENANT).stream()
            .filter(x -> x.channel().equals("TELEGRAM"))
            .findFirst()
            .orElseThrow();
    assertTrue(deliveries.telegramSlot().block(WAIT));
    deliveries.telegramBackoff(86400).block(WAIT);
    run(A, worker.attempt(j));
    assertEquals("ACCEPTED", status(j));
    assertEquals(
        0,
        operator
            .sql("SELECT attempts FROM taska.notification_delivery_requests WHERE id=:id")
            .bind("id", j.id())
            .map((r, m) -> r.get("attempts", Integer.class))
            .one()
            .block(WAIT));
    verifyNoInteractions(transport);
    assertTrue(claim(A, NativeDeliveryStore.Queue.TENANT).isEmpty());
  }
}
