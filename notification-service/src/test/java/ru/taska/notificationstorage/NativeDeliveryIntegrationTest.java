package ru.taska.notificationstorage;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static ru.taska.security.tenant.NotificationTestContext.as;
import static ru.taska.security.tenant.NotificationTestContext.service;

import io.grpc.Status;
import io.r2dbc.pool.ConnectionPool;
import io.r2dbc.pool.ConnectionPoolConfiguration;
import io.r2dbc.spi.ConnectionFactories;
import io.r2dbc.spi.ConnectionFactory;
import io.r2dbc.spi.ConnectionFactoryOptions;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import mapper.GrpcErrorDetails;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.r2dbc.connection.R2dbcTransactionManager;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.transaction.reactive.TransactionalOperator;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.MountableFile;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.EnqueuePrivateDeliveryRequest;
import ru.taska.api.b2b.v1.NotificationContact;
import ru.taska.api.b2b.v1.PreparedPrivateDelivery;
import ru.taska.api.b2b.v1.PrivateDeliveryPurpose;
import ru.taska.api.b2b.v1.ReadTenantInvitationDeliveryRequest;
import ru.taska.api.b2b.v1.TenantInvitationDeliveryState;
import ru.taska.capability.CapabilityFacts.Flag;
import ru.taska.config.props.TelegramProperties;
import ru.taska.configuration.PlatformConfigurationSnapshotCache;
import ru.taska.domain.Notification;
import ru.taska.domain.NotificationType;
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
    when(policy.ownerCompany(any(), any())).thenReturn(Mono.just(""));
    when(policy.projectMailCompany(any(), any())).thenReturn(Mono.just(""));
    flags(true);
    when(transport.send(any())).thenReturn(Mono.empty());
    TelegramProperties tg = new TelegramProperties();
    tg.setEnabled(true);
    tg.setBotUsername("TaskaTestBot");
    tg.setBotToken("fake-only");
    tg.setWebhookSecret("fake-only");
    worker = new NativeDeliveryWorker(deliveries, store, policy, transport, source, tg,
        "https://app.example.test/join", new ru.taska.brand.ProductBrand("A&B <Lab> 10%"));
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
                    ? Mono.error(new ru.taska.service.DeliveryFailure("TEMPORARY",false,false,0))
                    : Mono.empty());
    for (var j : jobs) run(A, worker.attempt(j));
    var email = jobs.stream().filter(j -> j.channel().equals("EMAIL")).findFirst().orElseThrow();
    var tg = jobs.stream().filter(j -> j.channel().equals("TELEGRAM")).findFirst().orElseThrow();
    assertEquals("ACCEPTED", status(email));
    assertEquals("DELIVERED", status(tg));
    var sent = org.mockito.ArgumentCaptor.forClass(NativeDeliveryTransport.Message.class);
    verify(transport, times(2)).send(sent.capture());
    var telegram = sent.getAllValues().stream()
        .filter(message -> "TELEGRAM".equals(message.channel()))
        .findFirst().orElseThrow();
    assertEquals("You have new activity. Open your notifications for details.", telegram.body());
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
    when(policy.ownerCompany(B, USER)).thenReturn(Mono.empty());
    run(B, worker.attempt(j));
    assertEquals("CANCELLED", status(j));
    verifyNoInteractions(transport);
  }

  @Test
  void unavailableProjectAuthorityRetriesButConfirmedRevocationCancels() {
    enqueue(A, UUID.randomUUID(), false);
    var job = claim(A, NativeDeliveryStore.Queue.TENANT).getFirst();
    doReturn(Mono.error(NativeNotificationPolicy.unavailable()), Mono.just(Set.of(USER)))
        .when(policy).recipients(eq(A), any(), any());
    run(A, worker.attempt(job));
    assertEquals("PENDING", status(job));

    due(job);
    when(policy.projectMailCompany(A, USER)).thenReturn(Mono.empty());
    var retry = claim(A, NativeDeliveryStore.Queue.TENANT).getFirst();
    run(A, worker.attempt(retry));
    assertEquals("CANCELLED", status(retry));
    verifyNoInteractions(transport);
  }

  @Test
  void unavailableBillingAuthorityRetriesAndOldSourceDeliversWithoutName() {
    var event = enqueue(A, UUID.randomUUID(), false);
    sql("UPDATE taska.notification_delivery_requests SET purpose='MANDATORY' WHERE source_event_id='"
        + event + "'");
    var job = claim(A, NativeDeliveryStore.Queue.TENANT).getFirst();
    when(policy.ownerCompany(A, USER))
        .thenReturn(Mono.error(NativeNotificationPolicy.unavailable()), Mono.just(""));
    run(A, worker.attempt(job));
    assertEquals("PENDING", status(job));
    verifyNoInteractions(transport);

    due(job);
    var retry = claim(A, NativeDeliveryStore.Queue.TENANT).getFirst();
    run(A, worker.attempt(retry));
    assertEquals("DELIVERED", status(retry));
    var message = org.mockito.ArgumentCaptor.forClass(NativeDeliveryTransport.Message.class);
    verify(transport).send(message.capture());
    assertNull(message.getValue().letter().company());
  }

  @Test
  void projectEmailCanBeDeliveredWithoutCompanyNameAfterAccessCheck() {
    enqueue(A, UUID.randomUUID(), false);
    var job = claim(A, NativeDeliveryStore.Queue.TENANT).getFirst();
    run(A, worker.attempt(job));

    assertEquals("DELIVERED", status(job));
    var message = org.mockito.ArgumentCaptor.forClass(NativeDeliveryTransport.Message.class);
    verify(transport).send(message.capture());
    assertNull(message.getValue().letter().company());
  }

  @Test
  void fairSchedulerUsesOnlyAllowedTenantAndConsumesItsWakeup() {
    sql("TRUNCATE taska.tenant_work_signals,taska.tenant_work_partitions");
    enqueue(A, UUID.randomUUID(), false);
    enqueue(B, UUID.randomUUID(), false);
    var queue=new ru.taska.jobs.TenantWorkScheduler(raw,"EMAIL");
    var seen=new java.util.ArrayList<UUID>();
    for(var tenant:List.of(B,A)){
       assertEquals(1,queue.run(1,List.of(tenant),lease->{
          seen.add(lease.tenantId());
          return service(tenant,"notification-service","runTenantNotificationDelivery",Set.of("notifications:deliver"),
              "NOTIFICATION_DELIVERY",worker.run(lease)).then();
       }).block(WAIT));
    }
    assertEquals(List.of(B,A),seen);
    assertEquals(0,queue.run(2,lease->Mono.error(new IllegalStateException("Duplicate delivery"))).block(WAIT));
    verify(transport,times(2)).send(any());
  }

  private long ambiguousMail(UUID tenant) {
    try (var sql = getClass().getResourceAsStream("/operations/ambiguous-smtp.sql")) {
      var query = new String(sql.readAllBytes(), java.nio.charset.StandardCharsets.UTF_8);
      return run(tenant, tenants.execute(db -> db.sql(query)
          .map((row, metadata) -> row.get("unresolved", Long.class)).one()));
    } catch (java.io.IOException error) {
      throw new java.io.UncheckedIOException(error);
    }
  }

  @Test
  void unknownSmtpAcceptanceCannotResendAfterLeaseExpiry() {
    enqueue(A, UUID.randomUUID(), false);
    var job=claim(A,NativeDeliveryStore.Queue.TENANT).getFirst();
    when(transport.send(any())).thenReturn(Mono.error(new java.util.concurrent.TimeoutException()));
    run(A,worker.attempt(job));
    assertEquals(0L, ambiguousMail(A));
    due(job);
    assertEquals(1L, ambiguousMail(A));
    assertEquals(0L, ambiguousMail(B));
    assertTrue(claim(A,NativeDeliveryStore.Queue.TENANT).isEmpty());
    assertEquals("ACCEPTED",status(job));
    verify(transport,times(1)).send(any());
    assertEquals(1L,operator.sql("SELECT count(*) n FROM taska.notification_delivery_requests WHERE sending_at IS NOT NULL")
        .map((r,m)->r.get("n",Long.class)).one().block(WAIT));
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(ints = {1, 10})
  void expiredInvitationRemainsVisibleUntilUnknownSendIsReconciled(int attempts) {
    producer(A, rpc().enqueue(privateRequest(UUID.randomUUID()), true));
    var job = claim(A, NativeDeliveryStore.Queue.INVITATION).getFirst();
    when(source.prepare(any())).thenAnswer(i -> Mono.just(prepared(i.getArgument(0))));
    when(transport.send(any())).thenReturn(Mono.error(new java.util.concurrent.TimeoutException()));
    run(A, worker.attempt(job));
    assertEquals("ACCEPTED", status(job));
    assertEquals(0L, ambiguousMail(A));
    sql("UPDATE taska.invitation_email_deliveries SET attempts=" + attempts
        + ",expires_at=now()-interval '1 second',lease_until=now()-interval '1 second' WHERE id='"
        + job.id() + "'");
    assertEquals(1L, ambiguousMail(A));
    assertTrue(claim(A, NativeDeliveryStore.Queue.INVITATION).isEmpty());
    assertEquals(attempts == 10 ? "FAILED" : "CANCELLED", status(job));
    assertEquals(1L, ambiguousMail(A));
    assertEquals(0L, ambiguousMail(B));
    verify(transport, times(1)).send(any());
  }

  @Test
  void primaryOutageRetriesWithoutSendAndBudgetExhausts() {
    enqueue(A, UUID.randomUUID(), false);
    when(policy.contact(USER)).thenReturn(Mono.error(new RuntimeException("private-primary-body")));
    NativeDeliveryStore.Job j = null;
    for (int n = 0; n < 10; n++) {
      j = claim(A, NativeDeliveryStore.Queue.TENANT).getFirst();
      run(A, worker.attempt(j));
      if (n < 9) due(j);
    }
    assertEquals("FAILED", status(j));
    assertEquals(10, count("email_delivery_attempts"));
    assertEquals(1, count("notifications"));
    verifyNoInteractions(transport);
  }

  NativeDeliveryRpc rpc() {
    return new NativeDeliveryRpc(
        deliveries,
        worker,
        new NativeNotificationEvents(null, null, null, new ObjectMapper(), null));
  }

  @Test
  void invitationKeyMismatchTerminatesDeliveryWithoutSending() {
    producer(A, rpc().enqueue(privateRequest(UUID.randomUUID()), true));
    var job = claim(A, NativeDeliveryStore.Queue.INVITATION).getFirst();
    when(source.prepare(any())).thenReturn(Mono.error(
        Status.FAILED_PRECONDITION.asRuntimeException(
            GrpcErrorDetails.encode(Map.of("code", "INVITATION_KEY_MISMATCH")))));

    run(A, worker.attempt(job));

    assertEquals("FAILED", status(job));
    verifyNoInteractions(transport);
    assertTrue(claim(A, NativeDeliveryStore.Queue.INVITATION).isEmpty());
  }

  @Test
  void invitationWithoutJoinUrlRemainsPendingWithoutFetchingToken() {
    producer(A, rpc().enqueue(privateRequest(UUID.randomUUID()), true));
    var job = claim(A, NativeDeliveryStore.Queue.INVITATION).getFirst();
    var unconfigured = new NativeDeliveryWorker(
        deliveries, store, policy, transport, source, new TelegramProperties(), "");

    run(A, unconfigured.attempt(job));

    assertEquals("PENDING", status(job));
    verifyNoInteractions(source, transport);
  }

  @Test
  void deliveredInvitationReceiptPreservesTimestampAtExpiry() {
    Instant expires = Instant.now().plusSeconds(120).truncatedTo(java.time.temporal.ChronoUnit.SECONDS);
    var request = privateRequest(UUID.randomUUID()).toBuilder().setExpiresAt(expires.toString()).build();
    producer(A, rpc().enqueue(request, true));
    sql("UPDATE taska.invitation_email_deliveries SET status='DELIVERED',updated_at=expires_at"
        + " WHERE source_event_id='" + request.getEventId() + "'");
    var receiptRequest = ReadTenantInvitationDeliveryRequest.newBuilder()
        .setEventId(request.getEventId()).setIdentityId(request.getIdentityId())
        .setSecretRef(request.getSecretRef()).build();

    var receipt = service(A, "tenant-service", "readTenantInvitationDelivery",
        Set.of("notifications:receipt"), "NOTIFICATION_INGEST",
        rpc().invitationDeliveryState(receiptRequest)).block(WAIT);

    assertEquals(TenantInvitationDeliveryState.State.DELIVERED, receipt.getState());
    assertEquals(expires, Instant.parse(receipt.getSentAt()));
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
            .setSecret("TENANT_INVITATION".equals(j.purpose())
                ? "tki_" + Base64.getUrlEncoder().withoutPadding().encodeToString(new byte[64])
                : "OWNED_PRIVATE_TOKEN_" + j.tenant());
    if (j.tenant() != null) b.setTenantId(j.tenant().toString());
    if ("TENANT_INVITATION".equals(j.purpose()))
      b.setTenantName(j.tenant().equals(A) ? "Company A" : "Company B");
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
    assertTrue(messages.getAllValues().get(0).letter().company().contains("Company A"));
    assertTrue(messages.getAllValues().get(1).letter().company().contains("Company B"));
    for (var message : messages.getAllValues()) {
      assertEquals("Accept invitation", message.letter().label());
      assertNotNull(message.letter().expires());
      assertTrue(message.letter().url().contains("/join?token="));
      assertFalse(message.letter().intro().contains(message.tenant().toString()));
    }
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
  void signupUsesTrustedRootAndSuppressesInjectedDestination() {
    var request = privateRequest(UUID.randomUUID()).toBuilder()
        .setPurpose(PrivateDeliveryPurpose.ACCOUNT_CONFIRMATION).build();
    producer(null, rpc().enqueue(request, false));
    var job = claim(null, NativeDeliveryStore.Queue.PRIVATE_ACCOUNT).getFirst();
    var confirmation = prepared(job).toBuilder()
        .setConfirmationKind(PreparedPrivateDelivery.ConfirmationKind.SIGNUP)
        .setSecret("x".repeat(43)).build();
    when(source.prepare(any())).thenReturn(Mono.just(confirmation));
    run(null, worker.attempt(job));
    var message = org.mockito.ArgumentCaptor.forClass(NativeDeliveryTransport.Message.class);
    verify(transport).send(message.capture());
    var letter = message.getValue().registration();
    assertEquals(ru.taska.service.EmailMessageFactory.Registration.SIGNUP, letter.kind());
    assertEquals("https://app.example.test/?token=" + confirmation.getSecret(), letter.link());
    assertFalse(letter.toString().contains(confirmation.getSecret()));
    assertEquals(0, count("account_notifications"));
    assertEquals("DELIVERED", status(job));

    producer(null, rpc().enqueue(privateRequest(UUID.randomUUID()).toBuilder()
        .setPurpose(PrivateDeliveryPurpose.ACCOUNT_CONFIRMATION).build(), false));
    var wrong = claim(null, NativeDeliveryStore.Queue.PRIVATE_ACCOUNT).getFirst();
    when(source.prepare(any())).thenReturn(Mono.just(prepared(wrong).toBuilder()
        .setConfirmationKind(PreparedPrivateDelivery.ConfirmationKind.SIGNUP)
        .setSecret("x".repeat(43)).setActionUrl("https://unrelated.invalid/").build()));
    run(null, worker.attempt(wrong));
    verify(transport, times(1)).send(any());
  }

  @Test
  void signupForExistingAccountCarriesOnlyLogin() {
    var request = privateRequest(UUID.randomUUID()).toBuilder()
        .setPurpose(PrivateDeliveryPurpose.ACCOUNT_CONFIRMATION).build();
    producer(null, rpc().enqueue(request, false));
    var job = claim(null, NativeDeliveryStore.Queue.PRIVATE_ACCOUNT).getFirst();
    when(source.prepare(any())).thenReturn(Mono.just(prepared(job).toBuilder()
        .setConfirmationKind(PreparedPrivateDelivery.ConfirmationKind.EXISTING_ACCOUNT)
        .clearSecret().build()));
    run(null, worker.attempt(job));
    var message = org.mockito.ArgumentCaptor.forClass(NativeDeliveryTransport.Message.class);
    verify(transport).send(message.capture());
    assertEquals("https://app.example.test/#/login", message.getValue().registration().link());
    assertEquals("DELIVERED", status(job));
  }

  @Test
  void changedEmailCodeAndSecretlessOldAddressNoticeUseSeparatePrivatePurposes() {
    for (var purpose :
        List.of(
            PrivateDeliveryPurpose.CHANGE_EMAIL, PrivateDeliveryPurpose.EMAIL_CHANGE_SECURITY)) {
      var request = privateRequest(UUID.randomUUID()).toBuilder().setPurpose(purpose).build();
      producer(null, rpc().enqueue(request, false));
      var job = claim(null, NativeDeliveryStore.Queue.PRIVATE_ACCOUNT).getFirst();
      org.mockito.Mockito.doAnswer(
              i -> {
                var prepared = prepared(i.getArgument(0)).toBuilder();
                if (purpose == PrivateDeliveryPurpose.EMAIL_CHANGE_SECURITY)
                  prepared.clearSecret().setEmail("old@example.test");
                else prepared.setSecret("12345678").setEmail("new@example.test");
                return Mono.just(prepared.build());
              })
          .when(source)
          .prepare(any());
      run(null, worker.attempt(job));
      assertEquals("DELIVERED", status(job));
    }
    var messages = org.mockito.ArgumentCaptor.forClass(NativeDeliveryTransport.Message.class);
    verify(transport, times(2)).send(messages.capture());
    assertEquals("new@example.test", messages.getAllValues().get(0).email());
    assertEquals("12345678", messages.getAllValues().get(0).letter().code());
    var old = messages.getAllValues().get(1);
    assertEquals("old@example.test", old.email());
    assertNull(old.letter().code());
    assertFalse(old.letter().intro().contains("new@example.test"));
    assertNull(old.letter().url());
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
    doReturn(Mono.error(new ru.taska.service.DeliveryFailure("TEMPORARY",false,false,0))).when(transport).send(any());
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

  @Test
  void upgradePopulated325DatabasePreservesAcceptedOperations() throws Exception {
    String databaseName = "delivery_upgrade_" + UUID.randomUUID().toString().substring(0, 8);
    sql("CREATE DATABASE " + databaseName);
    try {
      var bootstrap =
          pg.execInContainer(
              "psql",
              "-X",
              "-v",
              "ON_ERROR_STOP=1",
              "-U",
              pg.getUsername(),
              "-d",
              databaseName,
              "-v",
              "service=notification",
              "-v",
              "schema=taska",
              "-f",
              "/tmp/bootstrap.psql");
      assertEquals(0, bootstrap.getExitCode(), bootstrap.getStderr());
      String url = pg.getJdbcUrl().replace("/" + pg.getDatabaseName(), "/" + databaseName);
      try (var connection =
          java.sql.DriverManager.getConnection(url, pg.getUsername(), pg.getPassword())) {
        connection
            .createStatement()
            .execute(
                "CREATE SCHEMA notification_liquibase AUTHORIZATION taska_notification_migrator");
      }
      try (var connection =
          java.sql.DriverManager.getConnection(url, "taska_notification_deployer", DEPLOY)) {
        connection.createStatement().execute("SET ROLE taska_notification_migrator");
        var database = new liquibase.database.core.PostgresDatabase();
        database.setConnection(new liquibase.database.jvm.JdbcConnection(connection));
        database.setLiquibaseSchemaName("notification_liquibase");
        try (var migration =
            new liquibase.Liquibase(
                "db/notification-tenant/changelog.json",
                new liquibase.resource.ClassLoaderResourceAccessor(),
                database)) {
          migration.update(1, new liquibase.Contexts(), new liquibase.LabelExpression());
        }
      }
      UUID event = UUID.randomUUID(), notice = UUID.randomUUID();
      try (var connection =
          java.sql.DriverManager.getConnection(url, pg.getUsername(), pg.getPassword())) {
        var statement = connection.createStatement();
        statement.execute(
            "INSERT INTO"
                + " taska.notification_delivery_requests(tenant_id,user_id,producer_service,source_event_id,channel,purpose,project_id,notification_type,policy_version,contact_version,status,updated_at)"
                + " VALUES('"
                + A
                + "','"
                + USER
                + "','issue-service','"
                + event
                + "','EMAIL','ORDINARY','"
                + PROJECT
                + "','ISSUE_CREATED','1',1,'ACCEPTED','2026-01-01T00:00:00Z')");
        statement.execute(
            "INSERT INTO"
                + " taska.account_notifications(id,user_id,notification_type,title,body,producer_service,source_event_id)"
                + " VALUES('"
                + notice
                + "','"
                + USER
                + "','USER_BLOCKED','Safe','Safe','auth-service','"
                + event
                + "')");
        statement.execute(
            "INSERT INTO"
                + " taska.account_message_deliveries(dedup_key,channel,purpose,user_id,notification_id,contact_version,status,updated_at)"
                + " VALUES('owned-upgrade','EMAIL','SECURITY','"
                + USER
                + "','"
                + notice
                + "',1,'ACCEPTED','2026-01-01T00:00:00Z')");
      }
      var migration =
          new NotificationStorageConfiguration()
              .notificationTenantLiquibase(url, "taska_notification_deployer", DEPLOY);
      migration.setResourceLoader(new org.springframework.core.io.DefaultResourceLoader());
      migration.afterPropertiesSet();
      migration.afterPropertiesSet();
      try (var connection =
          java.sql.DriverManager.getConnection(url, pg.getUsername(), pg.getPassword())) {
        for (String table :
            List.of("notification_delivery_requests", "account_message_deliveries")) {
          try (var result =
              connection
                  .createStatement()
                  .executeQuery(
                      "SELECT count(*) FROM taska."
                          + table
                          + " WHERE status='ACCEPTED' AND accepted_at='2026-01-01T00:00:00Z' AND"
                          + " attempts=0 AND lease_epoch=0 AND lease_until IS NULL")) {
            assertTrue(result.next());
            assertEquals(1, result.getInt(1));
          }
        }

        try (var result =
            connection
                .createStatement()
                .executeQuery(
                    "SELECT relforcerowsecurity AND (SELECT count(*) FROM pg_policy WHERE"
                        + " polrelid=pg_class.oid)=1 FROM pg_class WHERE"
                        + " oid='taska.notification_delivery_requests'::regclass")) {
          assertTrue(result.next());
          assertTrue(result.getBoolean(1));
        }
        try (var result =
            connection
                .createStatement()
                .executeQuery(
                    "SELECT count(DISTINCT id) FROM notification_liquibase.databasechangelog"
                        + " WHERE id IN ('tenant-delete-purpose-0008','notification-tenant-work-0090',"
                        + " 'notification-work-monitoring-0091')")) {
          assertTrue(result.next());
          assertEquals(3, result.getInt(1));
        }
      }

      try (var connection =
          java.sql.DriverManager.getConnection(url, "taska_notification_app", APP)) {
        try (var result =
            connection
                .createStatement()
                .executeQuery("SELECT count(*) FROM taska.notification_delivery_requests")) {
          assertTrue(result.next());
          assertEquals(0, result.getInt(1));
        }
        connection.setAutoCommit(false);
        connection.createStatement().execute("SELECT set_config('app.tenant_id','" + A + "',true)");
        try (var result =
            connection
                .createStatement()
                .executeQuery("SELECT count(*) FROM taska.notification_delivery_requests")) {
          assertTrue(result.next());
          assertEquals(1, result.getInt(1));
        }
        connection.rollback();
      }
    } finally {
      sql("DROP DATABASE " + databaseName + " WITH (FORCE)");
    }
  }

  NativeDeliveryStore.Job deletionTelegramJob() {
    store.ensureContact(contact(USER, 1)).block(WAIT);
    sql(
        "UPDATE taska.account_notification_settings SET"
            + " telegram_enabled=true,telegram_chat_id=123,telegram_version=3,telegram_bot_username='TaskaTestBot'"
            + " WHERE user_id='"
            + USER
            + "'");
    var request =
        privateRequest(UUID.randomUUID()).toBuilder()
            .setPurpose(PrivateDeliveryPurpose.DELETE_ACCOUNT)
            .setChannel("TELEGRAM")
            .build();
    producer(null, rpc().enqueue(request, false));
    var job = claim(null, NativeDeliveryStore.Queue.PRIVATE_ACCOUNT).getFirst();
    when(source.prepare(any()))
        .thenAnswer(
            i ->
                Mono.just(
                    prepared(i.getArgument(0)).toBuilder()
                        .setChannel("TELEGRAM")
                        .clearEmail()
                        .setUserId(USER.toString())
                        .setBindingVersion("3")
                        .setSecret("12345678")
                        .build()));
    return job;
  }

  @Test
  void deletionTelegramUsesOnlyPinnedGlobalBindingAndIgnoresOrdinaryOptOut() {
    var job = deletionTelegramJob();
    flags(false);
    assertEquals("TELEGRAM", job.channel());
    run(null, worker.attempt(job));
    assertEquals("DELIVERED", status(job));
    var message = org.mockito.ArgumentCaptor.forClass(NativeDeliveryTransport.Message.class);
    verify(transport).send(message.capture());
    assertEquals("TELEGRAM", message.getValue().channel());
    assertEquals("Confirm account deletion in A&B <Lab> 10%", message.getValue().title());
    assertTrue(message.getValue().body().startsWith("Account deletion confirmation code: 12345678\nExpires: "));
    assertNull(message.getValue().email());
    assertEquals(123L, message.getValue().chat());
    verify(policy, never()).flags();
    assertEquals(0, count("account_notifications"));
  }

  @Test
  void deletionTelegramUnlinkOrBindingRotationCancelsWithoutEmailFallback() {
    var job = deletionTelegramJob();
    sql(
        "UPDATE taska.account_notification_settings SET"
            + " telegram_version=4,telegram_chat_id=NULL,telegram_enabled=false WHERE user_id='"
            + USER
            + "'");
    run(null, worker.attempt(job));
    assertEquals("CANCELLED", status(job));
    verifyNoInteractions(transport);
  }

  @Test
  void telegramChannelCannotBeUsedForAnotherPrivatePurpose() {
    var request =
        privateRequest(UUID.randomUUID()).toBuilder()
            .setPurpose(PrivateDeliveryPurpose.ACCOUNT_RECOVERY)
            .setChannel("TELEGRAM")
            .build();
    assertThrows(Exception.class, () -> producer(null, rpc().enqueue(request, false)));
    assertEquals(0, count("account_private_deliveries"));
  }
}
