package ru.taska.tenant;

import static io.r2dbc.spi.ConnectionFactoryOptions.DATABASE;
import static io.r2dbc.spi.ConnectionFactoryOptions.DRIVER;
import static io.r2dbc.spi.ConnectionFactoryOptions.HOST;
import static io.r2dbc.spi.ConnectionFactoryOptions.PASSWORD;
import static io.r2dbc.spi.ConnectionFactoryOptions.PORT;
import static io.r2dbc.spi.ConnectionFactoryOptions.USER;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static ru.taska.api.b2b.v1.CredentialKind.CREDENTIAL_KIND_ADMIN_PAT;
import static ru.taska.api.b2b.v1.CredentialKind.CREDENTIAL_KIND_SERVICE;
import static ru.taska.api.b2b.v1.CredentialKind.CREDENTIAL_KIND_USER_OAUTH;
import static ru.taska.api.b2b.v1.CredentialKind.CREDENTIAL_KIND_USER_PAT;
import static ru.taska.api.b2b.v1.CredentialKind.CREDENTIAL_KIND_WEB_GLOBAL;
import static ru.taska.api.b2b.v1.CredentialKind.CREDENTIAL_KIND_WEB_TENANT;

import io.r2dbc.pool.ConnectionPool;
import io.r2dbc.pool.ConnectionPoolConfiguration;
import io.r2dbc.spi.ConnectionFactories;
import io.r2dbc.spi.ConnectionFactory;
import io.r2dbc.spi.ConnectionFactoryOptions;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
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
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;
import ru.taska.api.b2b.v1.BatchValidateMembershipsRpcRequest;
import ru.taska.api.b2b.v1.ChangeMemberRoleRequest;
import ru.taska.api.b2b.v1.ChangeMemberStateRequest;
import ru.taska.api.b2b.v1.ConfirmedAction;
import ru.taska.api.b2b.v1.Entitlement;
import ru.taska.api.b2b.v1.GetMembershipRpcRequest;
import ru.taska.api.b2b.v1.GetTenantQuotasRpcRequest;
import ru.taska.api.b2b.v1.LeaveTenantRpcRequest;
import ru.taska.api.b2b.v1.ListTenantActivityRpcRequest;
import ru.taska.api.b2b.v1.TenantActivityPage;
import ru.taska.api.b2b.v1.ListTenantMembersRpcRequest;
import ru.taska.api.b2b.v1.ListTenantsRpcRequest;
import ru.taska.api.b2b.v1.Membership;
import ru.taska.api.b2b.v1.MembershipPage;
import ru.taska.api.b2b.v1.MembershipSnapshot;
import ru.taska.api.b2b.v1.MembershipValidation;
import ru.taska.api.b2b.v1.MembershipValidationBatch;
import ru.taska.api.b2b.v1.MutationOptions;
import ru.taska.api.b2b.v1.Operation;
import ru.taska.api.b2b.v1.PageRequest;
import ru.taska.api.b2b.v1.QuotaLimit;
import ru.taska.api.b2b.v1.QuotaUsage;
import ru.taska.api.b2b.v1.RemoveTenantMemberRpcRequest;
import ru.taska.api.b2b.v1.RequestContext;
import ru.taska.api.b2b.v1.SetTenantMemberRoleRpcRequest;
import ru.taska.api.b2b.v1.SetTenantMemberStateRpcRequest;
import ru.taska.api.b2b.v1.Tenant;
import ru.taska.api.b2b.v1.TenantMembershipServiceGrpc;
import ru.taska.api.b2b.v1.TenantServiceGrpc;
import ru.taska.api.b2b.v1.TrustedTenantContext;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.r2dbc.TenantTransactionExecutor;
import ru.taska.security.tenant.RegistryTestContext;
import ru.taska.security.tenant.RpcContextSecurity;

@Testcontainers
@Timeout(90)
class TenantMembershipIntegrationTest {
  static final Duration WAIT = Duration.ofSeconds(15);
  static final UUID A = id(1),
      B = id(2),
      OWNER = id(101),
      SHARED = id(102),
      SUSPENDED = id(103),
      REMOVED = id(104),
      ADMIN = id(105),
      FOREIGN = id(106),
      OWNER_B = id(107);
  static final Instant NOW = Instant.parse("2026-11-03T12:00:00Z");
  static final String APP_PASSWORD = UUID.randomUUID().toString(),
      DEPLOY_PASSWORD = UUID.randomUUID().toString();
  static final String KEY = Base64.getEncoder().encodeToString(new byte[32]);
  @Container static final PostgreSQLContainer<?> pg = postgres();
  static ConnectionPool pool;
  static DatabaseClient operator, raw;
  static ConnectionFactory operatorFactory;
  static TenantTransactionExecutor transactions;
  TenantMembershipService service;
  TenantMembershipMutationService mutations;
  MembershipCursor cursor;
  AtomicReference<Instant> time;
  Clock clock;
  TrustedTenantContext owner;

  static UUID id(int value) {
    return UUID.fromString("00000000-0000-0000-0000-" + String.format("%012d", value));
  }

  static PostgreSQLContainer<?> postgres() {
    var root = java.nio.file.Path.of("").toAbsolutePath();
    while (root != null && !java.nio.file.Files.exists(root.resolve("infra/tenant/init.sql")))
      root = root.getParent();
    if (root == null) throw new IllegalStateException("Repository fixture missing");
    var result =
        new PostgreSQLContainer<>("postgres:16")
            .withEnv("TENANT_APP_PASSWORD", APP_PASSWORD)
            .withEnv("TENANT_DEPLOY_PASSWORD", DEPLOY_PASSWORD)
            .withCopyFileToContainer(
                MountableFile.forHostPath(root.resolve("infra/tenant/init.sql")),
                "/docker-entrypoint-initdb.d/10-tenant.sql");
    for (String ext : List.of("sql", "psql"))
      result.withCopyFileToContainer(
          MountableFile.forClasspathResource("db/tenant/bootstrap." + ext),
          "/opt/taska/templates/bootstrap." + ext);
    return result;
  }

  static ConnectionFactory factory(String user, String password) {
    return ConnectionFactories.get(
        ConnectionFactoryOptions.builder()
            .option(DRIVER, "postgresql")
            .option(HOST, pg.getHost())
            .option(PORT, pg.getMappedPort(5432))
            .option(DATABASE, pg.getDatabaseName())
            .option(USER, user)
            .option(PASSWORD, password)
            .build());
  }

  @BeforeAll
  static void setup() throws Exception {
    new TenantConfiguration()
        .registryLiquibase(pg.getJdbcUrl(), "taska_tenant_deployer", DEPLOY_PASSWORD)
        .afterPropertiesSet();
    operatorFactory = factory(pg.getUsername(), pg.getPassword());
    operator = DatabaseClient.create(operatorFactory);
    pool =
        new ConnectionPool(
            ConnectionPoolConfiguration.builder(factory("taska_tenant_app", APP_PASSWORD))
                .initialSize(1)
                .maxSize(4)
                .maxAcquireTime(WAIT)
                .build());
    raw = DatabaseClient.create(pool);
    transactions = new TenantTransactionExecutor(pool);
  }

  @AfterAll
  static void stop() {
    if (pool != null) pool.disposeLater().block(WAIT);
  }

  private boolean offline;
  private UUID expiredTenant;

  private Mono<Entitlement> commercialTerms(UUID tenant, long minimum) {
    if (offline) return Mono.empty();
    var e =
        Entitlement.newBuilder()
            .setTenantId(tenant.toString())
            .setVersion("1")
            .setPlanVersionId(id(500).toString())
            .setValidFrom(NOW.minusSeconds(1).toString())
            .setIssuedAt(NOW.toString());
    for (var kind :
        List.of(
            QuotaLimit.KindValue.KIND_SEAT,
            QuotaLimit.KindValue.KIND_PROJECT,
            QuotaLimit.KindValue.KIND_STORAGE_BYTES,
            QuotaLimit.KindValue.KIND_TASK_LIFETIME))
      e.addLimits(QuotaLimit.newBuilder().setKind(kind).setLimit("50"));
    if (tenant.equals(expiredTenant)) e.setPaidThrough(NOW.toString());
    return Mono.just(e.build());
  }

  @BeforeEach
  void seed() {
    operator
        .sql(
            "TRUNCATE"
                + " taska.tenant_activity,taska.invitation_private_dispatch,taska.invitation_project_grants,taska.tenant_invitations,"
                + " taska.account_offboarding,taska.tenant_rename_audit,taska.quota_effects,taska.quota_reservations,taska.quota_counters,taska.tenant_creation_receipts,taska.tenant_provisioning_dispatch,taska.tenant_operations,taska.free_admission_subjects,taska.free_plan_admissions,taska.tenant_restrictions,taska.tenant_restriction_audit,taska.tenants,taska.tenant_memberships,taska.outbox_events,taska.idempotency_records,taska.membership_audit")
        .fetch()
        .rowsUpdated()
        .block(WAIT);
    Mono<Void> seed =
        Flux.fromIterable(List.of(A, B))
            .concatMap(
                t ->
                    operator
                        .sql(
                            "INSERT INTO"
                                + " taska.tenants(id,name,owner_id,lifecycle,creation_kind,membership_version,plan_version_id,creation_actor_id,creation_request_hash,creation_operation_id)"
                                + " VALUES"
                                + " (:id,'fixture',:owner,'ACTIVE','FREE',:generation,:plan,:owner,decode(repeat('00',32),'hex'),:operation)")
                        .bind("id", t)
                        .bind("owner", t.equals(A) ? OWNER : OWNER_B)
                        .bind("generation", t.equals(A) ? 10L : 20L)
                        .bind("plan", id(500))
                        .bind("operation", UUID.randomUUID())
                        .fetch()
                        .rowsUpdated())
            .then();
    record Seed(UUID tenant, UUID user, String role, String state, long version, int order) {}
    var members =
        List.of(
            new Seed(A, OWNER, "TENANT_ADMIN", "ACTIVE", 1, 0),
            new Seed(A, SHARED, "MEMBER", "ACTIVE", 3, 1),
            new Seed(A, SUSPENDED, "MEMBER", "SUSPENDED", 5, 2),
            new Seed(A, REMOVED, "MEMBER", "REMOVED", 7, 3),
            new Seed(A, ADMIN, "TENANT_ADMIN", "ACTIVE", 11, 4),
            new Seed(B, OWNER_B, "TENANT_ADMIN", "ACTIVE", 2, 0),
            new Seed(B, SHARED, "MEMBER", "SUSPENDED", 19, 1),
            new Seed(B, FOREIGN, "MEMBER", "ACTIVE", 99, 2));
    seed =
        seed.then(
            Flux.fromIterable(members)
                .concatMap(
                    m ->
                        operator
                            .sql(
                                "INSERT INTO"
                                    + " taska.tenant_memberships(tenant_id,user_id,role,status,version,joined_at)"
                                    + " VALUES (:t,:u,:role,:state,:version,:joined)")
                            .bind("t", m.tenant())
                            .bind("u", m.user())
                            .bind("role", m.role())
                            .bind("state", m.state())
                            .bind("version", m.version())
                            .bind("joined", NOW.plusSeconds(m.order()).atOffset(ZoneOffset.UTC))
                            .fetch()
                            .rowsUpdated())
                .then());
    TransactionalOperator.create(new R2dbcTransactionManager(operatorFactory))
        .transactional(seed)
        .block(WAIT);
    time = new AtomicReference<>(NOW);
    clock =
        new Clock() {
          public Instant instant() {
            return time.get();
          }

          public ZoneId getZone() {
            return ZoneOffset.UTC;
          }

          public Clock withZone(ZoneId z) {
            return this;
          }
        };
    cursor = new MembershipCursor(KEY, clock);
    service =
        new TenantMembershipService(
            transactions, cursor, Set.of("auth-service", "project-service", "notification-service"));
    mutations = new TenantMembershipMutationService(transactions, clock,
        new SeatQuotaStore(transactions, (context, command) -> Mono.empty(),
            this::commercialTerms, clock));
    owner = human(OWNER, A, "1", "session-owner");
  }

  TrustedTenantContext human(UUID actor, UUID tenant, String generation, String session) {
    return TrustedTenantContext.newBuilder()
        .setActorUserId(actor.toString())
        .setTenantId(tenant.toString())
        .setActorGeneration("3")
        .setMembershipGeneration(generation)
        .setCredentialKind(CREDENTIAL_KIND_WEB_TENANT)
        .setSessionId(
            UUID.nameUUIDFromBytes(session.getBytes(java.nio.charset.StandardCharsets.UTF_8))
                .toString())
        .setIssuerService("api-gateway")
        .setAudienceService("tenant-service")
        .addScopes("read")
        .setAction("listTenantMembers")
        .build();
  }

  TrustedTenantContext backend(UUID tenant, String action) {
    return TrustedTenantContext.newBuilder()
        .setTenantId(tenant.toString())
        .setActorGeneration("service-1")
        .setCredentialKind(CREDENTIAL_KIND_SERVICE)
        .setIssuerService("auth-service")
        .setAudienceService("tenant-service")
        .addScopes("memberships:read")
        .setAction(action)
        .build();
  }

  static <T> Mono<T> as(TrustedTenantContext c, Mono<T> work) {
    return RegistryTestContext.withClaims(c, work);
  }

  TrustedTenantContext globalList(UUID actor, String session) {
    return TrustedTenantContext.newBuilder()
        .setActorUserId(actor.toString())
        .setActorGeneration("3")
        .setCredentialKind(CREDENTIAL_KIND_WEB_GLOBAL)
        .setSessionId(session)
        .setCredentialId(session)
        .setIssuerService("api-gateway")
        .setAudienceService("tenant-service")
        .addScopes("tenants:select")
        .setAction("listTenants")
        .build();
  }

  TenantRegistryService registryWithList() {
    var tenantLists =
        new TenantListService(
            raw, TransactionalOperator.create(new R2dbcTransactionManager(pool)), cursor);
    return new TenantRegistryService(
        transactions,
        null,
        null,
        clock,
        db -> Mono.just(Duration.ofDays(30)),
        tenantLists, this::commercialTerms);
  }

  Mono<ru.taska.api.b2b.v1.TenantPage> tenantList(
      TenantRegistryService registry,
      TrustedTenantContext claims,
      int limit,
      String token) {
    var page = PageRequest.newBuilder().setLimit(limit);
    if (token != null) page.setCursor(token);
    return as(
        claims,
        registry.listTenants(
            ListTenantsRpcRequest.newBuilder().setPage(page).build()));
  }

  Mono<Tenant> tenantRead(
      TenantRegistryService registry, TrustedTenantContext claims, UUID tenant) {
    return as(
        claims,
        registry.get(
            ru.taska.api.b2b.v1.GetTenantRpcRequest.newBuilder()
                .setTenantId(tenant.toString())
                .build()));
  }

  static ListTenantMembersRpcRequest listRequest(UUID tenant, int limit, String token) {
    var page = PageRequest.newBuilder().setLimit(limit);
    if (token != null) page.setCursor(token);
    return ListTenantMembersRpcRequest.newBuilder()
        .setTenantId(tenant.toString())
        .setPage(page)
        .build();
  }

  Mono<MembershipPage> list(TrustedTenantContext c, int limit, String token) {
    return as(c, service.list(listRequest(UUID.fromString(c.getTenantId()), limit, token)));
  }

  Mono<MembershipValidationBatch> batch(UUID tenant, UUID... users) {
    return as(
        backend(tenant, "batchValidateMemberships"),
        service.batch(
            BatchValidateMembershipsRpcRequest.newBuilder()
                .setTenantId(tenant.toString())
                .addAllUserIds(Arrays.stream(users).map(UUID::toString).toList())
                .build()));
  }

  Mono<MembershipSnapshot> get(UUID tenant, UUID user) {
    return as(
        backend(tenant, "getMembership"),
        service.get(
            GetMembershipRpcRequest.newBuilder()
                .setTenantId(tenant.toString())
                .setUserId(user.toString())
                .build()));
  }

  TrustedTenantContext writer(UUID actor, UUID tenant, String generation, String action) {
    return human(actor, tenant, generation, "writer-" + actor).toBuilder()
        .addScopes("write")
        .setAction(action)
        .build();
  }

  Mono<Membership> role(
      TrustedTenantContext claims, UUID target, String role, String version, String key) {
    return as(
        claims,
        mutations.setRole(
            SetTenantMemberRoleRpcRequest.newBuilder()
                .setTenantId(claims.getTenantId())
                .setUserId(target.toString())
                .setPayload(
                    ChangeMemberRoleRequest.newBuilder()
                        .setRole(ChangeMemberRoleRequest.RoleValue.valueOf(role)))
                .setMutation(
                    MutationOptions.newBuilder().setIdempotencyKey(key).setExpectedVersion(version))
                .build()));
  }

  Mono<Operation> leave(TrustedTenantContext claims, String version, String key) {
    var mutation = MutationOptions.newBuilder().setIdempotencyKey(key);
    if (version != null) mutation.setExpectedVersion(version);
    return as(
        claims,
        mutations.leave(
            LeaveTenantRpcRequest.newBuilder()
                .setTenantId(claims.getTenantId())
                .setPayload(ConfirmedAction.newBuilder().setConfirmed(true))
                .setMutation(mutation)
                .build()));
  }

  TrustedTenantContext selectedLeave(UUID actor) {
    var c = writer(actor, A, "1", "leaveTenant");
    return c.toBuilder().clearMembershipGeneration().setCredentialId(c.getSessionId())
        .setAdministrativeScope(ru.taska.api.b2b.v1.AdminScope.newBuilder()
            .setKind(ru.taska.api.b2b.v1.AdminScope.KindValue.KIND_TENANT_SET)
            .addTenantIds(A.toString()))
        .setAdministrativeLevel(ru.taska.api.b2b.v1.AdminGrant.LevelValue.LEVEL_MODIFY)
        .build();
  }

  @Test
  void selectedWebLeavesCurrentMembershipOnceAndOldReceiptCannotRemoveRejoinedMember() {
    var selected = selectedLeave(SHARED);
    String key = UUID.randomUUID().toString();
    var receipt = leave(selected, null, key).block(WAIT);
    assertEquals(receipt, leave(selected, null, key).block(WAIT));
    assertEquals("4", get(A, SHARED).block(WAIT).getVersion());
    assertEquals(Membership.StateValue.STATE_REMOVED, get(A, SHARED).block(WAIT).getState());
    assertEquals(1L, count("SELECT count(*) n FROM taska.outbox_events"));
    assertEquals(1L, count("SELECT count(*) n FROM taska.membership_audit"));
    operator.sql("UPDATE taska.tenant_memberships SET status='ACTIVE',version=version+1"
            + " WHERE tenant_id=:t AND user_id=:u")
        .bind("t", A).bind("u", SHARED).then().block(WAIT);
    assertEquals(receipt, leave(selected, null, key).block(WAIT));
    assertEquals(Membership.StateValue.STATE_ACTIVE, get(A, SHARED).block(WAIT).getState());
    assertEquals("5", get(A, SHARED).block(WAIT).getVersion());
    rejects(DomainStatus.ABORTED, leave(selected, "5", key));
    leave(selected, "5", UUID.randomUUID().toString()).block(WAIT);
    assertEquals("6", get(A, SHARED).block(WAIT).getVersion());
    assertEquals(2L, count("SELECT count(*) n FROM taska.outbox_events"));
  }

  @Test
  void selectedWebLeavePreservesOwnerVersionScopeAndMembershipGuards() {
    rejects(DomainStatus.ABORTED, leave(selectedLeave(SHARED), "2", UUID.randomUUID().toString()));
    rejects(DomainStatus.FAILED_PRECONDITION,
        leave(selectedLeave(OWNER), null, UUID.randomUUID().toString()));
    for (UUID actor : List.of(SUSPENDED, REMOVED, FOREIGN))
      rejects(DomainStatus.PERMISSION_DENIED,
          leave(selectedLeave(actor), null, UUID.randomUUID().toString()));
    rejects(DomainStatus.PERMISSION_DENIED,
        leave(selectedLeave(SHARED).toBuilder().clearScopes().addScopes("read").build(),
            null, UUID.randomUUID().toString()));
    rejects(DomainStatus.PERMISSION_DENIED,
        leave(selectedLeave(SHARED).toBuilder().setCredentialKind(CREDENTIAL_KIND_ADMIN_PAT).build(),
            null, UUID.randomUUID().toString()));
    assertEquals("3", get(A, SHARED).block(WAIT).getVersion());
    assertEquals(0L, count("SELECT count(*) n FROM taska.outbox_events"));
    assertEquals(0L, count("SELECT count(*) n FROM taska.membership_audit"));
  }

  @Test
  void selectedWebReceiptRetainsItsTimestampAtPostgresPrecision() {
    time.set(NOW.plusNanos(123456789));
    var selected = selectedLeave(SHARED);
    String key = UUID.randomUUID().toString();
    var first = leave(selected, null, key).block(WAIT);
    time.set(NOW.plusSeconds(5));
    var replayed = leave(selected, null, key).block(WAIT);
    assertEquals(first, replayed);
    assertEquals(NOW.plusNanos(123456000).toString(), first.getCreatedAt());
    assertEquals("4", get(A, SHARED).block(WAIT).getVersion());
    assertEquals(1L, count("SELECT count(*) n FROM taska.outbox_events"));
    assertEquals(1L, count("SELECT count(*) n FROM taska.membership_audit"));
  }

  @Test
  void concurrentSelectedWebLeaveHasOneEffect() {
    var c = selectedLeave(SHARED);
    String key = UUID.randomUUID().toString();
    var pair = Mono.zip(leave(c, null, key), leave(c, null, key)).block(WAIT);
    assertEquals(pair.getT1(), pair.getT2());
    assertEquals("4", get(A, SHARED).block(WAIT).getVersion());
    assertEquals(1L, count("SELECT count(*) n FROM taska.outbox_events"));
    assertEquals(1L, count("SELECT count(*) n FROM taska.membership_audit"));
  }

  Mono<Membership> state(
      TrustedTenantContext claims, UUID target, String state, String version, String key) {
    return as(
        claims,
        mutations.setState(
            SetTenantMemberStateRpcRequest.newBuilder()
                .setTenantId(claims.getTenantId())
                .setUserId(target.toString())
                .setPayload(
                    ChangeMemberStateRequest.newBuilder()
                        .setState(ChangeMemberStateRequest.StateValue.valueOf(state)))
                .setMutation(
                    MutationOptions.newBuilder().setIdempotencyKey(key).setExpectedVersion(version))
                .build()));
  }

  Mono<Operation> remove(
      TrustedTenantContext claims, UUID target, String version, String key) {
    return as(
        claims,
        mutations.remove(
            RemoveTenantMemberRpcRequest.newBuilder()
                .setTenantId(claims.getTenantId())
                .setUserId(target.toString())
                .setMutation(
                    MutationOptions.newBuilder().setIdempotencyKey(key).setExpectedVersion(version))
                .build()));
  }

  long count(String sql) {
    return operator.sql(sql).map((r, m) -> r.get("n", Long.class)).one().block(WAIT);
  }

  void restrict(String kind) {
    operator.sql("INSERT INTO taska.tenant_restrictions"
            + "(tenant_id,kind,source_id,active,version,reason_code,created_at)"
            + " VALUES(:t,:kind,:id,true,1,:kind,:now)")
        .bind("t", A).bind("kind", kind).bind("id", UUID.randomUUID())
        .bind("now", NOW.atOffset(ZoneOffset.UTC)).fetch().rowsUpdated().block(WAIT);
  }

  @Test
  void newCommandsAreBlockedOnlyInRestrictedTenantAndExitRemainsAvailable() {
    restrict("OWNER_PAUSE");
    var failure = assertThrows(DomainException.class,
        () -> role(writer(OWNER, A, "1", "setTenantMemberRole"), SHARED,
            "ROLE_TENANT_ADMIN", "3", UUID.randomUUID().toString()).block(WAIT));
    assertEquals("READ_ONLY", failure.getDetails().get("code"));
    assertEquals("OWNER_PAUSE", failure.getDetails().get("reason"));
    rejects(DomainStatus.PERMISSION_DENIED, remove(writer(OWNER, A, "1", "removeTenantMember"),
        SHARED, "3", UUID.randomUUID().toString()));
    rejects(DomainStatus.PERMISSION_DENIED, rename(writer(OWNER, A, "1", "renameTenant"),
        "Denied", "1", UUID.randomUUID().toString()));
    assertEquals("3", get(A, SHARED).block(WAIT).getVersion());
    assertEquals(0L, count("SELECT count(*) n FROM taska.membership_audit"));
    assertEquals(0L, count("SELECT count(*) n FROM taska.idempotency_records"));
    assertEquals(0L, count("SELECT count(*) n FROM taska.outbox_events"));
    assertEquals(0L, count("SELECT count(*) n FROM taska.quota_counters"));
    assertEquals("100", role(writer(OWNER_B, B, "2", "setTenantMemberRole"), FOREIGN,
        "ROLE_TENANT_ADMIN", "99", UUID.randomUUID().toString()).block(WAIT).getVersion());
    assertEquals(Operation.StateValue.STATE_SUCCEEDED,
        leave(writer(SHARED, A, "3", "leaveTenant"), "3", UUID.randomUUID().toString())
            .block(WAIT).getState());
  }

  @Test
  void commercialSnapshotGatesNewWritesButDoesNotReapplyAnAcceptedReceipt() {
    var admin = writer(OWNER, A, "1", "setTenantMemberRole");
    String key = UUID.randomUUID().toString();
    var changed = role(admin, SHARED, "ROLE_TENANT_ADMIN", "3", key).block(WAIT);
    expiredTenant = A;
    var failure = assertThrows(DomainException.class,
        () -> role(admin, SHARED, "ROLE_MEMBER", "4", UUID.randomUUID().toString()).block(WAIT));
    assertEquals("PAYMENT_EXPIRED", failure.getDetails().get("reason"));
    offline = true;
    rejects(
        DomainStatus.UNAVAILABLE,
        role(admin, SHARED, "ROLE_MEMBER", "4", UUID.randomUUID().toString()));
    restrict("PLATFORM_BLOCK");
    assertEquals(changed, role(admin, SHARED, "ROLE_TENANT_ADMIN", "3", key).block(WAIT));
    assertEquals(1L, count("SELECT count(*) n FROM taska.membership_audit"));
    assertEquals(1L, count("SELECT count(*) n FROM taska.outbox_events"));
  }

  @Test
  void disputePreventsRecoveryButExpiredPaymentAllowsIt() {
    restrict("NONPAYMENT");
    restrict("QUOTA_EXCEEDED");
    var admin = writer(OWNER, A, "1", "removeTenantMember");
    var key = UUID.randomUUID().toString();
    var success = remove(admin, SHARED, "3", key).block(WAIT);
    restrict("FINANCIAL_DISPUTE");
    assertEquals(success, remove(admin, SHARED, "3", key).block(WAIT));
    rejects(DomainStatus.PERMISSION_DENIED,
        remove(admin, SUSPENDED, "5", UUID.randomUUID().toString()));
    assertEquals("5", get(A, SUSPENDED).block(WAIT).getVersion());
    assertEquals(1L, count("SELECT count(*) n FROM taska.membership_audit"));
  }

  @Test
  void inactiveTargetAndStaleActorHaveDistinctErrorsWithoutMutatingState() {
    var admin = writer(OWNER, A, "1", "setTenantMemberRole");
    StepVerifier.create(role(admin, SUSPENDED, "ROLE_MEMBER", "5", UUID.randomUUID().toString()))
        .expectErrorMatches(
            e ->
                e instanceof DomainException d
                    && d.getStatus() == DomainStatus.ABORTED
                    && d.getMessage().contains("INVALID_STATE"))
        .verify(WAIT);
    StepVerifier.create(
            role(
                writer(OWNER, A, "99", "setTenantMemberRole"),
                SHARED,
                "ROLE_TENANT_ADMIN",
                "3",
                UUID.randomUUID().toString()))
        .expectErrorMatches(
            e ->
                e instanceof DomainException d
                    && d.getStatus() == DomainStatus.UNAUTHENTICATED
                    && d.getMessage().contains("TOKEN_REVOKED"))
        .verify(WAIT);
    rejects(
        DomainStatus.UNAUTHENTICATED,
        leave(writer(SHARED, A, "99", "leaveTenant"), null, UUID.randomUUID().toString()));
    assertEquals("3", get(A, SHARED).block(WAIT).getVersion());
    assertEquals(0L, count("SELECT count(*) n FROM taska.outbox_events"));
    assertEquals(0L, count("SELECT count(*) n FROM taska.membership_audit"));
  }

  @Test
  void failedAuditRollsBackMembershipReceiptAndOutbox() {
    operator
        .sql(
            "CREATE FUNCTION taska.reject_membership_audit() RETURNS trigger LANGUAGE plpgsql"
                + " AS $$ BEGIN RAISE EXCEPTION 'fixture audit failure'; END $$")
        .fetch()
        .rowsUpdated()
        .block(WAIT);
    operator
        .sql(
            "CREATE TRIGGER reject_audit BEFORE INSERT ON taska.membership_audit"
                + " FOR EACH ROW EXECUTE FUNCTION taska.reject_membership_audit()")
        .fetch()
        .rowsUpdated()
        .block(WAIT);
    try {
      assertThrows(
          RuntimeException.class,
          () ->
              role(
                      writer(OWNER, A, "1", "setTenantMemberRole"),
                      SHARED,
                      "ROLE_TENANT_ADMIN",
                      "3",
                      UUID.randomUUID().toString())
                  .block(WAIT));
    } finally {
      operator
          .sql("DROP TRIGGER reject_audit ON taska.membership_audit")
          .fetch()
          .rowsUpdated()
          .block(WAIT);
      operator
          .sql("DROP FUNCTION taska.reject_membership_audit()")
          .fetch()
          .rowsUpdated()
          .block(WAIT);
    }
    assertEquals("3", get(A, SHARED).block(WAIT).getVersion());
    assertEquals(Membership.RoleValue.ROLE_MEMBER, get(A, SHARED).block(WAIT).getRole());
    assertEquals(10L, count("SELECT membership_version n FROM taska.tenants WHERE id='" + A + "'"));
    assertEquals(0L, count("SELECT count(*) n FROM taska.membership_audit"));
    assertEquals(0L, count("SELECT count(*) n FROM taska.idempotency_records"));
    assertEquals(0L, count("SELECT count(*) n FROM taska.outbox_events"));
  }

  @Test
  void roleChangeReplaysReceiptWrittenBeforeLifecycleCommandsWereAdded() {
    var admin = writer(OWNER, A, "1", "setTenantMemberRole");
    String key = UUID.randomUUID().toString();
    var original = role(admin, SHARED, "ROLE_TENANT_ADMIN", "3", key).block(WAIT);
    // An upgrade fixture: the published TAS-312 request digest had no state argument.
    byte[] legacy = TenantRegistryService.digest(
        "taska:membership-mutation:v1", "setTenantMemberRole", A.toString(), SHARED.toString(),
        "ROLE_TENANT_ADMIN", "3");
    operator.sql("UPDATE taska.idempotency_records SET request_hash=:hash WHERE key=:key")
        .bind("hash", legacy).bind("key", key).fetch().rowsUpdated().block(WAIT);
    assertEquals(original, role(admin, SHARED, "ROLE_TENANT_ADMIN", "3", key).block(WAIT));
    assertEquals("4", get(A, SHARED).block(WAIT).getVersion());
    assertEquals(1L, count("SELECT count(*) n FROM taska.membership_audit"));
    assertEquals(1L, count("SELECT count(*) n FROM taska.outbox_events"));
  }


  Mono<TenantActivityPage> activity(TrustedTenantContext identity, ListTenantActivityRpcRequest.Builder request) {
    var claims = identity.toBuilder().setAction("listTenantActivity").setCredentialId(identity.getSessionId()).build();
    return as(claims, new TenantActivityReader(transactions,cursor).list(request.build()));
  }

  @Test
  void activityRechecksTenantAndCurrentRoleEvenWithNoMatches() {
    var request = ListTenantActivityRpcRequest.newBuilder().setTenantId(A.toString()).setActorUserId(OWNER_B.toString());
    var admin=human(ADMIN,A,"11","admin-session");
    assertTrue(activity(admin,request).block(WAIT).getItemsList().isEmpty());
    rejects(DomainStatus.PERMISSION_DENIED,activity(human(OWNER_B,B,"2","b"),request));
    rejects(DomainStatus.PERMISSION_DENIED,activity(human(SHARED,A,"3","member"),request));
    rejects(DomainStatus.PERMISSION_DENIED,activity(human(SUSPENDED,A,"5","old-session"),request));
    rejects(DomainStatus.PERMISSION_DENIED,activity(human(ADMIN,A,"10","stale"),request));
    rejects(DomainStatus.PERMISSION_DENIED,activity(admin.toBuilder().setCredentialKind(CREDENTIAL_KIND_USER_PAT).build(),request));
    rejects(DomainStatus.INVALID_ARGUMENT,activity(owner,request.addKinds("UNKNOWN")));
    request.clearKinds();
    assertEquals(OWNER.toString(),activity(admin,request.clearActorUserId()).block(WAIT).getItems(0).getActorUserId());
    role(writer(OWNER,A,"1","setTenantMemberRole"),ADMIN,"ROLE_MEMBER","11",UUID.randomUUID().toString()).block(WAIT);
    rejects(DomainStatus.PERMISSION_DENIED,activity(admin,request));
    rejects(DomainStatus.PERMISSION_DENIED,activity(human(ADMIN,A,"12","new"),request));
  }

  @Test
  void activityKeysetIsBoundToActorSessionFiltersAndPolicy() {
    var admin = writer(OWNER,A,"1","setTenantMemberRole");
    var key=UUID.randomUUID().toString();
    role(admin,SHARED,"ROLE_MEMBER","3",UUID.randomUUID().toString()).block(WAIT);
    role(admin,SHARED,"ROLE_TENANT_ADMIN","3",key).block(WAIT);
    role(admin,SHARED,"ROLE_TENANT_ADMIN","3",key).block(WAIT);
    var request = ListTenantActivityRpcRequest.newBuilder().setTenantId(A.toString())
        .setPage(PageRequest.newBuilder().setLimit(1));
    var first=activity(owner,request).block(WAIT);
    assertTrue(first.hasNextCursor());
    assertEquals("ROLE_CHANGED",first.getItems(0).getKind());
    assertEquals(SHARED.toString(),first.getItems(0).getTargetId());
    assertEquals(Set.of(SHARED.toString(),OWNER.toString()),Set.copyOf(first.getActiveUserIdsList()));
    request.getPageBuilder().setCursor(first.getNextCursor());
    var second=activity(owner,request).block(WAIT);
    assertEquals("TENANT_CREATED",second.getItems(0).getKind());
    assertFalse(second.hasNextCursor());
    rejects(DomainStatus.INVALID_ARGUMENT,activity(human(OWNER,A,"1","other"),request));
    rejects(DomainStatus.INVALID_ARGUMENT,activity(owner,request.clone().addKinds("ROLE_CHANGED")));
    rejects(DomainStatus.INVALID_ARGUMENT,activity(owner,request.clone().setActorUserId(OWNER.toString())));
    var filtered=request.clone().clearPage().addKinds("ROLE_CHANGED").setActorUserId(OWNER.toString());
    assertEquals(first.getItemsList(),activity(owner,filtered).block(WAIT).getItemsList());
    time.set(NOW.plusSeconds(901));
    rejects(DomainStatus.INVALID_ARGUMENT,activity(owner,request));
  }

  @Test
  void activityHonorsRetentionAndRejectsRuntimeChangesToHistory() {
    operator.sql("""
        INSERT INTO taska.tenant_activity(tenant_id,actor_id,administrative,kind,target_id,created_at)
        VALUES(:tenant,:actor,true,'MEMBER_REMOVED',:target,clock_timestamp()-interval '2 years'),
              (:tenant,:actor,true,'MEMBER_SUSPENDED',:target,clock_timestamp())
        """).bind("tenant",A).bind("actor",FOREIGN).bind("target",REMOVED).then().block(WAIT);
    var request=ListTenantActivityRpcRequest.newBuilder().setTenantId(A.toString()).setActorUserId(FOREIGN.toString());
    var page=activity(owner,request).block(WAIT);
    assertEquals(1,page.getItemsCount());
    assertTrue(page.getActiveUserIdsList().isEmpty());
    assertTrue(page.getItems(0).getPlatformAdmin());
    assertEquals("MEMBER_SUSPENDED",page.getItems(0).getKind());
    for (String command : List.of("DELETE FROM taska.tenant_activity","UPDATE taska.tenant_activity SET administrative=false")) {
      StepVerifier.create(as(owner,transactions.execute(db->db.sql(command).fetch().rowsUpdated())))
          .expectErrorMatches(e->e.getCause() instanceof io.r2dbc.spi.R2dbcException sql && "42501".equals(sql.getSqlState()))
          .verify(WAIT);
    }
    assertEquals(page,activity(owner,request).block(WAIT));
  }

  @Test
  void roleChangeIsAtomicAuditedAndIdempotent() {
    var admin = writer(OWNER, A, "1", "setTenantMemberRole");
    String key = UUID.randomUUID().toString();
    var changed = role(admin, SHARED, "ROLE_TENANT_ADMIN", "3", key).block(WAIT);
    assertEquals(Membership.RoleValue.ROLE_TENANT_ADMIN, changed.getRole());
    assertEquals("4", changed.getVersion());
    assertEquals(changed, role(admin, SHARED, "ROLE_TENANT_ADMIN", "3", key).block(WAIT));
    assertEquals(1L, count("SELECT count(*) n FROM taska.outbox_events"));
    assertEquals(1L, count("SELECT count(*) n FROM taska.membership_audit"));
    var audit =
        operator
            .sql(
                "SELECT actor_id,target_user_id,result,old_role,new_role"
                    + " FROM taska.membership_audit WHERE tenant_id=:tenant")
            .bind("tenant", A)
            .fetch()
            .one()
            .block(WAIT);
    assertEquals(OWNER, audit.get("actor_id"));
    assertEquals(SHARED, audit.get("target_user_id"));
    assertEquals("SUCCEEDED", audit.get("result"));
    assertEquals("MEMBER", audit.get("old_role"));
    assertEquals("TENANT_ADMIN", audit.get("new_role"));
    assertEquals(11L, count("SELECT membership_version n FROM taska.tenants WHERE id='" + A + "'"));
    rejects(DomainStatus.ABORTED, role(admin, SHARED, "ROLE_MEMBER", "3", key));
    rejects(
        DomainStatus.ABORTED,
        role(admin, SHARED, "ROLE_MEMBER", "3", UUID.randomUUID().toString()));
    assertEquals(1L, count("SELECT count(*) n FROM taska.outbox_events"));
    assertEquals("4", get(A, SHARED).block(WAIT).getVersion());
  }

  @Test
  void ownerAndUnauthorizedActorsCannotChangeRolesOrLeave() {
    var admin = writer(OWNER, A, "1", "setTenantMemberRole");
    rejects(
        DomainStatus.FAILED_PRECONDITION,
        role(admin, OWNER, "ROLE_MEMBER", "1", UUID.randomUUID().toString()));
    rejects(
        DomainStatus.PERMISSION_DENIED,
        role(
            writer(SHARED, A, "3", "setTenantMemberRole"),
            ADMIN,
            "ROLE_MEMBER",
            "11",
            UUID.randomUUID().toString()));
    rejects(
        DomainStatus.PERMISSION_DENIED,
        role(
            writer(SUSPENDED, A, "5", "setTenantMemberRole"),
            ADMIN,
            "ROLE_MEMBER",
            "11",
            UUID.randomUUID().toString()));
    rejects(
        DomainStatus.NOT_FOUND,
        role(
            writer(FOREIGN, A, "99", "setTenantMemberRole"),
            ADMIN,
            "ROLE_MEMBER",
            "11",
            UUID.randomUUID().toString()));
    rejects(
        DomainStatus.FAILED_PRECONDITION,
        leave(writer(OWNER, A, "1", "leaveTenant"), "1", UUID.randomUUID().toString()));
    assertEquals(0L, count("SELECT count(*) n FROM taska.outbox_events"));
  }

  @Test
  void settingExistingRoleRecordsNoChangeWithoutAdvancingVersions() {
    var claims = writer(OWNER, A, "1", "setTenantMemberRole");
    var response =
        role(claims, SHARED, "ROLE_MEMBER", "3", UUID.randomUUID().toString()).block(WAIT);
    assertEquals("3", response.getVersion());
    assertEquals(10L, count("SELECT membership_version n FROM taska.tenants WHERE id='" + A + "'"));
    assertEquals(0L, count("SELECT count(*) n FROM taska.outbox_events"));
    assertEquals(
        "NO_CHANGE",
        operator
            .sql("SELECT result FROM taska.membership_audit")
            .map((r, m) -> r.get("result", String.class))
            .one()
            .block(WAIT));
  }

  @Test
  void leaveRemovesOnlyActorAndAdvancesGeneration() {
    var claims = writer(SHARED, A, "3", "leaveTenant");
    String key = UUID.randomUUID().toString();
    var result = leave(claims, null, key).block(WAIT);
    assertEquals(Operation.StateValue.STATE_SUCCEEDED, result.getState());
    assertEquals(result, leave(claims, null, key).block(WAIT));
    assertEquals(Membership.StateValue.STATE_REMOVED, get(A, SHARED).block(WAIT).getState());
    assertEquals("4", get(A, SHARED).block(WAIT).getVersion());
    assertEquals(11L, count("SELECT membership_version n FROM taska.tenants WHERE id='" + A + "'"));
    assertEquals(1L, count("SELECT count(*) n FROM taska.outbox_events"));
    assertEquals(1L, count("SELECT count(*) n FROM taska.membership_audit"));
  }

  @Test
  void suspendAndReactivationAreImmediateAuditedAndDoNotRestoreAdmin() {
    var admin = writer(OWNER, A, "1", "setTenantMemberState");
    String suspendKey = UUID.randomUUID().toString();
    var suspended = state(admin, ADMIN, "STATE_SUSPENDED", "11", suspendKey).block(WAIT);
    assertEquals(Membership.StateValue.STATE_SUSPENDED, suspended.getState());
    assertEquals(Membership.RoleValue.ROLE_TENANT_ADMIN, suspended.getRole());
    assertEquals("12", suspended.getVersion());
    assertEquals(suspended, state(admin, ADMIN, "STATE_SUSPENDED", "11", suspendKey).block(WAIT));
    assertEquals(
        4L,
        count(
            "SELECT used n FROM taska.quota_counters WHERE tenant_id='"
                + A
                + "' AND resource='SEAT'"));
    assertEquals(
        "[\"PROJECT_GRANTS\", \"ISSUE_ASSIGNMENTS\", \"PENDING_INVITATIONS\"]",
        operator
            .sql("SELECT payload->'cleanupScopes' scope FROM taska.outbox_events")
            .map((r, m) -> r.get("scope", String.class))
            .one()
            .block(WAIT));
    assertEquals(
        "11",
        operator
            .sql("SELECT payload->>'previousVersion' version FROM taska.outbox_events")
            .map((r, m) -> r.get("version", String.class))
            .one()
            .block(WAIT));
    assertEquals(
        NOW,
        Instant.parse(
            operator
                .sql("SELECT payload->>'revokedAt' revoked FROM taska.outbox_events")
                .map((r, m) -> r.get("revoked", String.class))
                .one()
                .block(WAIT)));

    String reactivateKey = UUID.randomUUID().toString();
    var reactivated = state(admin, ADMIN, "STATE_ACTIVE", "12", reactivateKey).block(WAIT);
    assertEquals(Membership.StateValue.STATE_ACTIVE, reactivated.getState());
    assertEquals(Membership.RoleValue.ROLE_MEMBER, reactivated.getRole());
    assertEquals("13", reactivated.getVersion());
    assertEquals(
        reactivated, state(admin, ADMIN, "STATE_ACTIVE", "12", reactivateKey).block(WAIT));
    assertEquals(2L, count("SELECT count(*) n FROM taska.outbox_events"));
    assertEquals(
        "[\"PENDING_INVITATIONS\"]",
        operator
            .sql(
                "SELECT payload->'cleanupScopes' scope FROM taska.outbox_events"
                    + " WHERE payload->>'previousVersion'='12'")
            .map((r, m) -> r.get("scope", String.class))
            .one()
            .block(WAIT));
    assertTrue(
        operator
            .sql(
                "SELECT payload->>'revokedAt' IS NULL revoked_missing"
                    + " FROM taska.outbox_events"
                    + " WHERE payload->>'previousVersion'='12'")
            .map((r, m) -> r.get("revoked_missing", Boolean.class))
            .one()
            .block(WAIT));
    // Replay is an idempotency receipt, not a fresh read of the current membership.
    assertEquals(
        suspended, state(admin, ADMIN, "STATE_SUSPENDED", "11", suspendKey).block(WAIT));
    assertEquals(Membership.StateValue.STATE_ACTIVE, get(A, ADMIN).block(WAIT).getState());
    assertEquals(2L, count("SELECT count(*) n FROM taska.membership_audit"));
  }

  @Test
  void removeReleasesSeatOnceAndQueuesGenerationBoundCleanup() {
    var admin = writer(OWNER, A, "1", "removeTenantMember");
    String key = UUID.randomUUID().toString();
    var removed = remove(admin, SHARED, "3", key).block(WAIT);
    assertEquals(Operation.StateValue.STATE_SUCCEEDED, removed.getState());
    assertEquals(removed, remove(admin, SHARED, "3", key).block(WAIT));
    assertEquals(Membership.StateValue.STATE_REMOVED, get(A, SHARED).block(WAIT).getState());
    assertEquals("4", get(A, SHARED).block(WAIT).getVersion());
    rejects(
        DomainStatus.ABORTED,
        remove(admin, SHARED, "4", UUID.randomUUID().toString()));
    assertEquals(
        3L,
        count(
            "SELECT used n FROM taska.quota_counters WHERE tenant_id='"
                + A
                + "' AND resource='SEAT'"));
    assertEquals(1L, count("SELECT count(*) n FROM taska.outbox_events"));
    assertEquals(
        "[\"PROJECT_GRANTS\", \"ISSUE_ASSIGNMENTS\"]",
        operator
            .sql("SELECT payload->'cleanupScopes' scope FROM taska.outbox_events")
            .map((r, m) -> r.get("scope", String.class))
            .one()
            .block(WAIT));
    rejects(
        DomainStatus.ABORTED,
        state(
            writer(OWNER, A, "1", "setTenantMemberState"),
            SHARED,
            "STATE_ACTIVE",
            "4",
            UUID.randomUUID().toString()));
  }

  @Test
  void concurrentSuspendAndRemoveAllowOnlyOneVersionWinner() {
    var suspend =
        state(
                writer(OWNER, A, "1", "setTenantMemberState"),
                SHARED,
                "STATE_SUSPENDED",
                "3",
                UUID.randomUUID().toString())
            .map(value -> "success")
            .onErrorResume(error -> Mono.just("failure"));
    var remove =
        remove(
                writer(OWNER, A, "1", "removeTenantMember"),
                SHARED,
                "3",
                UUID.randomUUID().toString())
            .map(value -> "success")
            .onErrorResume(error -> Mono.just("failure"));
    var outcomes = Flux.merge(suspend, remove).collectList().block(WAIT);
    assertEquals(1, outcomes.stream().filter("success"::equals).count());
    assertEquals(1, outcomes.stream().filter("failure"::equals).count());
    var member = get(A, SHARED).block(WAIT);
    assertEquals("4", member.getVersion());
    assertTrue(
        Set.of(Membership.StateValue.STATE_SUSPENDED, Membership.StateValue.STATE_REMOVED)
            .contains(member.getState()));
    assertEquals(1L, count("SELECT count(*) n FROM taska.outbox_events"));
    assertEquals(1L, count("SELECT count(*) n FROM taska.membership_audit"));
  }

  private UUID queuedInvitation() {
    var event = UUID.randomUUID();
    operator.sql(
        """
        WITH seats AS (
          INSERT INTO taska.quota_counters(tenant_id,resource,scope_id)
          VALUES(:tenant,'SEAT',:tenant) RETURNING tenant_id
        ), reserved AS (
          INSERT INTO taska.quota_reservations
            (id,tenant_id,resource,scope_id,operation_id,resource_owner,fence,request_hash,
             amount,state,entitlement_version,expires_at,created_at)
          SELECT gen_random_uuid(),tenant_id,'SEAT',tenant_id,gen_random_uuid(),'INVITATION',
                 1,repeat('0',64),1,'ACTIVE',1,now()+interval '1 hour',now() FROM seats
          RETURNING tenant_id,id,operation_id,expires_at
        ), pending AS (
          INSERT INTO taska.tenant_invitations
            (id,tenant_id,email_canonical,inviter_id,inviter_version,member_role,token_hash,
             secret_ref,operation_id,request_hash,reservation_id,state,issued_at,expires_at)
          SELECT gen_random_uuid(),tenant_id,'guest@fixture.invalid',:inviter,1,'MEMBER',
                 decode(repeat('00',32),'hex'),gen_random_uuid(),operation_id,
                 decode(repeat('00',32),'hex'),id,'PENDING',now(),expires_at FROM reserved
          RETURNING tenant_id,id,secret_ref,expires_at
        )
        INSERT INTO taska.invitation_private_dispatch
          (event_id,tenant_id,invitation_id,secret_ref,expires_at,next_attempt_at)
        SELECT :event,tenant_id,id,secret_ref,expires_at,now() FROM pending
        """)
        .bind("tenant",A).bind("event",event).bind("inviter",OWNER).then().block(WAIT);
    return event;
  }

  @Test
  void failedReceiptCommitIsNotASecondTransportFailure() {
    var event = queuedInvitation();
    var calls = new java.util.concurrent.atomic.AtomicInteger();
    var reads = org.mockito.Mockito.mock(ru.taska.capability.ManagedDomainReads.class, invocation -> {
      if (!"service".equals(invocation.getMethod().getName()))
        return org.mockito.Answers.RETURNS_DEFAULTS.answer(invocation);
      calls.incrementAndGet();
      return Mono.just(ru.taska.api.b2b.v1.PrivateDeliveryReceipt.newBuilder()
          .setEventId(event.toString()).build());
    });
    var beans = new org.springframework.beans.factory.support.StaticListableBeanFactory();
    beans.addBean("reads", reads);
    var worker = new InvitationDeliveryWorker(
        raw, beans.getBeanProvider(ru.taska.capability.ManagedDomainReads.class));
    // Reject only success acks. Reinterpreting the write failure as a transport failure
    // would permit a second ack, advance the retry counter and swallow the database error.
    operator.sql("ALTER TABLE taska.invitation_private_dispatch ADD CONSTRAINT test_receipt_write "
        + "CHECK(enqueued_at IS NULL)").then().block(WAIT);
    try {
      var failure = assertThrows(org.springframework.dao.DataAccessException.class,
          () -> worker.poll().block(WAIT));
      assertEquals("23514", ((io.r2dbc.spi.R2dbcException) failure.getMostSpecificCause()).getSqlState());
      assertEquals(1, calls.get());
      assertEquals(1L, count("SELECT count(*) n FROM taska.invitation_private_dispatch "
          + "WHERE technical_failures=0 AND enqueued_at IS NULL AND work_failure IS NULL"));
    } finally {
      operator.sql("ALTER TABLE taska.invitation_private_dispatch DROP CONSTRAINT test_receipt_write")
          .then().block(WAIT);
    }
  }

  @Test
  void reclaimedInvitationCountsOneTechnicalFailureAndIgnoresTheOldOwner() throws Exception {
    var event = queuedInvitation();
    var entered = new java.util.concurrent.CountDownLatch(1);
    var delayed = reactor.core.publisher.Sinks.<Object>one();
    var calls = new java.util.concurrent.atomic.AtomicInteger();
    var reads = org.mockito.Mockito.mock(ru.taska.capability.ManagedDomainReads.class, invocation -> {
      if (!"service".equals(invocation.getMethod().getName()))
        return org.mockito.Answers.RETURNS_DEFAULTS.answer(invocation);
      assertEquals(A, invocation.getArgument(4, UUID.class));
      return switch (calls.incrementAndGet()) {
        case 1 -> delayed.asMono().doOnSubscribe(ignored -> entered.countDown());
        case 2 -> Mono.error(new java.util.concurrent.TimeoutException());
        default -> Mono.error(io.grpc.Status.PERMISSION_DENIED.asRuntimeException());
      };
    });
    var beans = new org.springframework.beans.factory.support.StaticListableBeanFactory();
    beans.addBean("reads", reads);
    var worker = new InvitationDeliveryWorker(
        raw, beans.getBeanProvider(ru.taska.capability.ManagedDomainReads.class));
    var expired = worker.poll().toFuture();
    assertTrue(entered.await(10, java.util.concurrent.TimeUnit.SECONDS));
    operator.sql("UPDATE taska.tenant_work_partitions SET lease_expires_at=now()-interval '1 second' WHERE tenant_id=:tenant")
        .bind("tenant", A).then().block(WAIT);
    worker.poll().block(WAIT);
    assertTrue(delayed.tryEmitError(new java.util.concurrent.TimeoutException()).isSuccess());
    var stale = assertThrows(java.util.concurrent.ExecutionException.class,
        () -> expired.get(10, java.util.concurrent.TimeUnit.SECONDS));
    assertInstanceOf(ru.taska.jobs.TenantWorkScheduler.LeaseLost.class, stale.getCause());
    assertEquals(2,calls.get());
    assertEquals(1L,count("SELECT count(*) n FROM taska.invitation_private_dispatch "
        + "WHERE technical_failures=1 AND work_failure IS NULL"));
    operator.sql("UPDATE taska.invitation_private_dispatch SET next_attempt_at=now() WHERE event_id=:event")
        .bind("event",event).then().block(WAIT);
    worker.poll().block(WAIT);
    worker.poll().block(WAIT);
    assertEquals(3,calls.get());
    assertEquals(1L,count("SELECT count(*) n FROM taska.invitation_private_dispatch "
        + "WHERE technical_failures=1 AND work_failure='PERMANENT'"));
  }

  @Test
  void seatRecalculationPreservesActiveInvitationReservation() {
    UUID operation = UUID.randomUUID();
    operator
        .sql(
            "INSERT INTO taska.quota_counters(tenant_id,resource,scope_id)"
                + " VALUES(:tenant,'SEAT',:tenant)")
        .bind("tenant", A)
        .fetch()
        .rowsUpdated()
        .then(
            operator
                .sql(
                    "INSERT INTO taska.quota_reservations"
                        + "(id,tenant_id,resource,scope_id,operation_id,resource_owner,fence,"
                        + "request_hash,amount,state,entitlement_version,expires_at,created_at)"
                        + " VALUES(:id,:tenant,'SEAT',:tenant,:operation,'INVITATION',1,"
                        + "repeat('0',64),1,'ACTIVE',1,:expires,:now)")
                .bind("id", UUID.randomUUID())
                .bind("tenant", A)
                .bind("operation", operation)
                .bind("expires", NOW.plusSeconds(600).atOffset(ZoneOffset.UTC))
                .bind("now", NOW.atOffset(ZoneOffset.UTC))
                .fetch()
                .rowsUpdated())
        .block(WAIT);

    remove(
            writer(OWNER, A, "1", "removeTenantMember"),
            SHARED,
            "3",
            UUID.randomUUID().toString())
        .block(WAIT);

    var counter =
        operator
            .sql(
                "SELECT used,reserved FROM taska.quota_counters"
                    + " WHERE tenant_id=:tenant AND resource='SEAT'")
            .bind("tenant", A)
            .fetch()
            .one()
            .block(WAIT);
    assertEquals(3L, ((Number) counter.get("used")).longValue());
    assertEquals(1L, ((Number) counter.get("reserved")).longValue());
  }

  @Test
  void lifecycleValidationKeepsOwnerOtherTenantAndStateUnchanged() {
    rejects(
        DomainStatus.FAILED_PRECONDITION,
        state(
            writer(OWNER, A, "1", "setTenantMemberState"),
            OWNER,
            "STATE_SUSPENDED",
            "1",
            UUID.randomUUID().toString()));
    rejects(
        DomainStatus.FAILED_PRECONDITION,
        remove(
            writer(OWNER, A, "1", "removeTenantMember"),
            OWNER,
            "1",
            UUID.randomUUID().toString()));
    rejects(
        DomainStatus.ABORTED,
        state(
            writer(OWNER, A, "1", "setTenantMemberState"),
            SHARED,
            "STATE_SUSPENDED",
            "99",
            UUID.randomUUID().toString()));
    rejects(
        DomainStatus.FAILED_PRECONDITION,
        as(
            writer(OWNER, A, "1", "removeTenantMember"),
            mutations.remove(
                RemoveTenantMemberRpcRequest.newBuilder()
                    .setTenantId(A.toString())
                    .setUserId(SHARED.toString())
                    .setMutation(
                        MutationOptions.newBuilder().setIdempotencyKey(UUID.randomUUID().toString()))
                    .build())));
    assertEquals(Membership.StateValue.STATE_ACTIVE, get(A, SHARED).block(WAIT).getState());
    assertEquals("3", get(A, SHARED).block(WAIT).getVersion());
    assertEquals("99", get(B, FOREIGN).block(WAIT).getVersion());
    assertEquals(0L, count("SELECT count(*) n FROM taska.outbox_events"));
    assertEquals(0L, count("SELECT count(*) n FROM taska.membership_audit"));
    assertEquals(0L, count("SELECT count(*) n FROM taska.quota_counters"));
  }

  @Test
  void concurrentLeavesCannotRemoveTheLastActiveAdmin() {
    role(
            writer(OWNER, A, "1", "setTenantMemberRole"),
            SHARED,
            "ROLE_TENANT_ADMIN",
            "3",
            UUID.randomUUID().toString())
        .block(WAIT);
    // Model a legacy state in which ownership repair is pending; both remaining admins race.
    operator
        .sql(
            "UPDATE taska.tenant_memberships SET status='SUSPENDED'"
                + " WHERE tenant_id=:tenant AND user_id=:owner")
        .bind("tenant", A)
        .bind("owner", OWNER)
        .fetch()
        .rowsUpdated()
        .block(WAIT);
    var first =
        leave(writer(ADMIN, A, "11", "leaveTenant"), "11", UUID.randomUUID().toString())
            .map(value -> "success")
            .onErrorResume(e -> Mono.just("failure"));
    var second =
        leave(writer(SHARED, A, "4", "leaveTenant"), "4", UUID.randomUUID().toString())
            .map(value -> "success")
            .onErrorResume(e -> Mono.just("failure"));
    var outcomes = Flux.merge(first, second).collectList().block(WAIT);
    assertEquals(1, outcomes.stream().filter("success"::equals).count());
    assertEquals(1, outcomes.stream().filter("failure"::equals).count());
    assertEquals(
        1L,
        count(
            "SELECT count(*) n FROM taska.tenant_memberships"
                + " WHERE tenant_id='"
                + A
                + "' AND role='TENANT_ADMIN' AND status='ACTIVE'"));
    assertEquals(2L, count("SELECT count(*) n FROM taska.outbox_events"));
  }

  static ru.taska.api.b2b.v1.RenameTenantRpcRequest renameRequest(
      UUID tenant, String name, String version, String key) {
    var mutation = MutationOptions.newBuilder().setIdempotencyKey(key);
    if (version != null) mutation.setExpectedVersion(version);
    return ru.taska.api.b2b.v1.RenameTenantRpcRequest.newBuilder()
        .setTenantId(tenant.toString())
        .setPayload(ru.taska.api.b2b.v1.RenameTenantRequest.newBuilder().setName(name))
        .setMutation(mutation)
        .build();
  }

  Mono<Tenant> rename(TrustedTenantContext claims, String name, String version, String key) {
    return as(
        claims,
        new TenantRenameService(transactions, clock, new TenantCommandGuard(this::commercialTerms, clock))
            .rename(renameRequest(UUID.fromString(claims.getTenantId()), name, version, key)));
  }

  @Test
  void ownerRenameIsAtomicAndPreservesOtherCompanyAndMemberships() {
    var claims = writer(OWNER, A, "1", "renameTenant");
    var result = rename(claims, "Company renamed", "1", UUID.randomUUID().toString()).block(WAIT);
    assertEquals("Company renamed", result.getName());
    assertEquals("2", result.getVersion());
    assertEquals(OWNER.toString(), result.getOwnerId());
    assertEquals("1", result.getOwnerVersion());
    assertEquals(8L, count("SELECT count(*) n FROM taska.tenant_memberships"));
    assertEquals(1L, count("SELECT count(*) n FROM taska.tenants WHERE name='fixture'"));
    assertEquals(
        1L, count("SELECT count(*) n FROM taska.outbox_events WHERE event_type='TenantRenamed'"));
    assertEquals(
        1L,
        count(
            "SELECT count(*) n FROM taska.tenant_rename_audit WHERE result='SUCCEEDED'"
                + " AND actor_id='"
                + OWNER
                + "' AND NOT administrative"));
    var registry = new TenantRegistryService(transactions, null, null, clock, Duration.ofDays(30));
    var read =
        as(
                claims.toBuilder().setAction("getTenant").build(),
                registry.get(
                    ru.taska.api.b2b.v1.GetTenantRpcRequest.newBuilder()
                        .setTenantId(A.toString())
                        .build()))
            .block(WAIT);
    assertEquals(result, read.toBuilder().clearMembership().build());
    assertEquals(member(Membership.RoleValue.ROLE_TENANT_ADMIN, true, "1"), read.getMembership());
    assertEquals(
        0L,
        as(
                claims,
                transactions.execute(
                    db ->
                        db.sql(
                                "SELECT count(*) n FROM taska.tenant_rename_audit WHERE"
                                    + " tenant_id=:tenant")
                            .bind("tenant", B)
                            .map((r, m) -> r.get("n", Long.class))
                            .one()))
            .block(WAIT));
  }

  @Test
  void administrativeCatalogRequiresPrimaryMfaAndDoesNotInventMembership() {
    var identities = org.mockito.Mockito.mock(ru.taska.security.tenant.RpcTrustBackend.class);
    var facts =
        new java.util.concurrent.atomic.AtomicReference<>(
            ru.taska.api.b2b.v1.RpcActorFacts.newBuilder()
                .setActorUserId(FOREIGN.toString())
                .setActorGeneration("3")
                .setGlobalAdmin(true)
                .setWebMfa(true)
                .build());
    org.mockito.Mockito.when(
            identities.actorFacts(
                org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.anyString(),
                org.mockito.ArgumentMatchers.any()))
        .thenAnswer(call -> Mono.just(facts.get()));
    var lists =
        new TenantListService(
            raw,
            TransactionalOperator.create(new R2dbcTransactionManager(pool)),
            cursor,
            identities);
    var claims =
        globalList(FOREIGN, id(779).toString()).toBuilder()
            .setAction("listAdministrativeTenants")
            .build();
    var request =
        ListTenantsRpcRequest.newBuilder().setPage(PageRequest.newBuilder().setLimit(1)).build();
    var first = as(claims, lists.list(request)).block(WAIT);
    assertEquals(1, first.getItemsCount());
    assertFalse(first.getItems(0).hasMembership());
    assertTrue(first.hasNextCursor());
    var second =
        as(
                claims,
                lists.list(
                    request.toBuilder()
                        .setPage(request.getPage().toBuilder().setCursor(first.getNextCursor()))
                        .build()))
            .block(WAIT);
    assertNotEquals(first.getItems(0).getId(), second.getItems(0).getId());
    facts.set(facts.get().toBuilder().setWebMfa(false).build());
    rejects(DomainStatus.PERMISSION_DENIED, as(claims, lists.list(request)));
    facts.set(facts.get().toBuilder().setWebMfa(true).setGlobalAdmin(false).build());
    rejects(DomainStatus.PERMISSION_DENIED, as(claims, lists.list(request)));
  }

  @Test
  void selectedAdministratorCanManageMembersWithoutBecomingOne() {
    restrict("PLATFORM_BLOCK");
    var selected =
        writer(FOREIGN, A, "1", "setTenantMemberRole").toBuilder()
            .clearMembershipGeneration()
            .setCredentialId(human(FOREIGN, A, "1", "writer-" + FOREIGN).getSessionId())
            .setAdministrativeScope(
                ru.taska.api.b2b.v1.AdminScope.newBuilder()
                    .setKind(ru.taska.api.b2b.v1.AdminScope.KindValue.KIND_TENANT_SET)
                    .addTenantIds(A.toString()))
            .setAdministrativeLevel(ru.taska.api.b2b.v1.AdminGrant.LevelValue.LEVEL_MODIFY)
            .build();
    var membership = get(A, SHARED).block(WAIT);
    var changed =
        role(
                selected,
                SHARED,
                "ROLE_TENANT_ADMIN",
                membership.getVersion(),
                UUID.randomUUID().toString())
            .block(WAIT);
    assertEquals(Membership.RoleValue.ROLE_TENANT_ADMIN, changed.getRole());
    rejects(
        DomainStatus.ABORTED,
        role(
            selected,
            SHARED,
            "ROLE_MEMBER",
            membership.getVersion(),
            UUID.randomUUID().toString()));
    rejects(
        DomainStatus.PERMISSION_DENIED,
        role(
            selected.toBuilder().clearAdministrativeScope().clearAdministrativeLevel().build(),
            SHARED,
            "ROLE_MEMBER",
            changed.getVersion(),
            UUID.randomUUID().toString()));
    var log=activity(owner,ListTenantActivityRpcRequest.newBuilder().setTenantId(A.toString()).addKinds("ROLE_CHANGED")).block(WAIT);
    assertTrue(log.getItems(0).getPlatformAdmin());
    assertFalse(log.getActiveUserIdsList().contains(FOREIGN.toString()));
    var listed =
        as(
                selected.toBuilder().setAction("listTenantMembers").build(),
                service.list(
                    ListTenantMembersRpcRequest.newBuilder().setTenantId(A.toString()).build()))
            .block(WAIT);
    assertTrue(
        listed.getItemsList().stream().noneMatch(m -> m.getUserId().equals(FOREIGN.toString())));
    rejects(
        DomainStatus.FAILED_PRECONDITION,
        role(selected, OWNER, "ROLE_MEMBER", "1", UUID.randomUUID().toString()));
  }

  @Test
  void listTenantsIsActorScopedKeysetPagedAndImmediatelyReflectsRename() {
    UUID listActor = UUID.randomUUID();
    assertEquals(
        2L,
        operator
            .sql(
                "INSERT INTO taska.tenant_memberships (tenant_id,user_id,role,status)"
                    + " VALUES (:a,:actor,'MEMBER','ACTIVE'),(:b,:actor,'MEMBER','ACTIVE')")
            .bind("a", A)
            .bind("b", B)
            .bind("actor", listActor)
            .fetch()
            .rowsUpdated()
            .block(WAIT));
    var registry = registryWithList();
    String session = id(777).toString();
    var claims = globalList(listActor, session);

    var first = tenantList(registry, claims, 1, null).block(WAIT);
    assertEquals(1, first.getItemsCount());
    assertTrue(first.hasNextCursor());
    var second = tenantList(registry, claims, 1, first.getNextCursor()).block(WAIT);
    assertEquals(1, second.getItemsCount());
    assertFalse(second.hasNextCursor());
    assertEquals(
        Set.of(A.toString(), B.toString()),
        Set.of(first.getItems(0).getId(), second.getItems(0).getId()));

    rejects(
        DomainStatus.INVALID_ARGUMENT,
        tenantList(registry, globalList(OWNER, session), 1, first.getNextCursor()));
    rejects(
        DomainStatus.INVALID_ARGUMENT,
        tenantList(registry, claims, 2, first.getNextCursor()));
    rejects(
        DomainStatus.PERMISSION_DENIED,
        tenantList(
            registry,
            claims.toBuilder()
                .setCredentialKind(CREDENTIAL_KIND_USER_PAT)
                .setCredentialId(id(778).toString())
                .build(),
            1,
            null));

    assertEquals(
        "List fresh",
        rename(writer(OWNER, A, "1", "renameTenant"), "List fresh", "1", id(779).toString())
            .block(WAIT)
            .getName());
    var fresh = tenantList(registry, claims, 50, null).block(WAIT);
    var currentA =
        fresh.getItemsList().stream().filter(t -> t.getId().equals(A.toString())).findFirst();
    assertTrue(currentA.isPresent());
    assertEquals("List fresh", currentA.get().getName());
    assertEquals("2", currentA.get().getVersion());

    var ownerOnly = tenantList(registry, globalList(OWNER, id(780).toString()), 50, null).block(WAIT);
    assertEquals(List.of(A.toString()), ownerOnly.getItemsList().stream().map(Tenant::getId).toList());
    var foreignOnly =
        tenantList(registry, globalList(FOREIGN, id(781).toString()), 50, null).block(WAIT);
    assertEquals(
        List.of(B.toString()), foreignOnly.getItemsList().stream().map(Tenant::getId).toList());
    assertEquals(
        0L,
        raw.sql("SELECT count(*) n FROM taska.tenants")
            .map((r, m) -> r.get("n", Long.class))
            .one()
            .block(WAIT));
  }

  @Test
  void getTenantUsesCurrentMembershipSnapshotAndAllowsOnlyTargetScopedAdminRead() {
    var registry = new TenantRegistryService(transactions, null, null, clock, Duration.ofDays(30));
    var active = human(SHARED, A, "3", "get-shared").toBuilder().setAction("getTenant").build();
    assertEquals(A.toString(), tenantRead(registry, active, A).block(WAIT).getId());
    var stale = human(OWNER, A, "2", "get-stale").toBuilder().setAction("getTenant").build();
    rejects(DomainStatus.UNAUTHENTICATED, tenantRead(registry, stale, A));
    var suspended =
        human(SUSPENDED, A, "5", "get-suspended").toBuilder().setAction("getTenant").build();
    rejects(DomainStatus.NOT_FOUND, tenantRead(registry, suspended, A));

    var adminRead =
        human(FOREIGN, A, "99", "admin-read")
            .toBuilder()
                .setAction("getTenant")
                .setCredentialKind(CREDENTIAL_KIND_WEB_GLOBAL)
                .clearMembershipGeneration()
                .setAdministrativeLevel(
                    ru.taska.api.b2b.v1.AdminGrant.LevelValue.LEVEL_READ)
                .setAdministrativeScope(
                    ru.taska.api.b2b.v1.AdminScope.newBuilder()
                        .setKind(ru.taska.api.b2b.v1.AdminScope.KindValue.KIND_TENANT_SET)
                        .addTenantIds(A.toString()))
                .build();
    assertEquals(A.toString(), tenantRead(registry, adminRead, A).block(WAIT).getId());
    var wrongTarget = adminRead.toBuilder().setTenantId(B.toString()).build();
    rejects(DomainStatus.PERMISSION_DENIED, tenantRead(registry, wrongTarget, B));
  }

  static ru.taska.api.b2b.v1.CallerMembership member(
      Membership.RoleValue role, boolean owner, String version) {
    return ru.taska.api.b2b.v1.CallerMembership.newBuilder()
        .setRole(role)
        .setState(Membership.StateValue.STATE_ACTIVE)
        .setIsOwner(owner)
        .setVersion(version)
        .build();
  }

  /** Paid tenant created after the seed; FK owner→membership is checked at commit. */
  void paidTenant(UUID tenant, UUID owner, String lifecycle, String closure, int minutes) {
    seedTenant(tenant, owner, lifecycle, closure, minutes, "PAID");
  }

  void seedTenant(
      UUID tenant, UUID owner, String lifecycle, String closure, int minutes, String kind) {
    var insert =
        operator
            .sql(
                "INSERT INTO"
                    + " taska.tenants(id,name,owner_id,lifecycle,creation_kind,creation_deadline_at,created_at,plan_version_id,creation_actor_id,creation_request_hash,creation_operation_id,creation_closure_reason,creation_closed_at)"
                    + " VALUES (:id,'fixture-company',:owner,:lifecycle,:kind,CASE WHEN"
                    + " :kind='PAID' THEN now()+interval '30 days'"
                    + " END,now()+make_interval(mins=>:minutes),:plan,:owner,decode(repeat('00',32),'hex'),:operation,:closure,CASE"
                    + " WHEN :closure::text IS NULL THEN NULL ELSE now() END)")
            .bind("id", tenant)
            .bind("owner", owner)
            .bind("lifecycle", lifecycle)
            .bind("kind", kind)
            .bind("minutes", minutes)
            .bind("plan", id("FREE".equals(kind) ? 500 : 501))
            .bind("operation", UUID.randomUUID());
    insert =
        closure == null
            ? insert.bindNull("closure", String.class)
            : insert.bind("closure", closure);
    TransactionalOperator.create(new R2dbcTransactionManager(operatorFactory))
        .transactional(
            insert
                .fetch()
                .rowsUpdated()
                .then(
                    operator
                        .sql(
                            "INSERT INTO taska.tenant_memberships(tenant_id,user_id,role,status)"
                                + " VALUES (:t,:u,'TENANT_ADMIN','ACTIVE')")
                        .bind("t", tenant)
                        .bind("u", owner)
                        .fetch()
                        .rowsUpdated()))
        .block(WAIT);
  }

  @Test
  void listTenantsCarriesOwnMembershipPerCompanyWithIndependentStates() {
    UUID awaiting = id(3), closed = id(4), deleted = id(5);
    paidTenant(awaiting, SHARED, "AWAITING_PAYMENT", null, 1);
    paidTenant(closed, OWNER, "AUTO_CLOSED", "AUTO_EXPIRED", 2);
    paidTenant(deleted, OWNER, "DELETED", null, 3);
    operator
        .sql(
            "INSERT INTO taska.tenant_memberships(tenant_id,user_id,role,status,version) VALUES"
                + " (:closed,:u,'MEMBER','ACTIVE',6),(:deleted,:u,'MEMBER','ACTIVE',8)")
        .bind("closed", closed)
        .bind("deleted", deleted)
        .bind("u", SHARED)
        .fetch()
        .rowsUpdated()
        .block(WAIT);

    // SHARED: ACTIVE MEMBER in A, SUSPENDED in B, owner of the unpaid company, member of the
    // closed one and of a DELETED one.
    var page =
        tenantList(registryWithList(), globalList(SHARED, id(790).toString()), 50, null)
            .block(WAIT);
    assertFalse(page.hasNextCursor());
    assertEquals(
        List.of(A.toString(), awaiting.toString(), closed.toString()),
        page.getItemsList().stream().map(Tenant::getId).toList());

    var active = page.getItems(0);
    assertEquals(Tenant.LifecycleValue.LIFECYCLE_ACTIVE, active.getLifecycle());
    assertEquals(0, active.getRestrictionsCount());
    assertEquals(member(Membership.RoleValue.ROLE_MEMBER, false, "3"), active.getMembership());

    var unpaid = page.getItems(1);
    assertEquals(Tenant.LifecycleValue.LIFECYCLE_AWAITING_PAYMENT, unpaid.getLifecycle());
    assertEquals(
        List.of(ru.taska.api.b2b.v1.RestrictionCode.RESTRICTION_CODE_PENDING_FIRST_PAYMENT),
        unpaid.getRestrictionsList());
    assertTrue(unpaid.hasCreationDeadline());
    assertEquals(
        member(Membership.RoleValue.ROLE_TENANT_ADMIN, true, "1"), unpaid.getMembership());

    var closure = page.getItems(2);
    assertEquals(Tenant.LifecycleValue.LIFECYCLE_AUTO_CLOSED, closure.getLifecycle());
    assertEquals(
        Tenant.CreationClosureReason.CREATION_CLOSURE_REASON_AUTO_EXPIRED,
        closure.getCreationClosureReason());
    assertTrue(closure.hasCreationClosedAt());
    assertEquals(member(Membership.RoleValue.ROLE_MEMBER, false, "6"), closure.getMembership());

    // The same companies seen by another member keep that member's own role and owner flag.
    var owner =
        tenantList(registryWithList(), globalList(OWNER, id(791).toString()), 50, null)
            .block(WAIT);
    assertEquals(
        List.of(A.toString(), closed.toString()),
        owner.getItemsList().stream().map(Tenant::getId).toList());
    assertEquals(
        List.of(
            member(Membership.RoleValue.ROLE_TENANT_ADMIN, true, "1"),
            member(Membership.RoleValue.ROLE_TENANT_ADMIN, true, "1")),
        owner.getItemsList().stream().map(Tenant::getMembership).toList());
  }

  @Test
  void listTenantsAndDeepLinkFollowCurrentMembershipOnNextCall() {
    var registry = registryWithList();
    var claims = globalList(SHARED, id(792).toString());
    assertEquals(
        List.of(member(Membership.RoleValue.ROLE_MEMBER, false, "3")),
        tenantList(registry, claims, 50, null).block(WAIT).getItemsList().stream()
            .map(Tenant::getMembership)
            .toList());

    var promoted =
        role(
                writer(OWNER, A, "1", "setTenantMemberRole"),
                SHARED,
                "ROLE_TENANT_ADMIN",
                "3",
                UUID.randomUUID().toString())
            .block(WAIT);
    assertEquals("4", promoted.getVersion());
    assertEquals(
        List.of(member(Membership.RoleValue.ROLE_TENANT_ADMIN, false, "4")),
        tenantList(registry, claims, 50, null).block(WAIT).getItemsList().stream()
            .map(Tenant::getMembership)
            .toList());
    var staleLink = human(SHARED, A, "3", "deep-link").toBuilder().setAction("getTenant").build();
    rejects(DomainStatus.UNAUTHENTICATED, tenantRead(registry, staleLink, A));
    assertEquals(
        member(Membership.RoleValue.ROLE_TENANT_ADMIN, false, "4"),
        tenantRead(registry, staleLink.toBuilder().setMembershipGeneration("4").build(), A)
            .block(WAIT)
            .getMembership());

    leave(writer(SHARED, A, "4", "leaveTenant"), null, UUID.randomUUID().toString()).block(WAIT);
    var afterLeave = tenantList(registry, claims, 50, null).block(WAIT);
    assertEquals(0, afterLeave.getItemsCount());
    assertFalse(afterLeave.hasNextCursor());
    for (String generation : List.of("4", "5"))
      rejects(
          DomainStatus.NOT_FOUND,
          tenantRead(registry, staleLink.toBuilder().setMembershipGeneration(generation).build(), A));
  }

  @Test
  void getTenantCarriesCallerMembershipOnlyForMemberReads() {
    var registry = new TenantRegistryService(transactions, null, null, clock, Duration.ofDays(30));
    var shared = human(SHARED, A, "3", "member-read").toBuilder().setAction("getTenant").build();
    assertEquals(
        member(Membership.RoleValue.ROLE_MEMBER, false, "3"),
        tenantRead(registry, shared, A).block(WAIT).getMembership());
    var owner = human(OWNER, A, "1", "owner-read").toBuilder().setAction("getTenant").build();
    assertEquals(
        member(Membership.RoleValue.ROLE_TENANT_ADMIN, true, "1"),
        tenantRead(registry, owner, A).block(WAIT).getMembership());
    var foreign =
        human(FOREIGN, A, "99", "foreign-read").toBuilder().setAction("getTenant").build();
    rejects(DomainStatus.NOT_FOUND, tenantRead(registry, foreign, A));

    // OWNER is also an ACTIVE member of A; an administrative read still is not a membership view.
    var adminRead =
        owner.toBuilder()
            .setCredentialKind(CREDENTIAL_KIND_WEB_GLOBAL)
            .clearMembershipGeneration()
            .setAdministrativeLevel(ru.taska.api.b2b.v1.AdminGrant.LevelValue.LEVEL_READ)
            .setAdministrativeScope(
                ru.taska.api.b2b.v1.AdminScope.newBuilder()
                    .setKind(ru.taska.api.b2b.v1.AdminScope.KindValue.KIND_TENANT_SET)
                    .addTenantIds(A.toString()))
            .build();
    var administrative = tenantRead(registry, adminRead, A).block(WAIT);
    assertEquals(A.toString(), administrative.getId());
    assertFalse(administrative.hasMembership());
  }

  @Test
  void renameSameNameHasReceiptAndAuditWithoutEventOrVersionChange() {
    var claims = writer(OWNER, A, "1", "renameTenant");
    String key = UUID.randomUUID().toString();
    var first = rename(claims, "fixture", "1", key).block(WAIT);
    assertEquals("1", first.getVersion());
    var conflict =
        assertThrows(
            DomainException.class, () -> rename(claims, "New name", "1", key).block(WAIT));
    assertEquals(DomainStatus.ABORTED, conflict.getStatus());
    assertEquals("IDEMPOTENCY_CONFLICT", conflict.getDetails().get("code"));

    assertEquals(first, rename(claims, "fixture", "1", key).block(WAIT));
    var current =
        tenantRead(registryWithList(), claims.toBuilder().setAction("getTenant").build(), A)
            .block(WAIT);
    assertEquals(first, current.toBuilder().clearMembership().build());
    assertEquals(0L, count("SELECT count(*) n FROM taska.outbox_events"));
    assertEquals(
        1L, count("SELECT count(*) n FROM taska.tenant_rename_audit WHERE result='NO_CHANGE'"));
    assertEquals(1L, count("SELECT count(*) n FROM taska.idempotency_records"));

    String newKey = UUID.randomUUID().toString();
    var updated = rename(claims, "New name", "1", newKey).block(WAIT);
    assertEquals("2", updated.getVersion());
    assertEquals(first, rename(claims, "fixture", "1", key).block(WAIT));

    var changedVersion =
        assertThrows(DomainException.class, () -> rename(claims, "fixture", "2", key).block(WAIT));
    assertEquals("IDEMPOTENCY_CONFLICT", changedVersion.getDetails().get("code"));
    var staleVersion =
        assertThrows(
            DomainException.class,
            () -> rename(claims, "fixture", "1", UUID.randomUUID().toString()).block(WAIT));
    assertEquals("VERSION_CONFLICT", staleVersion.getDetails().get("code"));
    assertEquals(
        updated,
        tenantRead(registryWithList(), claims.toBuilder().setAction("getTenant").build(), A)
            .block(WAIT)
            .toBuilder()
            .clearMembership()
            .build());
    assertEquals(1L, count("SELECT count(*) n FROM taska.outbox_events"));
    assertEquals(2L, count("SELECT count(*) n FROM taska.tenant_rename_audit"));
    assertEquals(2L, count("SELECT count(*) n FROM taska.idempotency_records"));
  }

  @Test
  void renameReplayReturnsSavedResultAndRechecksCurrentOwnership() {
    var claims = writer(OWNER, A, "1", "renameTenant");
    String key = UUID.randomUUID().toString();
    var first = rename(claims, "First", "1", key).block(WAIT);
    rename(claims, "Second", "2", UUID.randomUUID().toString()).block(WAIT);
    assertEquals(first, rename(claims, "First", "1", key).block(WAIT));
    rejects(DomainStatus.ABORTED, rename(claims, "Changed payload", "1", key));
    assertEquals(2L, count("SELECT count(*) n FROM taska.outbox_events"));
    operator
        .sql("UPDATE taska.tenants SET owner_id=:owner WHERE id=:tenant")
        .bind("owner", ADMIN)
        .bind("tenant", A)
        .fetch()
        .rowsUpdated()
        .block(WAIT);
    rejects(DomainStatus.PERMISSION_DENIED, rename(claims, "First", "1", key));
  }

  @Test
  void renameRejectsNonOwnersInactiveMembersAndWrongTenant() {
    for (var claims :
        List.of(
            writer(ADMIN, A, "11", "renameTenant"),
            writer(SHARED, A, "3", "renameTenant"),
            writer(SUSPENDED, A, "5", "renameTenant"))) {
      rejects(
          DomainStatus.PERMISSION_DENIED,
          rename(claims, "Denied", "1", UUID.randomUUID().toString()));
    }
    rejects(
        DomainStatus.NOT_FOUND,
        rename(
            writer(OWNER_B, A, "2", "renameTenant"), "Foreign", "1", UUID.randomUUID().toString()));
    rejects(
        DomainStatus.UNAUTHENTICATED,
        rename(
            writer(OWNER, A, "999", "renameTenant"), "Revoked", "1", UUID.randomUUID().toString()));
    var request = renameRequest(B, "Foreign", "1", UUID.randomUUID().toString());
    rejects(
        DomainStatus.PERMISSION_DENIED,
        as(
            writer(OWNER, A, "1", "renameTenant"),
            new TenantRenameService(transactions, clock, new TenantCommandGuard(this::commercialTerms, clock)).rename(request)));
    rejects(
        DomainStatus.UNAUTHENTICATED, new TenantRenameService(transactions, clock, new TenantCommandGuard(this::commercialTerms, clock)).rename(request));
    assertEquals(0L, count("SELECT count(*) n FROM taska.tenant_rename_audit"));
    assertEquals(0L, count("SELECT count(*) n FROM taska.outbox_events"));
  }

  @Test
  void renameValidatesUnicodeNamesAndPreconditions() {
    var claims = writer(OWNER, A, "1", "renameTenant");
    for (String name :
        List.of(
            "",
            " ",
            " Leading",
            "Trailing ",
            "A\nB",
            "A\u0085B",
            "\u2003Company",
            "Company\u3000",
            "\ud83d\ude80".repeat(121))) {
      var error =
          assertThrows(
              DomainException.class,
              () -> rename(claims, name, "1", UUID.randomUUID().toString()).block(WAIT));
      assertEquals(DomainStatus.INVALID_ARGUMENT, error.getStatus());
      assertEquals("name", error.getDetails().get("field"));
    }
    rejects(
        DomainStatus.FAILED_PRECONDITION,
        rename(claims, "Valid", null, UUID.randomUUID().toString()));
    for (String version : List.of("0", "-1", "01", "+1", " 1", "\"1\"", "9223372036854775808")) {
      rejects(
          DomainStatus.INVALID_ARGUMENT,
          rename(claims, "Valid", version, UUID.randomUUID().toString()));
    }
    rejects(DomainStatus.INVALID_ARGUMENT, rename(claims, "Valid", "1", "bad-key"));
    var result =
        rename(claims, "\ud83d\ude80".repeat(120), "1", UUID.randomUUID().toString()).block(WAIT);
    assertEquals(120, result.getName().codePointCount(0, result.getName().length()));
  }

  @Test
  void concurrentRenamesHaveOneWinnerAndOneVersionConflict() {
    var claims = writer(OWNER, A, "1", "renameTenant");
    var outcomes =
        Flux.merge(
                rename(claims, "First", "1", UUID.randomUUID().toString()).materialize(),
                rename(claims, "Second", "1", UUID.randomUUID().toString()).materialize())
            .collectList()
            .block(WAIT);
    assertEquals(1, outcomes.stream().filter(reactor.core.publisher.Signal::isOnNext).count());
    var error =
        outcomes.stream()
            .filter(reactor.core.publisher.Signal::isOnError)
            .findFirst()
            .orElseThrow()
            .getThrowable();
    assertEquals(DomainStatus.ABORTED, assertInstanceOf(DomainException.class, error).getStatus());
    assertEquals(1L, count("SELECT count(*) n FROM taska.outbox_events"));
    assertEquals(1L, count("SELECT count(*) n FROM taska.idempotency_records"));
  }

  @Test
  void concurrentIdenticalRenameRetriesHaveOneEffect() {
    var claims = writer(OWNER, A, "1", "renameTenant");
    String key = UUID.randomUUID().toString();
    var results =
        Flux.merge(rename(claims, "One effect", "1", key), rename(claims, "One effect", "1", key))
            .collectList()
            .block(WAIT);
    assertEquals(2, results.size());
    assertEquals(results.get(0), results.get(1));
    assertEquals(1L, count("SELECT count(*) n FROM taska.outbox_events"));
    assertEquals(1L, count("SELECT count(*) n FROM taska.tenant_rename_audit"));
  }

  @Test
  void renameRollsBackNameVersionReceiptAndEventWhenAuditFails() {
    var claims = writer(OWNER, A, "1", "renameTenant");
    operator
        .sql(
            "ALTER TABLE taska.tenant_rename_audit ADD CONSTRAINT rename_test_failure"
                + " CHECK (result <> 'SUCCEEDED')")
        .then()
        .block(WAIT);
    try {
      StepVerifier.create(rename(claims, "Rolled back", "1", UUID.randomUUID().toString()))
          .expectError()
          .verify(WAIT);
    } finally {
      operator
          .sql("ALTER TABLE taska.tenant_rename_audit DROP CONSTRAINT rename_test_failure")
          .then()
          .block(WAIT);
    }
    assertEquals(
        2L, count("SELECT count(*) n FROM taska.tenants WHERE name='fixture' AND version=1"));
    assertEquals(0L, count("SELECT count(*) n FROM taska.outbox_events"));
    assertEquals(0L, count("SELECT count(*) n FROM taska.idempotency_records"));
    assertEquals(0L, count("SELECT count(*) n FROM taska.tenant_rename_audit"));
  }

  @Test
  void administrativeRenameRequiresModifyAuthorityForTargetTenant() {
    var claims =
        writer(FOREIGN, A, "99", "renameTenant").toBuilder()
            .setCredentialKind(CREDENTIAL_KIND_ADMIN_PAT)
            .setCredentialId(id(900).toString())
            .setGrantId(id(901).toString())
            .setGrantGeneration("1")
            .clearMembershipGeneration()
            .setAdministrativeLevel(ru.taska.api.b2b.v1.AdminGrant.LevelValue.LEVEL_MODIFY)
            .setAdministrativeScope(
                ru.taska.api.b2b.v1.AdminScope.newBuilder()
                    .setKind(ru.taska.api.b2b.v1.AdminScope.KindValue.KIND_TENANT_SET)
                    .addTenantIds(A.toString()))
            .build();
    var readOnly =
        claims.toBuilder()
            .setAdministrativeLevel(ru.taska.api.b2b.v1.AdminGrant.LevelValue.LEVEL_READ)
            .build();
    rejects(
        DomainStatus.PERMISSION_DENIED,
        rename(readOnly, "Denied", "1", UUID.randomUUID().toString()));
    rejects(
        DomainStatus.PERMISSION_DENIED,
        rename(
            claims.toBuilder()
                .setAdministrativeScope(
                    claims.getAdministrativeScope().toBuilder()
                        .clearTenantIds()
                        .addTenantIds(B.toString()))
                .build(),
            "Denied",
            "1",
            UUID.randomUUID().toString()));
    operator
        .sql("UPDATE taska.tenants SET lifecycle='AWAITING_PAYMENT' WHERE id=:tenant")
        .bind("tenant", A)
        .then()
        .block(WAIT);
    assertEquals(
        "Admin rename",
        rename(claims, "Admin rename", "1", UUID.randomUUID().toString()).block(WAIT).getName());
    assertEquals(
        1L,
        count(
            "SELECT count(*) n FROM taska.tenant_rename_audit"
                + " WHERE administrative AND actor_id='"
                + FOREIGN
                + "'"));
  }

  @Test
  void renameRejectsUnknownFieldsAndCredentialScopeDowngrades() {
    var claims = writer(OWNER, A, "1", "renameTenant");
    var request = renameRequest(A, "Valid", "1", UUID.randomUUID().toString());
    var unknown =
        com.google.protobuf.UnknownFieldSet.newBuilder()
            .addField(
                99, com.google.protobuf.UnknownFieldSet.Field.newBuilder().addVarint(1).build())
            .build();
    var renameService = new TenantRenameService(transactions, clock, new TenantCommandGuard(this::commercialTerms, clock));
    rejects(
        DomainStatus.INVALID_ARGUMENT,
        as(claims, renameService.rename(request.toBuilder().setUnknownFields(unknown).build())));
    rejects(
        DomainStatus.INVALID_ARGUMENT,
        as(
            claims,
            renameService.rename(
                request.toBuilder()
                    .setPayload(request.getPayload().toBuilder().setUnknownFields(unknown))
                    .build())));
    for (var denied :
        List.of(
            claims.toBuilder().setAction("getTenant").build(),
            claims.toBuilder().clearScopes().addScopes("read").build(),
            claims.toBuilder().setCredentialKind(CREDENTIAL_KIND_SERVICE).build(),
            claims.toBuilder().clearMembershipGeneration().build())) {
      rejects(
          DomainStatus.PERMISSION_DENIED,
          rename(denied, "Denied", "1", UUID.randomUUID().toString()));
    }
    String key = UUID.randomUUID().toString();
    rename(claims, "First session", "1", key).block(WAIT);
    rejects(
        DomainStatus.ABORTED,
        rename(
            claims.toBuilder().setSessionId(UUID.randomUUID().toString()).build(),
            "First session",
            "1",
            key));
    assertEquals(1L, count("SELECT count(*) n FROM taska.idempotency_records"));
  }

  @Test
  void administrativeWebRenameSkipsMembershipAndRespectsDeletionState() {
    var claims =
        writer(FOREIGN, A, "99", "renameTenant").toBuilder()
            .setCredentialKind(CREDENTIAL_KIND_WEB_GLOBAL)
            .clearMembershipGeneration()
            .setAdministrativeLevel(ru.taska.api.b2b.v1.AdminGrant.LevelValue.LEVEL_MODIFY)
            .setAdministrativeScope(
                ru.taska.api.b2b.v1.AdminScope.newBuilder()
                    .setKind(ru.taska.api.b2b.v1.AdminScope.KindValue.KIND_PLATFORM))
            .build();
    operator
        .sql("UPDATE taska.tenants SET lifecycle='DELETING' WHERE id=:tenant")
        .bind("tenant", A)
        .then()
        .block(WAIT);
    String key = UUID.randomUUID().toString();
    var error =
        assertThrows(
            DomainException.class, () -> rename(claims, "Admin web", "1", key).block(WAIT));
    assertEquals(DomainStatus.FAILED_PRECONDITION, error.getStatus());
    assertEquals("INVALID_STATE", error.getDetails().get("code"));
    assertEquals(
        2L, count("SELECT count(*) n FROM taska.tenants WHERE name='fixture' AND version=1"));
    assertEquals(0L, count("SELECT count(*) n FROM taska.tenant_rename_audit"));
    assertEquals(0L, count("SELECT count(*) n FROM taska.outbox_events"));
    assertEquals(0L, count("SELECT count(*) n FROM taska.idempotency_records"));

    var active = claims.toBuilder().setTenantId(B.toString()).build();
    assertEquals("Admin web", rename(active, "Admin web", "1", key).block(WAIT).getName());
    assertEquals(
        1L, count("SELECT count(*) n FROM taska.tenant_rename_audit WHERE administrative"));
  }

  @Test
  void renameChecksLifecycleAndRollsBackOnFailedEventInsertion() {
    var claims = writer(OWNER, A, "1", "renameTenant");
    operator
        .sql("UPDATE taska.tenants SET lifecycle='PROVISIONING' WHERE id=:tenant")
        .bind("tenant", A)
        .then()
        .block(WAIT);
    rejects(
        DomainStatus.FAILED_PRECONDITION,
        rename(claims, "Not active", "1", UUID.randomUUID().toString()));
    operator
        .sql("UPDATE taska.tenants SET lifecycle='ACTIVE' WHERE id=:tenant")
        .bind("tenant", A)
        .then()
        .block(WAIT);
    operator
        .sql(
            "ALTER TABLE taska.outbox_events ADD CONSTRAINT rename_test_failure"
                + " CHECK (event_type <> 'TenantRenamed')")
        .then()
        .block(WAIT);
    try {
      StepVerifier.create(rename(claims, "Rolled back", "1", UUID.randomUUID().toString()))
          .expectError()
          .verify(WAIT);
    } finally {
      operator
          .sql("ALTER TABLE taska.outbox_events DROP CONSTRAINT rename_test_failure")
          .then()
          .block(WAIT);
    }
    assertEquals(
        2L, count("SELECT count(*) n FROM taska.tenants WHERE name='fixture' AND version=1"));
    assertEquals(0L, count("SELECT count(*) n FROM taska.outbox_events"));
    assertEquals(0L, count("SELECT count(*) n FROM taska.idempotency_records"));
    assertEquals(0L, count("SELECT count(*) n FROM taska.tenant_rename_audit"));
  }

  static void rejects(DomainStatus status, Mono<?> work) {
    StepVerifier.create(work)
        .expectErrorSatisfies(
            e -> assertEquals(status, assertInstanceOf(DomainException.class, e).getStatus()))
        .verify(WAIT);
  }

  @AfterEach
  void clean() {
    var state =
        raw.sql(
                "SELECT current_user::text role,NULLIF(current_setting('app.tenant_id',true),'')"
                    + " tenant,NULLIF(current_setting('app.actor_id',true),'') actor,"
                    + " NULLIF(current_setting('app.tenant_list_actor_id',true),'') list_actor")
            .fetch()
            .one()
            .block(WAIT);
    assertEquals("taska_tenant_app", state.get("role"));
    assertNull(state.get("tenant"));
    assertNull(state.get("actor"));
    assertNull(state.get("list_actor"));
    assertEquals(
        0L,
        raw.sql("SELECT count(*) n FROM taska.tenant_memberships")
            .map((r, m) -> r.get("n", Long.class))
            .one()
            .block(WAIT));
  }

  @Test
  void paginatedMetadataIsStableTenantScopedAndExcludesRemoved() {
    var first = list(owner, 2, null).block(WAIT);
    assertEquals(
        List.of(OWNER.toString(), SHARED.toString()),
        first.getItemsList().stream().map(Membership::getUserId).toList());
    assertTrue(first.hasNextCursor());
    var second = list(owner, 2, first.getNextCursor()).block(WAIT);
    assertEquals(
        List.of(SUSPENDED.toString(), ADMIN.toString()),
        second.getItemsList().stream().map(Membership::getUserId).toList());
    assertFalse(second.hasNextCursor());
    assertEquals(first, list(owner, 2, null).block(WAIT));
    var all = new ArrayList<Membership>();
    all.addAll(first.getItemsList());
    all.addAll(second.getItemsList());
    assertEquals(4, all.stream().map(Membership::getId).distinct().count());
    for (var m : all) {
      assertEquals(A.toString(), m.getTenantId());
      assertTrue(m.getDisplayName().isEmpty());
      assertTrue(m.getEmail().isEmpty());
      assertFalse(m.hasAvatarPath());
    }
    assertTrue(first.getItems(0).getIsOwner());
    assertEquals("3", first.getItems(1).getVersion());
    assertEquals(Membership.StateValue.STATE_SUSPENDED, second.getItems(0).getState());
  }

  @Test
  void activeOrdinaryMemberCanReadButSuspendedRemovedAndStaleGenerationsCannot() {
    assertEquals(
        4, list(human(SHARED, A, "3", "member-session"), 0, null).block(WAIT).getItemsCount());
    for (var claims :
        List.of(
            human(SUSPENDED, A, "5", "s"),
            human(REMOVED, A, "7", "r"),
            human(SHARED, A, "2", "stale"),
            human(FOREIGN, A, "99", "foreign")))
      rejects(DomainStatus.NOT_FOUND, list(claims, 2, null));
    operator
        .sql("UPDATE taska.tenants SET lifecycle='AWAITING_PAYMENT' WHERE id=:id")
        .bind("id", A)
        .fetch()
        .rowsUpdated()
        .block(WAIT);
    var pending = assertThrows(DomainException.class, () -> list(owner, 2, null).block(WAIT));
    assertEquals(DomainStatus.FAILED_PRECONDITION, pending.getStatus());
    assertEquals("PAYMENT_PENDING", pending.getDetails().get("code"));
    assertEquals("PENDING_FIRST_PAYMENT", pending.getDetails().get("reason"));
    operator
        .sql("UPDATE taska.tenants SET lifecycle='PROVISIONING' WHERE id=:id")
        .bind("id", A)
        .then()
        .block(WAIT);
    var preparing = assertThrows(DomainException.class, () -> list(owner, 2, null).block(WAIT));
    assertEquals("INVALID_STATE", preparing.getDetails().get("code"));
  }

  @Test
  void publicCredentialScopeAndTenantChecksRejectBeforeDisclosure() {
    rejects(DomainStatus.UNAUTHENTICATED, service.list(listRequest(A, 2, null)));
    for (var kind :
        List.of(CREDENTIAL_KIND_WEB_GLOBAL, CREDENTIAL_KIND_ADMIN_PAT, CREDENTIAL_KIND_SERVICE))
      rejects(
          DomainStatus.PERMISSION_DENIED,
          list(owner.toBuilder().setCredentialKind(kind).build(), 2, null));
    rejects(DomainStatus.PERMISSION_DENIED, list(owner.toBuilder().clearScopes().build(), 2, null));
    rejects(
        DomainStatus.PERMISSION_DENIED,
        list(owner.toBuilder().clearMembershipGeneration().build(), 2, null));
    rejects(DomainStatus.PERMISSION_DENIED, as(owner, service.list(listRequest(B, 2, null))));
    rejects(
        DomainStatus.PERMISSION_DENIED,
        list(owner.toBuilder().setAction("renameTenant").build(), 2, null));
  }

  @Test
  void cursorBindsSessionActorTenantScopesGenerationAndPageSize() {
    String token = list(owner, 1, null).block(WAIT).getNextCursor();
    for (var changed :
        List.of(
            owner.toBuilder().setSessionId(UUID.randomUUID().toString()).build(),
            human(SHARED, A, "3", "other"),
            owner.toBuilder().setTenantId(B.toString()).build(),
            owner.toBuilder().addScopes("write").build(),
            owner.toBuilder().setActorGeneration("4").build(),
            owner.toBuilder().setGrantGeneration("2").build()))
      rejects(DomainStatus.INVALID_ARGUMENT, list(changed, 1, token));
    rejects(DomainStatus.INVALID_ARGUMENT, list(owner, 2, token));
    rejects(
        DomainStatus.INVALID_ARGUMENT,
        list(owner, 1, token.substring(0, token.length() - 2) + "xx"));
    rejects(DomainStatus.INVALID_ARGUMENT, list(owner, 1, "x".repeat(1025)));
    rejects(DomainStatus.INVALID_ARGUMENT, list(owner, 1, ""));
  }

  @Test
  void cursorExpiresAndDoesNotBecomeAuthorityAfterRevocationOrRejoin() {
    String token = list(owner, 1, null).block(WAIT).getNextCursor();
    time.set(NOW.plusSeconds(900));
    rejects(DomainStatus.INVALID_ARGUMENT, list(owner, 1, token));
    time.set(NOW);
    operator
        .sql(
            "UPDATE taska.tenant_memberships SET status='REMOVED',version=2 WHERE tenant_id=:t AND"
                + " user_id=:u")
        .bind("t", A)
        .bind("u", OWNER)
        .fetch()
        .rowsUpdated()
        .block(WAIT);
    rejects(DomainStatus.NOT_FOUND, list(owner, 1, token));
    operator
        .sql(
            "UPDATE taska.tenant_memberships SET status='ACTIVE',version=3 WHERE tenant_id=:t AND"
                + " user_id=:u")
        .bind("t", A)
        .bind("u", OWNER)
        .fetch()
        .rowsUpdated()
        .block(WAIT);
    rejects(DomainStatus.NOT_FOUND, list(owner, 1, token));
    var rejoined = owner.toBuilder().setMembershipGeneration("3").build();
    rejects(DomainStatus.INVALID_ARGUMENT, list(rejoined, 1, token));
    assertEquals(4, list(rejoined, 10, null).block(WAIT).getItemsCount());
  }

  @Test
  void emptyLateralPagePreservesHeaderAndStillChecksGeneration() {
    String token = list(owner, 1, null).block(WAIT).getNextCursor();
    // Deliberately keep the generation in this fixture to exercise an empty LATERAL result.
    // Real membership mutations must advance it; that case is checked below as well.
    operator
        .sql(
            "UPDATE taska.tenant_memberships SET status='REMOVED' WHERE tenant_id=:t AND"
                + " user_id<>:owner")
        .bind("t", A)
        .bind("owner", OWNER)
        .fetch()
        .rowsUpdated()
        .block(WAIT);
    var empty = list(owner, 1, token).block(WAIT);
    assertEquals(0, empty.getItemsCount());
    assertFalse(empty.hasNextCursor());
    operator
        .sql("UPDATE taska.tenants SET lifecycle='AWAITING_PAYMENT' WHERE id=:id")
        .bind("id", A)
        .then()
        .block(WAIT);
    var pending = assertThrows(DomainException.class, () -> list(owner, 1, token).block(WAIT));
    assertEquals("PAYMENT_PENDING", pending.getDetails().get("code"));
    assertEquals(
        Tenant.LifecycleValue.LIFECYCLE_AWAITING_PAYMENT,
        batch(A, OWNER).block(WAIT).getTenantLifecycle());
    operator
        .sql("UPDATE taska.tenants SET lifecycle='PROVISIONING' WHERE id=:id")
        .bind("id", A)
        .then()
        .block(WAIT);
    assertEquals(
        "INVALID_STATE",
        assertThrows(DomainException.class, () -> list(owner, 1, token).block(WAIT))
            .getDetails()
            .get("code"));
    operator
        .sql("UPDATE taska.tenants SET lifecycle='ACTIVE' WHERE id=:id")
        .bind("id", A)
        .then()
        .block(WAIT);

    operator
        .sql("UPDATE taska.tenants SET membership_version=11 WHERE id=:t")
        .bind("t", A)
        .fetch()
        .rowsUpdated()
        .block(WAIT);
    rejects(DomainStatus.INVALID_ARGUMENT, list(owner, 1, token));
  }

  @Test
  void aggregateGenerationInvalidatesOldPageAndBoundsAreEnforced() {
    String token = list(owner, 1, null).block(WAIT).getNextCursor();
    operator
        .sql("UPDATE taska.tenants SET membership_version=11 WHERE id=:t")
        .bind("t", A)
        .fetch()
        .rowsUpdated()
        .block(WAIT);
    rejects(DomainStatus.INVALID_ARGUMENT, list(owner, 1, token));
    assertEquals(4, list(owner, 100, null).block(WAIT).getItemsCount());
    rejects(DomainStatus.INVALID_ARGUMENT, list(owner, 101, null));
    rejects(DomainStatus.INVALID_ARGUMENT, list(owner, -1, null));
  }

  @Test
  void batchedChecksReturnAllCurrentStatesAndOnlyRequestedSubjects() {
    var result = batch(A, REMOVED, SHARED, SUSPENDED, FOREIGN).block(WAIT);
    assertEquals("10", result.getTenantMembershipVersion());
    assertEquals(Tenant.LifecycleValue.LIFECYCLE_ACTIVE, result.getTenantLifecycle());
    assertEquals(
        List.of(REMOVED.toString(), SHARED.toString(), SUSPENDED.toString(), FOREIGN.toString()),
        result.getItemsList().stream().map(MembershipValidation::getUserId).toList());
    assertEquals(
        Membership.StateValue.STATE_REMOVED, result.getItems(0).getMembership().getState());
    assertEquals("7", result.getItems(0).getMembership().getVersion());
    assertEquals(Membership.StateValue.STATE_ACTIVE, result.getItems(1).getMembership().getState());
    assertEquals(
        Membership.StateValue.STATE_SUSPENDED, result.getItems(2).getMembership().getState());
    assertFalse(result.getItems(3).getFound());
    assertFalse(result.getItems(3).hasMembership());
    for (var item : result.getItemsList())
      if (item.getFound()) {
        assertEquals(A.toString(), item.getMembership().getTenantId());
        assertEquals("10", item.getMembership().getTenantMembershipVersion());
      }
  }

  @Test
  void companyNameIsReturnedOnlyToTheBoundNotificationService() {
    var request = BatchValidateMembershipsRpcRequest.newBuilder()
        .setTenantId(A.toString()).addUserIds(OWNER.toString()).build();
    var auth = backend(A, "batchValidateMemberships");
    var notification = auth.toBuilder().setIssuerService("notification-service")
        .setServiceIdentity("notification-service").build();
    assertEquals("fixture", as(notification, service.batch(request)).block(WAIT).getTenantName());
    assertFalse(as(auth, service.batch(request)).block(WAIT).hasTenantName());
    rejects(DomainStatus.PERMISSION_DENIED, as(notification.toBuilder().setTenantId(B.toString()).build(),
        service.batch(request)));
  }

  @Test
  void sameIdentityHasIndependentMembershipAndVersionInEachTenant() {
    var a = get(A, SHARED).block(WAIT);
    var b = get(B, SHARED).block(WAIT);
    assertEquals(Membership.StateValue.STATE_ACTIVE, a.getState());
    assertEquals("3", a.getVersion());
    assertEquals(Membership.StateValue.STATE_SUSPENDED, b.getState());
    assertEquals("19", b.getVersion());
    assertEquals("20", b.getTenantMembershipVersion());
    var aId =
        list(owner, 50, null).block(WAIT).getItemsList().stream()
            .filter(m -> m.getUserId().equals(SHARED.toString()))
            .findFirst()
            .orElseThrow()
            .getId();
    var bId =
        list(human(OWNER_B, B, "2", "owner-b"), 50, null).block(WAIT).getItemsList().stream()
            .filter(m -> m.getUserId().equals(SHARED.toString()))
            .findFirst()
            .orElseThrow()
            .getId();
    assertNotEquals(aId, bId);
    rejects(DomainStatus.NOT_FOUND, get(A, FOREIGN));
    assertEquals("99", get(B, FOREIGN).block(WAIT).getVersion());
  }

  @Test
  void backendRequiresServiceAllowlistReadPurposeAndExactTenant() {
    var req =
        BatchValidateMembershipsRpcRequest.newBuilder()
            .setTenantId(A.toString())
            .addUserIds(SHARED.toString())
            .build();
    for (var c :
        List.of(
            owner.toBuilder()
                .setAction("batchValidateMemberships")
                .addScopes("memberships:read")
                .build(),
            backend(A, "batchValidateMemberships").toBuilder()
                .setIssuerService("untrusted")
                .build(),
            backend(A, "batchValidateMemberships").toBuilder().clearScopes().build(),
            backend(B, "batchValidateMemberships"),
            backend(A, "getMembership")))
      rejects(DomainStatus.PERMISSION_DENIED, as(c, service.batch(req)));
    rejects(DomainStatus.UNAUTHENTICATED, service.batch(req));
  }

  @Test
  void batchRejectsMalformedDuplicateAndUnboundedInputs() {
    rejects(DomainStatus.INVALID_ARGUMENT, batch(A));
    rejects(DomainStatus.INVALID_ARGUMENT, batch(A, OWNER, OWNER));
    var many =
        java.util.stream.IntStream.range(0, 101).mapToObj(i -> id(i + 1000)).toArray(UUID[]::new);
    rejects(DomainStatus.INVALID_ARGUMENT, batch(A, many));
    var bad =
        BatchValidateMembershipsRpcRequest.newBuilder()
            .setTenantId(A.toString())
            .addUserIds("bad")
            .build();
    rejects(
        DomainStatus.INVALID_ARGUMENT,
        as(backend(A, "batchValidateMemberships"), service.batch(bad)));
    assertEquals(100, batch(A, Arrays.copyOf(many, 100)).block(WAIT).getItemsCount());
  }

  @Test
  void readsAreFreshAndCannotMutateMembershipOrEmitEvents() {
    var before =
        operator
            .sql(
                "SELECT tenant_id,user_id,role,status,version,joined_at FROM"
                    + " taska.tenant_memberships ORDER BY tenant_id,user_id")
            .fetch()
            .all()
            .collectList()
            .block(WAIT);
    for (int i = 0; i < 3; i++) {
      get(A, SHARED).block(WAIT);
      batch(A, SHARED, REMOVED).block(WAIT);
      list(owner, 50, null).block(WAIT);
    }
    assertEquals(
        before,
        operator
            .sql(
                "SELECT tenant_id,user_id,role,status,version,joined_at FROM"
                    + " taska.tenant_memberships ORDER BY tenant_id,user_id")
            .fetch()
            .all()
            .collectList()
            .block(WAIT));
    assertEquals(
        0L,
        operator
            .sql("SELECT count(*) n FROM taska.outbox_events")
            .map((r, m) -> r.get("n", Long.class))
            .one()
            .block(WAIT));
    operator
        .sql(
            "UPDATE taska.tenant_memberships SET status='REMOVED',version=4 WHERE tenant_id=:t AND"
                + " user_id=:u")
        .bind("t", A)
        .bind("u", SHARED)
        .fetch()
        .rowsUpdated()
        .block(WAIT);
    assertEquals("4", get(A, SHARED).block(WAIT).getVersion());
    assertEquals(Membership.StateValue.STATE_REMOVED, get(A, SHARED).block(WAIT).getState());
  }

  @Test
  void missingDeletedTenantAndMissingCursorPolicyFailClosed() {
    rejects(DomainStatus.NOT_FOUND, get(id(9999), SHARED));
    operator
        .sql("UPDATE taska.tenants SET lifecycle='DELETED' WHERE id=:t")
        .bind("t", A)
        .fetch()
        .rowsUpdated()
        .block(WAIT);
    rejects(DomainStatus.NOT_FOUND, batch(A, OWNER));
    var disabled =
        new TenantMembershipService(
            transactions, new MembershipCursor("", clock), Set.of("auth-service"));
    rejects(DomainStatus.UNAVAILABLE, as(owner, disabled.list(listRequest(A, 1, null))));
    assertThrows(IllegalArgumentException.class, () -> new MembershipCursor("bad", clock));
    assertThrows(
        IllegalArgumentException.class,
        () -> new TenantMembershipService(transactions, cursor, Set.of("*")));
  }

  @Test
  void equalJoinTimesHaveStableUuidTieBreakAcrossPages() {
    operator
        .sql("UPDATE taska.tenant_memberships SET joined_at=:at WHERE tenant_id=:t")
        .bind("at", NOW.atOffset(ZoneOffset.UTC))
        .bind("t", A)
        .fetch()
        .rowsUpdated()
        .block(WAIT);
    var seen = new ArrayList<String>();
    String token = null;
    do {
      var page = list(owner, 1, token).block(WAIT);
      assertEquals(1, page.getItemsCount());
      seen.add(page.getItems(0).getUserId());
      token = page.hasNextCursor() ? page.getNextCursor() : null;
    } while (token != null);
    assertEquals(
        List.of(OWNER.toString(), SHARED.toString(), SUSPENDED.toString(), ADMIN.toString()), seen);
  }

  @Test
  void personalCredentialsKeepMemberReadScopeAndIndependentCursorBinding() {
    String token = list(owner, 1, null).block(WAIT).getNextCursor();
    for (var kind : List.of(CREDENTIAL_KIND_USER_PAT, CREDENTIAL_KIND_USER_OAUTH)) {
      var claims =
          owner.toBuilder()
              .setCredentialKind(kind)
              .clearSessionId()
              .setCredentialId(UUID.randomUUID().toString())
              .build();
      assertEquals(4, list(claims, 10, null).block(WAIT).getItemsCount());
      rejects(DomainStatus.INVALID_ARGUMENT, list(claims, 1, token));
    }
  }

  @Test
  void versionAndAggregateGenerationShareOneSnapshotDuringConcurrentUpdates() {
    operator
        .sql("UPDATE taska.tenant_memberships SET version=10 WHERE tenant_id=:t AND user_id=:u")
        .bind("t", A)
        .bind("u", SHARED)
        .fetch()
        .rowsUpdated()
        .block(WAIT);
    var tx = TransactionalOperator.create(new R2dbcTransactionManager(operatorFactory));
    var writes =
        Flux.range(11, 20)
            .concatMap(
                version ->
                    tx.transactional(
                        operator
                            .sql(
                                "UPDATE taska.tenant_memberships SET version=:v WHERE tenant_id=:t"
                                    + " AND user_id=:u")
                            .bind("v", (long) version)
                            .bind("t", A)
                            .bind("u", SHARED)
                            .fetch()
                            .rowsUpdated()
                            .then(Mono.delay(Duration.ofMillis(2)))
                            .then(
                                operator
                                    .sql(
                                        "UPDATE taska.tenants SET membership_version=:v WHERE"
                                            + " id=:t")
                                    .bind("v", (long) version)
                                    .bind("t", A)
                                    .fetch()
                                    .rowsUpdated())))
            .then();
    var reads =
        Flux.range(0, 60)
            .concatMap(
                i ->
                    batch(A, SHARED)
                        .doOnNext(
                            result ->
                                assertEquals(
                                    result.getTenantMembershipVersion(),
                                    result.getItems(0).getMembership().getVersion())))
            .then();
    Mono.when(writes, reads).block(WAIT);
    assertEquals("30", get(A, SHARED).block(WAIT).getVersion());
  }

  RequestContext wire(TrustedTenantContext claims) {
    Instant now = Instant.now();
    return RequestContext.newBuilder()
        .setHeader(
            ru.taska.api.common.v1.Header.newBuilder().setRequestId(UUID.randomUUID().toString()))
        .setContext(
            claims.toBuilder()
                .setIssuedAt(now.toString())
                .setExpiresAt(now.plusSeconds(30).toString())
                .setAssertionId(UUID.randomUUID().toString())
                .setContextVersion(1))
        .build();
  }

  @Test
  void realMtlsBindsNewMethodsToPoliciesAndReadsFreshDatabaseState(
      @org.junit.jupiter.api.io.TempDir java.nio.file.Path certs) throws Exception {
    TenantRegistryIntegrationTest.openssl(
        certs,
        "req",
        "-x509",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-keyout",
        "ca.key",
        "-out",
        "ca.crt",
        "-days",
        "1",
        "-subj",
        "/CN=membership-test-ca");
    for (String name : List.of("api-gateway", "auth-service", "tenant-service")) {
      TenantRegistryIntegrationTest.openssl(
          certs,
          "req",
          "-newkey",
          "rsa:2048",
          "-nodes",
          "-keyout",
          name + ".key",
          "-out",
          name + ".csr",
          "-subj",
          "/CN=localhost");
      java.nio.file.Files.writeString(
          certs.resolve(name + ".ext"),
          "subjectAltName=DNS:localhost,URI:spiffe://taska/test/"
              + name
              + "\nextendedKeyUsage=serverAuth,clientAuth\n");
      TenantRegistryIntegrationTest.openssl(
          certs,
          "x509",
          "-req",
          "-in",
          name + ".csr",
          "-CA",
          "ca.crt",
          "-CAkey",
          "ca.key",
          "-CAcreateserial",
          "-out",
          name + ".crt",
          "-days",
          "1",
          "-extfile",
          name + ".ext");
    }
    var pairs =
        Map.of(
            "api-gateway",
            java.security.KeyPairGenerator.getInstance("Ed25519").generateKeyPair(),
            "auth-service",
            java.security.KeyPairGenerator.getInstance("Ed25519").generateKeyPair());
    var keys =
        new RpcContextSecurity.Keys() {
          public RpcContextSecurity.SigningKey signingKey(String issuer) {
            return new RpcContextSecurity.SigningKey("test", pairs.get(issuer).getPrivate());
          }

          public java.security.PublicKey verificationKey(String issuer, String kid) {
            return pairs.containsKey(issuer) && kid.equals("test")
                ? pairs.get(issuer).getPublic()
                : null;
          }
        };
    var allowed = new java.util.concurrent.atomic.AtomicBoolean(true);
    RpcContextSecurity.Authority authority = (context, rpc, policy) -> Mono.just(allowed.get());
    RpcContextSecurity.ReplayGuard replay = (issuer, jti, until) -> Mono.just(true);
    var recipient =
        new RpcContextSecurity("tenant-service", Clock.systemUTC(), keys, replay, authority);
    var factory = new org.springframework.beans.factory.support.DefaultListableBeanFactory();
    factory.registerSingleton("security", recipient);
    var interceptor =
        new TenantConfiguration()
            .registrySecurity(factory.getBeanProvider(RpcContextSecurity.class), "test");
    var ssl =
        io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts.forServer(
                certs.resolve("tenant-service.crt").toFile(),
                certs.resolve("tenant-service.key").toFile())
            .trustManager(certs.resolve("ca.crt").toFile())
            .clientAuth(io.grpc.netty.shaded.io.netty.handler.ssl.ClientAuth.REQUIRE)
            .build();
    var quotaStore =
        new SeatQuotaStore(
            transactions,
            (actor, command) ->
                Mono.error(new DomainException(DomainStatus.UNAVAILABLE, "purpose not configured")),
            (tenant, minimum) -> {
              return commercialTerms(tenant, minimum);
            },
            clock,
            t ->
                Mono.just(
                    ru.taska.api.b2b.v1.TenantTaskQuotaSummary.newBuilder()
                        .setTenantId(t.toString())
                        .setMaximumCreated("0")
                        .setVersion("1")
                        .setEntitlementVersion("1")
                        .build()),
            t ->
                Mono.just(
                    ru.taska.api.b2b.v1.QuotaUsage.newBuilder()
                        .setKind(ru.taska.api.b2b.v1.QuotaUsage.KindValue.KIND_PROJECT)
                        .setUsed("0")
                        .setReserved("0")
                        .setVersion("1")
                        .build()),
            t ->
                Mono.just(
                    QuotaUsage.newBuilder()
                        .setKind(QuotaUsage.KindValue.KIND_STORAGE_BYTES)
                        .setUsed("0")
                        .setReserved("0")
                        .setVersion("1")
                        .build()));
    var tenantRegistry =
        new TenantRegistryService(
            transactions,
            null,
            null,
            clock,
            db -> Mono.just(Duration.ofDays(30)),
            new TenantListService(
                raw, TransactionalOperator.create(new R2dbcTransactionManager(pool)), cursor),
            this::commercialTerms);
    var server =
        io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder.forAddress(
                new java.net.InetSocketAddress("127.0.0.1", 0))
            .sslContext(ssl)
            .addService(
                io.grpc.ServerInterceptors.intercept(
                    new TenantGrpcService(
                        tenantRegistry,
                        service,
                        quotaStore,
                        mutations),
                    interceptor))
            .addService(
                io.grpc.ServerInterceptors.intercept(
                    new MembershipGrpcService(service), interceptor))
            .build()
            .start();
    var channels = new ArrayList<io.grpc.ManagedChannel>();
    try {
      for (String issuer : List.of("api-gateway", "auth-service")) {
        var channel =
            io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder.forAddress(
                    "localhost", server.getPort())
                .sslContext(
                    io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts.forClient()
                        .trustManager(certs.resolve("ca.crt").toFile())
                        .keyManager(
                            certs.resolve(issuer + ".crt").toFile(),
                            certs.resolve(issuer + ".key").toFile())
                        .build())
                .build();
        channels.add(channel);
        var sender = new RpcContextSecurity(issuer, Clock.systemUTC(), keys, replay, authority);
        var policy = new RpcContextSecurity.Policy(true, false);
        if (issuer.equals("api-gateway")) {
          var request = listRequest(A, 1, null).toBuilder().setContext(wire(owner)).build();
          String rpc = TenantServiceGrpc.getListTenantMembersMethod().getFullMethodName();
          var plain =
              TenantServiceGrpc.newBlockingStub(channel)
                  .withDeadlineAfter(10, java.util.concurrent.TimeUnit.SECONDS);
          assertEquals(
              io.grpc.Status.Code.UNAUTHENTICATED,
              assertThrows(
                      io.grpc.StatusRuntimeException.class, () -> plain.listTenantMembers(request))
                  .getStatus()
                  .getCode());
          var signed =
              plain.withInterceptors(
                  io.grpc.stub.MetadataUtils.newAttachHeadersInterceptor(
                      TenantRegistryIntegrationTest.signed(sender, request, policy, rpc)));
          assertEquals(
              io.grpc.Status.Code.UNAUTHENTICATED,
              assertThrows(
                      io.grpc.StatusRuntimeException.class,
                      () ->
                          signed.listTenantMembers(
                              request.toBuilder().setTenantId(B.toString()).build()))
                  .getStatus()
                  .getCode());
          var first = signed.listTenantMembers(request);
          assertEquals(OWNER.toString(), first.getItems(0).getUserId());
          var next =
              listRequest(A, 1, first.getNextCursor()).toBuilder().setContext(wire(owner)).build();
          assertEquals(
              SHARED.toString(),
              plain
                  .withInterceptors(
                      io.grpc.stub.MetadataUtils.newAttachHeadersInterceptor(
                          TenantRegistryIntegrationTest.signed(sender, next, policy, rpc)))
                  .listTenantMembers(next)
                  .getItems(0)
                  .getUserId());
          var globalClaims = globalList(OWNER, id(880).toString());
          var tenantListRequest =
              ListTenantsRpcRequest.newBuilder()
                  .setContext(wire(globalClaims))
                  .setPage(PageRequest.newBuilder().setLimit(10))
                  .build();
          String tenantListRpc = TenantServiceGrpc.getListTenantsMethod().getFullMethodName();
          var tenantListPolicy = new RpcContextSecurity.Policy(false, false);
          assertEquals(
              io.grpc.Status.Code.UNAUTHENTICATED,
              assertThrows(
                      io.grpc.StatusRuntimeException.class,
                      () -> plain.listTenants(tenantListRequest))
                  .getStatus()
                  .getCode());
          var signedTenantList =
              plain.withInterceptors(
                  io.grpc.stub.MetadataUtils.newAttachHeadersInterceptor(
                      TenantRegistryIntegrationTest.signed(
                          sender, tenantListRequest, tenantListPolicy, tenantListRpc)));
          var listed = signedTenantList.listTenants(tenantListRequest);
          assertEquals(List.of(A.toString()), listed.getItemsList().stream().map(Tenant::getId).toList());
          assertEquals(
              io.grpc.Status.Code.UNAUTHENTICATED,
              assertThrows(
                      io.grpc.StatusRuntimeException.class,
                      () ->
                          signedTenantList.listTenants(
                              tenantListRequest.toBuilder()
                                  .setPage(PageRequest.newBuilder().setLimit(101))
                                  .build()))
                  .getStatus()
                  .getCode());
          var rename =
              renameRequest(A, "Renamed over mTLS", "1", UUID.randomUUID().toString()).toBuilder()
                  .setContext(wire(writer(OWNER, A, "1", "renameTenant")))
                  .build();
          String renameRpc = TenantServiceGrpc.getRenameTenantMethod().getFullMethodName();
          var renamePolicy = new RpcContextSecurity.Policy(true, true);
          assertEquals(
              io.grpc.Status.Code.UNAUTHENTICATED,
              assertThrows(io.grpc.StatusRuntimeException.class, () -> plain.renameTenant(rename))
                  .getStatus()
                  .getCode());
          var renameStub =
              plain.withInterceptors(
                  io.grpc.stub.MetadataUtils.newAttachHeadersInterceptor(
                      TenantRegistryIntegrationTest.signed(
                          sender, rename, renamePolicy, renameRpc)));
          assertEquals("Renamed over mTLS", renameStub.renameTenant(rename).getName());
          assertEquals(
              io.grpc.Status.Code.UNAUTHENTICATED,
              assertThrows(
                      io.grpc.StatusRuntimeException.class,
                      () ->
                          renameStub.renameTenant(
                              rename.toBuilder()
                                  .setPayload(
                                      ru.taska.api.b2b.v1.RenameTenantRequest.newBuilder()
                                          .setName("Tampered"))
                                  .build()))
                  .getStatus()
                  .getCode());
          var change =
              SetTenantMemberRoleRpcRequest.newBuilder()
                  .setTenantId(A.toString())
                  .setUserId(ADMIN.toString())
                  .setPayload(
                      ChangeMemberRoleRequest.newBuilder()
                          .setRole(ChangeMemberRoleRequest.RoleValue.ROLE_MEMBER))
                  .setMutation(
                      MutationOptions.newBuilder()
                          .setIdempotencyKey(UUID.randomUUID().toString())
                          .setExpectedVersion("11"))
                  .setContext(wire(writer(OWNER, A, "1", "setTenantMemberRole")))
                  .build();
          String changeRpc = TenantServiceGrpc.getSetTenantMemberRoleMethod().getFullMethodName();
          var signedChange =
              plain.withInterceptors(
                  io.grpc.stub.MetadataUtils.newAttachHeadersInterceptor(
                      TenantRegistryIntegrationTest.signed(sender, change, policy, changeRpc)));
          assertEquals(
              io.grpc.Status.Code.UNAUTHENTICATED,
              assertThrows(
                      io.grpc.StatusRuntimeException.class,
                      () ->
                          signedChange.setTenantMemberRole(
                              change.toBuilder().setUserId(SHARED.toString()).build()))
                  .getStatus()
                  .getCode());
          assertEquals(
              Membership.RoleValue.ROLE_MEMBER, signedChange.setTenantMemberRole(change).getRole());
          var suspend =
              SetTenantMemberStateRpcRequest.newBuilder()
                  .setTenantId(A.toString())
                  .setUserId(ADMIN.toString())
                  .setPayload(
                      ChangeMemberStateRequest.newBuilder()
                          .setState(ChangeMemberStateRequest.StateValue.STATE_SUSPENDED))
                  .setMutation(
                      MutationOptions.newBuilder()
                          .setIdempotencyKey(UUID.randomUUID().toString())
                          .setExpectedVersion("12"))
                  .setContext(wire(writer(OWNER, A, "1", "setTenantMemberState")))
                  .build();
          var suspendStub =
              plain.withInterceptors(
                  io.grpc.stub.MetadataUtils.newAttachHeadersInterceptor(
                      TenantRegistryIntegrationTest.signed(
                          sender,
                          suspend,
                          policy,
                          TenantServiceGrpc.getSetTenantMemberStateMethod().getFullMethodName())));
          assertEquals(
              Membership.StateValue.STATE_SUSPENDED,
              suspendStub.setTenantMemberState(suspend).getState());
          var reactivate =
              suspend.toBuilder()
                  .setPayload(
                      ChangeMemberStateRequest.newBuilder()
                          .setState(ChangeMemberStateRequest.StateValue.STATE_ACTIVE))
                  .setMutation(
                      MutationOptions.newBuilder()
                          .setIdempotencyKey(UUID.randomUUID().toString())
                          .setExpectedVersion("13"))
                  .build();
          var reactivateStub =
              plain.withInterceptors(
                  io.grpc.stub.MetadataUtils.newAttachHeadersInterceptor(
                      TenantRegistryIntegrationTest.signed(
                          sender,
                          reactivate,
                          policy,
                          TenantServiceGrpc.getSetTenantMemberStateMethod().getFullMethodName())));
          assertEquals(
              Membership.RoleValue.ROLE_MEMBER,
              reactivateStub.setTenantMemberState(reactivate).getRole());
          var remove =
              RemoveTenantMemberRpcRequest.newBuilder()
                  .setTenantId(A.toString())
                  .setUserId(SUSPENDED.toString())
                  .setMutation(
                      MutationOptions.newBuilder()
                          .setIdempotencyKey(UUID.randomUUID().toString())
                          .setExpectedVersion("5"))
                  .setContext(wire(writer(OWNER, A, "1", "removeTenantMember")))
                  .build();
          var removeStub =
              plain.withInterceptors(
                  io.grpc.stub.MetadataUtils.newAttachHeadersInterceptor(
                      TenantRegistryIntegrationTest.signed(
                          sender,
                          remove,
                          policy,
                          TenantServiceGrpc.getRemoveTenantMemberMethod().getFullMethodName())));
          assertEquals(
              Operation.StateValue.STATE_SUCCEEDED,
              removeStub.removeTenantMember(remove).getState());
          var quotaRequest =
              GetTenantQuotasRpcRequest.newBuilder()
                  .setTenantId(A.toString())
                  .setContext(wire(owner.toBuilder().setAction("getTenantQuotas").build()))
                  .build();
          String quotaRpc = TenantServiceGrpc.getGetTenantQuotasMethod().getFullMethodName();
          assertEquals(
              io.grpc.Status.Code.UNAUTHENTICATED,
              assertThrows(
                      io.grpc.StatusRuntimeException.class,
                      () -> plain.getTenantQuotas(quotaRequest))
                  .getStatus()
                  .getCode());
          var quotaStub =
              plain.withInterceptors(
                  io.grpc.stub.MetadataUtils.newAttachHeadersInterceptor(
                      TenantRegistryIntegrationTest.signed(
                          sender, quotaRequest, policy, quotaRpc)));
          assertEquals("3", quotaStub.getTenantQuotas(quotaRequest).getQuotas(0).getUsed());
          var leaveRequest =
              LeaveTenantRpcRequest.newBuilder()
                  .setTenantId(A.toString())
                  .setContext(wire(writer(SHARED, A, "3", "leaveTenant")))
                  .setPayload(ConfirmedAction.newBuilder().setConfirmed(true))
                  .setMutation(
                      MutationOptions.newBuilder().setIdempotencyKey(UUID.randomUUID().toString()))
                  .build();
          var leaveStub =
              plain.withInterceptors(
                  io.grpc.stub.MetadataUtils.newAttachHeadersInterceptor(
                      TenantRegistryIntegrationTest.signed(
                          sender,
                          leaveRequest,
                          policy,
                          TenantServiceGrpc.getLeaveTenantMethod().getFullMethodName())));
          var receipt = leaveStub.leaveTenant(leaveRequest);
          assertEquals(receipt, leaveStub.leaveTenant(leaveRequest));
          assertEquals("2", quotaStub.getTenantQuotas(quotaRequest).getQuotas(0).getUsed());
          operator
              .sql(
                  "UPDATE taska.tenant_memberships SET status='SUSPENDED' WHERE tenant_id=:t AND"
                      + " user_id=:u")
              .bind("t", A)
              .bind("u", OWNER)
              .fetch()
              .rowsUpdated()
              .block(WAIT);
          assertEquals(
              io.grpc.Status.Code.PERMISSION_DENIED,
              assertThrows(
                      io.grpc.StatusRuntimeException.class,
                      () -> quotaStub.getTenantQuotas(quotaRequest))
                  .getStatus()
                  .getCode());

        } else {
          var request =
              GetMembershipRpcRequest.newBuilder()
                  .setTenantId(A.toString())
                  .setUserId(SHARED.toString())
                  .setContext(wire(backend(A, "getMembership")))
                  .build();
          String rpc = TenantMembershipServiceGrpc.getGetMembershipMethod().getFullMethodName();
          var stub =
              TenantMembershipServiceGrpc.newBlockingStub(channel)
                  .withDeadlineAfter(10, java.util.concurrent.TimeUnit.SECONDS)
                  .withInterceptors(
                      io.grpc.stub.MetadataUtils.newAttachHeadersInterceptor(
                          TenantRegistryIntegrationTest.signed(sender, request, policy, rpc)));
          assertEquals("4", stub.getMembership(request).getVersion());
          assertEquals(Membership.StateValue.STATE_REMOVED, stub.getMembership(request).getState());
          operator
              .sql(
                  "UPDATE taska.tenant_memberships SET status='SUSPENDED',version=5 WHERE"
                      + " tenant_id=:t AND user_id=:u")
              .bind("t", A)
              .bind("u", SHARED)
              .fetch()
              .rowsUpdated()
              .block(WAIT);
          assertEquals("5", stub.getMembership(request).getVersion());
          assertEquals(
              Membership.StateValue.STATE_SUSPENDED, stub.getMembership(request).getState());
          var batch =
              BatchValidateMembershipsRpcRequest.newBuilder()
                  .setTenantId(A.toString())
                  .addUserIds(FOREIGN.toString())
                  .addUserIds(SHARED.toString())
                  .setContext(wire(backend(A, "batchValidateMemberships")))
                  .build();
          String batchRpc =
              TenantMembershipServiceGrpc.getBatchValidateMembershipsMethod().getFullMethodName();
          var result =
              TenantMembershipServiceGrpc.newBlockingStub(channel)
                  .withDeadlineAfter(10, java.util.concurrent.TimeUnit.SECONDS)
                  .withInterceptors(
                      io.grpc.stub.MetadataUtils.newAttachHeadersInterceptor(
                          TenantRegistryIntegrationTest.signed(sender, batch, policy, batchRpc)))
                  .batchValidateMemberships(batch);
          assertFalse(result.getItems(0).getFound());
          assertEquals("5", result.getItems(1).getMembership().getVersion());
          allowed.set(false);
          assertEquals(
              io.grpc.Status.Code.PERMISSION_DENIED,
              assertThrows(io.grpc.StatusRuntimeException.class, () -> stub.getMembership(request))
                  .getStatus()
                  .getCode());
        }
      }
    } finally {
      for (var channel : channels)
        channel.shutdownNow().awaitTermination(10, java.util.concurrent.TimeUnit.SECONDS);
      server.shutdownNow().awaitTermination(10, java.util.concurrent.TimeUnit.SECONDS);
    }
  }

  @Test
  void membershipReadIndexSupportsNaturalKeysetPlanOnPopulatedTable() {
    operator
        .sql(
            "INSERT INTO taska.tenant_memberships(tenant_id,user_id,role,status,version,joined_at)"
                + " SELECT"
                + " :tenant,md5('member-fixture-'||n)::uuid,'MEMBER','ACTIVE',1,:created+n*interval"
                + " '1 second' FROM generate_series(100,8099) n")
        .bind("tenant", A)
        .bind("created", NOW.atOffset(ZoneOffset.UTC))
        .fetch()
        .rowsUpdated()
        .block(WAIT);
    operator.sql("ANALYZE taska.tenant_memberships").fetch().rowsUpdated().block(WAIT);
    String plan =
        as(
                owner,
                transactions.execute(
                    db ->
                        db.sql(
                                "EXPLAIN (FORMAT JSON) SELECT user_id,role,status,version,joined_at"
                                    + " FROM taska.tenant_memberships WHERE tenant_id=:tenant AND"
                                    + " status IN ('ACTIVE','SUSPENDED') ORDER BY joined_at,user_id"
                                    + " LIMIT 2")
                            .bind("tenant", A)
                            .map(
                                (row, metadata) ->
                                    row.get(0, io.r2dbc.postgresql.codec.Json.class).asString())
                            .one()))
            .block(WAIT);
    assertTrue(plan.contains("tenant_memberships_page_idx"), plan);
    assertEquals(50, list(owner, 0, null).block(WAIT).getItemsCount());
  }

  @Test
  void sharedCursorKeyWorksAcrossReplicaClockSkew() {
    String encoded = cursor.encode("scope", 10, NOW, OWNER);
    var peer = new MembershipCursor(KEY, Clock.fixed(NOW.minusSeconds(2), ZoneOffset.UTC));
    assertEquals(new MembershipCursor.Position(10, NOW, OWNER), peer.decode(encoded, "scope"));
  }

  Mono<tools.jackson.databind.JsonNode> deletionPrerequisites(UUID user, UUID operation) {
    var work =
        raw.sql("SELECT set_config('app.account_deletion_actor',:u,true)")
            .bind("u", user.toString())
            .fetch()
            .one()
            .then(
                Mono.defer(
                    () -> {
                      var q =
                          raw.sql(
                                  "SELECT taska."
                                      + (operation == null
                                          ? "account_deletion_prerequisites(:u)"
                                          : "close_account_admission(:u,:o)")
                                      + "::text AS result")
                              .bind("u", user);
                      if (operation != null) q = q.bind("o", operation);
                      return q.map(
                              (r, m) ->
                                  tools.jackson.databind.json.JsonMapper.builder()
                                      .build()
                                      .readTree(r.get("result", String.class)))
                          .one();
                    }));
    return TransactionalOperator.create(new R2dbcTransactionManager(pool)).transactional(work);
  }

  void offboardingSql(String sql) {
    operator.sql(sql).fetch().rowsUpdated().block(WAIT);
  }

  @Test
  void deletingOwnerMustWaitBeforeClosingAdmission() {
    offboardingSql("UPDATE taska.tenants SET lifecycle='DELETING' WHERE id='" + A + "'");
    var operation = UUID.randomUUID();
    var refusal = deletionPrerequisites(OWNER, operation).block(WAIT);
    assertFalse(refusal.path("allowed").asBoolean());
    assertEquals("OWNER_MEMBERSHIP_PROTECTED", refusal.path("reason").asString());
    assertEquals("WAIT_FOR_DELETION",
        refusal.path("ownedTenants").get(0).path("resolutions").get(0).asString());
    assertFalse(refusal.has("offboardingFence"));
    assertEquals(0L, operator.sql("SELECT count(*) AS n FROM taska.account_offboarding WHERE operation_id=:op")
        .bind("op", operation).map((r, m) -> r.get("n", Long.class)).one().block(WAIT));
  }

  @Test
  void accountDeletionLifecycleOwnerPrecedenceAndEmptyUniverse() {
    for (String lifecycle :
        List.of(
            "PROVISIONING",
            "AWAITING_PAYMENT",
            "ACTIVE",
            "AUTO_CLOSED",
            "DELETING",
            "OWNER_CANCELLED",
            "DELETED")) {
      UUID subject = UUID.randomUUID();
      seedTenant(UUID.randomUUID(), subject, lifecycle, null, 3, "FREE");
      var p = deletionPrerequisites(subject, null).block(WAIT);
      boolean terminal = Set.of("OWNER_CANCELLED", "DELETED").contains(lifecycle);
      assertEquals(terminal, p.path("allowed").asBoolean());
      assertEquals(terminal ? "0" : "1", p.path("ownedTenantCount").asString());
      if (!terminal) assertEquals("OWNER_MEMBERSHIP_PROTECTED", p.path("reason").asString());
      assertFalse(p.has("policyReady"), "Root must not claim global delivery readiness");
      if (Set.of("PROVISIONING", "AWAITING_PAYMENT", "AUTO_CLOSED").contains(lifecycle))
        assertEquals(0, p.path("ownedTenants").get(0).path("resolutions").size());
    }
    var empty = deletionPrerequisites(UUID.randomUUID(), null).block(WAIT);
    assertTrue(empty.path("allowed").asBoolean());
    assertEquals("0", empty.path("lastAdminTenantCount").asString());
    assertFalse(empty.path("hasMore").asBoolean());
  }

  @Test
  void paidCancellationResolutionRequiresPendingCreationWithoutPayment() {
    UUID subject = UUID.randomUUID(), company = UUID.randomUUID();
    offboardingSql(
        "WITH inserted AS (INSERT INTO"
            + " taska.tenants(id,name,owner_id,lifecycle,creation_kind,plan_version_id,creation_actor_id,creation_request_hash,creation_operation_id,creation_deadline_at)"
            + " VALUES('"
            + company
            + "','Paid deletion gate','"
            + subject
            + "','PROVISIONING','PAID','"
            + id(500)
            + "','"
            + subject
            + "',decode(repeat('00',32),'hex'),gen_random_uuid(),clock_timestamp()+interval '1"
            + " day') RETURNING id,owner_id) INSERT INTO"
            + " taska.tenant_memberships(tenant_id,user_id,role,status) SELECT"
            + " id,owner_id,'TENANT_ADMIN','ACTIVE' FROM inserted");
    for (String lifecycle : List.of("PROVISIONING", "AWAITING_PAYMENT", "AUTO_CLOSED")) {
      offboardingSql(
          "UPDATE taska.tenants SET lifecycle='" + lifecycle + "' WHERE id='" + company + "'");
      var resolution =
          deletionPrerequisites(subject, null)
              .block(WAIT)
              .path("ownedTenants")
              .get(0)
              .path("resolutions");
      assertEquals(lifecycle.equals("PROVISIONING") ? 0 : 1, resolution.size());
      if (!lifecycle.equals("PROVISIONING"))
        assertEquals("CANCEL_CREATION", resolution.get(0).asString());
    }
    offboardingSql(
        "UPDATE taska.tenants SET first_payment_fact_id=gen_random_uuid() WHERE id='"
            + company
            + "'");
    assertEquals(
        0,
        deletionPrerequisites(subject, null)
            .block(WAIT)
            .path("ownedTenants")
            .get(0)
            .path("resolutions")
            .size());
  }

  @Test
  void accountDeletionCountsWholeRegistryBeyondBoundedSamplesAndInactiveMembership() {
    UUID subject = UUID.randomUUID();
    offboardingSql(
        "WITH inserted AS (INSERT INTO"
            + " taska.tenants(id,name,owner_id,lifecycle,creation_kind,plan_version_id,creation_actor_id,creation_request_hash,creation_operation_id)"
            + " SELECT gen_random_uuid(),'bounded', '"
            + subject
            + "','DELETING','FREE','"
            + id(500)
            + "','"
            + subject
            + "',decode(repeat('00',32),'hex'),gen_random_uuid() FROM generate_series(1,1001)"
            + " RETURNING id,owner_id) INSERT INTO"
            + " taska.tenant_memberships(tenant_id,user_id,role,status) SELECT"
            + " id,owner_id,'MEMBER','REMOVED' FROM inserted");
    var p = deletionPrerequisites(subject, null).block(WAIT);
    assertEquals("1001", p.path("ownedTenantCount").asString());
    assertEquals(1000, p.path("ownedTenantIds").size());
    assertEquals(1000, p.path("ownedTenants").size());
    assertTrue(p.path("hasMore").asBoolean());
    assertFalse(p.path("allowed").asBoolean());
    assertEquals("OWNER_MEMBERSHIP_PROTECTED", p.path("reason").asString());
  }

  void twoDeletionAdmins() {
    offboardingSql(
        "INSERT INTO taska.tenant_memberships(tenant_id,user_id,role,status) VALUES('"
            + A
            + "','"
            + OWNER_B
            + "','MEMBER','SUSPENDED')");
    offboardingSql("UPDATE taska.tenants SET owner_id='" + OWNER_B + "' WHERE id='" + A + "'");
    offboardingSql(
        "UPDATE taska.tenant_memberships SET status='REMOVED' WHERE tenant_id='"
            + A
            + "' AND user_id NOT IN ('"
            + ADMIN
            + "','"
            + SHARED
            + "')");
    offboardingSql(
        "UPDATE taska.tenant_memberships SET role='TENANT_ADMIN',status='ACTIVE' WHERE tenant_id='"
            + A
            + "' AND user_id IN ('"
            + ADMIN
            + "','"
            + SHARED
            + "')");
  }

  @Test
  void concurrentAccountClosuresCannotLoseTheLastActiveAdmin() {
    twoDeletionAdmins();
    var pair =
        Mono.zip(
                deletionPrerequisites(ADMIN, UUID.randomUUID()),
                deletionPrerequisites(SHARED, UUID.randomUUID()))
            .block(WAIT);
    int admitted =
        (pair.getT1().path("allowed").asBoolean() ? 1 : 0)
            + (pair.getT2().path("allowed").asBoolean() ? 1 : 0);
    assertEquals(1, admitted);
    var denied = pair.getT1().path("allowed").asBoolean() ? pair.getT2() : pair.getT1();
    assertEquals("LAST_ADMIN", denied.path("reason").asString());
    assertEquals(
        1L,
        operator
            .sql("SELECT count(*) AS n FROM taska.account_offboarding")
            .map((r, m) -> r.get("n", Long.class))
            .one()
            .block(WAIT));
  }

  @Test
  void offboardedAdminIsExcludedFromLeaveAndPromotionCannotReopenAdmission() {
    offboardingSql(
        "INSERT INTO taska.tenant_memberships(tenant_id,user_id,role,status) VALUES('"
            + A
            + "','"
            + OWNER_B
            + "','MEMBER','SUSPENDED')");
    offboardingSql("UPDATE taska.tenants SET owner_id='" + OWNER_B + "' WHERE id='" + A + "'");
    assertTrue(
        deletionPrerequisites(ADMIN, UUID.randomUUID()).block(WAIT).path("allowed").asBoolean());
    var last =
        assertThrows(
            DomainException.class,
            () ->
                leave(writer(OWNER, A, "1", "leaveTenant"), "1", UUID.randomUUID().toString())
                    .block(WAIT));
    assertEquals("LAST_ADMIN", last.getMessage());
    assertTrue(
        deletionPrerequisites(SHARED, UUID.randomUUID()).block(WAIT).path("allowed").asBoolean());
    var promotion =
        assertThrows(
            DomainException.class,
            () ->
                role(
                        writer(OWNER, A, "1", "setTenantMemberRole"),
                        SHARED,
                        "ROLE_TENANT_ADMIN",
                        "3",
                        UUID.randomUUID().toString())
                    .block(WAIT));
    assertEquals("ACCOUNT_DELETING", promotion.getMessage());
    assertEquals(
        "MEMBER",
        operator
            .sql(
                "SELECT role FROM taska.tenant_memberships WHERE tenant_id='"
                    + A
                    + "' AND user_id='"
                    + SHARED
                    + "'")
            .map((r, m) -> r.get("role", String.class))
            .one()
            .block(WAIT));
  }

  @Test
  void accountAdmissionIsScopedIdempotentAndRuntimeCannotReadGlobalTable() {
    UUID operation = UUID.randomUUID();
    assertTrue(deletionPrerequisites(SHARED, operation).block(WAIT).path("allowed").asBoolean());
    assertTrue(deletionPrerequisites(SHARED, operation).block(WAIT).path("allowed").asBoolean());
    assertFalse(deletionPrerequisites(SHARED, null).block(WAIT).path("allowed").asBoolean());
    assertThrows(
        Exception.class,
        () ->
            raw.sql("SELECT * FROM taska.account_offboarding")
                .fetch()
                .all()
                .collectList()
                .block(WAIT));
    assertThrows(
        Exception.class,
        () ->
            raw.sql("SELECT taska.account_deletion_prerequisites(:u)")
                .bind("u", SHARED)
                .fetch()
                .one()
                .block(WAIT));
    var release =
        raw.sql("SELECT set_config('app.account_deletion_actor',:u,true)")
            .bind("u", SHARED.toString())
            .fetch()
            .one()
            .then(
                raw.sql("SELECT taska.release_account_admission(:u,:o)")
                    .bind("u", SHARED)
                    .bind("o", UUID.randomUUID())
                    .fetch()
                    .one());
    TransactionalOperator.create(new R2dbcTransactionManager(pool))
        .transactional(release)
        .block(WAIT);
    assertFalse(deletionPrerequisites(SHARED, null).block(WAIT).path("allowed").asBoolean());
  }

  void releaseDeletionFence(UUID user, UUID operation) {
    var work =
        raw.sql("SELECT set_config('app.account_deletion_actor',:u,true)")
            .bind("u", user.toString())
            .fetch()
            .one()
            .then(
                raw.sql("SELECT taska.release_account_admission(:u,:o)")
                    .bind("u", user)
                    .bind("o", operation)
                    .fetch()
                    .one());
    TransactionalOperator.create(new R2dbcTransactionManager(pool)).transactional(work).block(WAIT);
  }

  @Test
  void cancelledGuardKeepsMonotonicFenceAndOldReleaseCannotOpenNextOperation() {
    UUID first = UUID.randomUUID(), second = UUID.randomUUID();
    var initial = deletionPrerequisites(SHARED, first).block(WAIT);
    assertEquals("1", initial.path("offboardingFence").asString());
    releaseDeletionFence(SHARED, first);
    assertTrue(deletionPrerequisites(SHARED, null).block(WAIT).path("allowed").asBoolean());
    var next = deletionPrerequisites(SHARED, second).block(WAIT);
    assertEquals("2", next.path("offboardingFence").asString());
    assertEquals("3", next.path("offboardingVersion").asString());
    releaseDeletionFence(SHARED, first);
    assertFalse(deletionPrerequisites(SHARED, null).block(WAIT).path("allowed").asBoolean());
    assertEquals(next, deletionPrerequisites(SHARED, second).block(WAIT));
  }

  @Test
  void repeatedCloseRechecksNewOwnershipBeforeReturningFence() {
    UUID operation = UUID.randomUUID();
    assertTrue(deletionPrerequisites(SHARED, operation).block(WAIT).path("allowed").asBoolean());
    // Out-of-band repair fixture deliberately bypasses application admission writers.
    offboardingSql(
        "UPDATE taska.tenant_memberships SET role='TENANT_ADMIN',version=version+1 WHERE"
            + " tenant_id='"
            + A
            + "' AND user_id='"
            + SHARED
            + "'");
    offboardingSql(
        "UPDATE taska.tenants SET owner_id='"
            + SHARED
            + "',owner_version=owner_version+1,version=version+1 WHERE id='"
            + A
            + "'");
    var repeated = deletionPrerequisites(SHARED, operation).block(WAIT);
    assertFalse(repeated.path("allowed").asBoolean());
    assertEquals("OWNER_MEMBERSHIP_PROTECTED", repeated.path("reason").asString());
    assertFalse(repeated.has("offboardingFence"));
  }

  @Test
  void closingTenantRefusesSessionIssuanceButAllowsExistingOwnerCommandReplay() {
    var request =
        GetMembershipRpcRequest.newBuilder()
            .setTenantId(A.toString())
            .setUserId(OWNER.toString())
            .setForSessionIssuance(true)
            .build();
    assertEquals(
        "1", as(backend(A, "getMembership"), service.get(request)).block(WAIT).getVersion());
    operator
        .sql("UPDATE taska.tenants SET lifecycle='DELETING' WHERE id=:t")
        .bind("t", A)
        .then()
        .block(WAIT);
    var error =
        assertThrows(
            DomainException.class,
            () -> as(backend(A, "getMembership"), service.get(request)).block(WAIT));
    assertEquals(DomainStatus.NOT_FOUND, error.getStatus());
    assertEquals("1", get(A, OWNER).block(WAIT).getVersion());
  }
}
