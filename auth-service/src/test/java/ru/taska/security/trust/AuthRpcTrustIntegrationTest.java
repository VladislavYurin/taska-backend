package ru.taska.security.trust;

import static org.junit.jupiter.api.Assertions.*;

import io.grpc.*;
import io.grpc.netty.shaded.io.grpc.netty.*;
import io.grpc.netty.shaded.io.netty.handler.ssl.ClientAuth;
import io.r2dbc.spi.*;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.time.*;
import java.util.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.r2dbc.connection.R2dbcTransactionManager;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.transaction.reactive.TransactionalOperator;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.*;
import reactor.core.publisher.*;
import ru.taska.api.b2b.v1.*;
import ru.taska.api.common.v1.Header;
import ru.taska.security.tenant.*;

@Testcontainers
@Timeout(120)
class AuthRpcTrustIntegrationTest {
  @Container static final PostgreSQLContainer<?> pg = new PostgreSQLContainer<>("postgres:16");
  @TempDir Path directory;
  static ConnectionFactory connections;
  static DatabaseClient db;
  ManagedTrustFixture fixture;
  AuthRpcTrustBackend backend, replica;
  UUID actor = UUID.randomUUID(),
      tenant = UUID.randomUUID(),
      web = UUID.randomUUID(),
      session = UUID.randomUUID();
  volatile long member = 2;
  volatile boolean offline;
  static final Duration WAIT = Duration.ofSeconds(15);
  static final String RPC = "owned.Projects/Create", ACTION = "createProject";
  static final String TENANT_SERVICE = "ru.taska.b2b.v1.TenantService/";
  static final String GET_PROJECT_DELETION = "ru.taska.b2b.v1.ProjectDeletionService/GetDeletion";
  static final String GET_TENANT = TENANT_SERVICE + "GetTenant";
  static final String LIST_TENANTS = TENANT_SERVICE + "ListTenants";
  static final String RENAME_TENANT = TENANT_SERVICE + "RenameTenant";
  static final RpcContextSecurity.Policy POLICY = new RpcContextSecurity.Policy(true, true);

  @BeforeAll
  static void database() throws Exception {
    try (var jdbc =
        DriverManager.getConnection(pg.getJdbcUrl(), pg.getUsername(), pg.getPassword())) {
      new liquibase.Liquibase(
              "db/changelog/db.changelog-master.yaml",
              new liquibase.resource.ClassLoaderResourceAccessor(),
              new liquibase.database.jvm.JdbcConnection(jdbc))
          .update("");
    }
    connections =
        ConnectionFactories.get(
            ConnectionFactoryOptions.builder()
                .option(ConnectionFactoryOptions.DRIVER, "postgresql")
                .option(ConnectionFactoryOptions.HOST, pg.getHost())
                .option(ConnectionFactoryOptions.PORT, pg.getMappedPort(5432))
                .option(ConnectionFactoryOptions.DATABASE, pg.getDatabaseName())
                .option(ConnectionFactoryOptions.USER, pg.getUsername())
                .option(ConnectionFactoryOptions.PASSWORD, pg.getPassword())
                .build());
    db = DatabaseClient.create(connections);
  }

  static void sql(String sql) {
    db.sql(sql).then().block(WAIT);
  }

  @BeforeEach
  void setup() throws Exception {
    sql("TRUNCATE taska.users,taska.rpc_assertion_replay CASCADE");
    sql(
        "INSERT INTO taska.users(id,email,display_name,status,global_role) VALUES('"
            + actor
            + "','owned@example.invalid','Owned','ACTIVE','USER')");
    sql(
        "INSERT INTO"
            + " taska.web_sessions(id,user_id,state,assurance,auth_version,created_at,expires_at)"
            + " VALUES('"
            + web
            + "','"
            + actor
            + "','ACTIVE','PASSWORD',1,now(),now()+interval '1 hour')");
    sql(
        "INSERT INTO"
            + " taska.tenant_sessions(id,web_session_id,user_id,tenant_id,membership_version,created_at,expires_at)"
            + " VALUES('"
            + session
            + "','"
            + web
            + "','"
            + actor
            + "','"
            + tenant
            + "',2,now(),now()+interval '1 hour')");
    fixture =
        new ManagedTrustFixture(
            directory, List.of("auth-service", "api-gateway", "project-service", "tenant-service", "admin-service"));
    fixture.userEdge("api-gateway", "project-service", RPC, ACTION);
    fixture.edges.add(
        new ManagedRpcTrust.Edge(
            "api-gateway",
            "api-gateway",
            "gatewayRequest",
            "gatewayRequest",
            Set.of("WEB_GLOBAL"),
            Set.of("read", "write"),
            "USER",
            Set.of(),
            "BOUND",
            Set.of()));
    fixture.edges.add(
        new ManagedRpcTrust.Edge(
            "api-gateway",
            "tenant-service",
            GET_TENANT,
            "getTenant",
            Set.of("WEB_GLOBAL"),
            Set.of("read", "write"),
            "USER",
            Set.of(),
            "BOUND",
            Set.of()));
    fixture.edges.add(
        new ManagedRpcTrust.Edge(
            "api-gateway",
            "tenant-service",
            RENAME_TENANT,
            "renameTenant",
            Set.of("WEB_GLOBAL"),
            Set.of("read", "write"),
            "USER",
            Set.of(),
            "BOUND",
            Set.of()));
    fixture.edges.add(
        new ManagedRpcTrust.Edge(
            "api-gateway",
            "tenant-service",
            LIST_TENANTS,
            "listTenants",
            Set.of("WEB_GLOBAL"),
            Set.of("tenants:select"),
            "USER",
            Set.of(),
            "NONE",
            Set.of()));
    fixture.edges.add(
        new ManagedRpcTrust.Edge(
            "api-gateway",
            "project-service",
            RPC,
            ACTION,
            Set.of("WEB_GLOBAL"),
            Set.of("read", "write"),
            "USER",
            Set.of(),
            "BOUND",
            Set.of()));
    fixture.edges.add(
        new ManagedRpcTrust.Edge(
            "api-gateway",
            "project-service",
            GET_PROJECT_DELETION,
            "getProjectDeletion",
            Set.of("WEB_GLOBAL"),
            Set.of("read"),
            "USER",
            Set.of(),
            "BOUND",
            Set.of()));
    fixture.write();
    backend = backend();
    replica = backend();
  }

  AuthRpcTrustBackend backend() {
    return new AuthRpcTrustBackend(
        db,
        connections,
        (t, u) ->
            Mono.defer(
                () ->
                    offline
                        ? Mono.error(new IllegalStateException("owned outage"))
                        : t.equals(tenant) && u.equals(actor) && member > 0
                            ? Mono.just(member)
                            : Mono.empty()),
        fixture.trust("auth-service"),
        Clock.systemUTC());
  }

  RequestContext context() {
    var now = Instant.now();
    return RequestContext.newBuilder()
        .setHeader(Header.newBuilder().setRequestId(UUID.randomUUID().toString()))
        .setContext(
            TrustedTenantContext.newBuilder()
                .setActorUserId(actor.toString())
                .setTenantId(tenant.toString())
                .setSessionId(session.toString())
                .setCredentialId(session.toString())
                .setCredentialKind(CredentialKind.CREDENTIAL_KIND_WEB_TENANT)
                .setActorGeneration("1")
                .setMembershipGeneration("2")
                .addScopes("read")
                .addScopes("write")
                .setIssuerService("api-gateway")
                .setAudienceService("project-service")
                .setAction(ACTION)
                .setIssuedAt(now.toString())
                .setExpiresAt(now.plusSeconds(30).toString())
                .setAssertionId(UUID.randomUUID().toString())
                .setContextVersion(1))
        .build();
  }

  RequestContext webAdminTargetContext(
      String audience, String action, AdminGrant.LevelValue level, String... scopes) {
    var now = Instant.now();
    var adminScope =
        AdminScope.newBuilder()
            .setKind(AdminScope.KindValue.KIND_TENANT_SET)
            .addTenantIds(tenant.toString())
            .build();
    return RequestContext.newBuilder()
        .setHeader(Header.newBuilder().setRequestId(UUID.randomUUID().toString()))
        .setContext(
            TrustedTenantContext.newBuilder()
                .setActorUserId(actor.toString())
                .setTenantId(tenant.toString())
                .setSessionId(web.toString())
                .setCredentialId(web.toString())
                .setCredentialKind(CredentialKind.CREDENTIAL_KIND_WEB_GLOBAL)
                .setAdministrativeScope(adminScope)
                .setAdministrativeLevel(level)
                .setActorGeneration("1")
                .addAllScopes(List.of(scopes))
                .setIssuerService("api-gateway")
                .setAudienceService(audience)
                .setAction(action)
                .setIssuedAt(now.toString())
                .setExpiresAt(now.plusSeconds(30).toString())
                .setAssertionId(UUID.randomUUID().toString())
                .setContextVersion(1))
        .build();
  }

  RequestContext globalListContext() {
    var now = Instant.now();
    return RequestContext.newBuilder()
        .setHeader(Header.newBuilder().setRequestId(UUID.randomUUID().toString()))
        .setContext(
            TrustedTenantContext.newBuilder()
                .setActorUserId(actor.toString())
                .setSessionId(web.toString())
                .setCredentialId(web.toString())
                .setCredentialKind(CredentialKind.CREDENTIAL_KIND_WEB_GLOBAL)
                .setActorGeneration("1")
                .addScopes("tenants:select")
                .setIssuerService("api-gateway")
                .setAudienceService("tenant-service")
                .setAction("listTenants")
                .setIssuedAt(now.toString())
                .setExpiresAt(now.plusSeconds(30).toString())
                .setAssertionId(UUID.randomUUID().toString())
                .setContextVersion(1))
        .build();
  }

  @Test
  void genericReadsValidateCurrentRoleMfaAndBoundSession() throws Exception {
    String rpc = "ru.taska.admin.v1.AdminService/GetCatalog";
    var read = new RpcContextSecurity.Policy(false, false);
    for (String mode : List.of("NONE", "BOUND")) {
      fixture.edges.add(new ManagedRpcTrust.Edge("api-gateway", "admin-service", rpc, "getCatalog",
          Set.of("NONE".equals(mode) ? "WEB_GLOBAL" : "WEB_TENANT"), Set.of("read"),
          "USER", Set.of(), mode, Set.of()));
    }
    fixture.write();
    backend = backend();
    var source = webAdminTargetContext("admin-service", "getCatalog", AdminGrant.LevelValue.LEVEL_READ, "read");
    var global = source.toBuilder().setContext(source.getContext().toBuilder().clearTenantId()
        .setAdministrativeScope(AdminScope.newBuilder().setKind(AdminScope.KindValue.KIND_PLATFORM))).build();
    var selected = source.toBuilder().setContext(source.getContext().toBuilder()
        .setCredentialKind(CredentialKind.CREDENTIAL_KIND_WEB_TENANT)
        .setSessionId(session.toString()).setCredentialId(session.toString())).build();
    assertFalse(backend.allowed(global, rpc, read).block(WAIT));
    sql("UPDATE taska.users SET global_role='GLOBAL_ADMIN'");
    assertFalse(backend.allowed(global, rpc, read).block(WAIT));
    sql("UPDATE taska.web_sessions SET assurance='ADMIN_EMAIL_MFA'");
    assertTrue(backend.allowed(global, rpc, read).block(WAIT));
    assertFalse(backend.allowed(source, rpc, read).block(WAIT));
    assertFalse(backend.allowed(selected, rpc, read).block(WAIT));
    sql("UPDATE taska.tenant_sessions SET administrative=true,membership_version=0");
    assertTrue(backend.allowed(selected, rpc, read).block(WAIT));
    sql("UPDATE taska.users SET global_role='USER'");
    assertFalse(backend.allowed(global, rpc, read).block(WAIT));
    assertFalse(backend.allowed(selected, rpc, read).block(WAIT));
  }

  @Test
  void auditReadAndRetryAreIndependentAndStillRequireOnlineMfa() throws Exception {
    var journal = "ru.taska.admin.v1.AdminService/ListAuditEntries";
    var retry = "ru.taska.admin.v1.AdminService/RetryOutboxEvent";
    for (String rpc : List.of(journal, retry)) {
      fixture.edges.add(new ManagedRpcTrust.Edge("api-gateway", "admin-service", rpc,
          rpc.equals(journal) ? "listAuditEntries" : "retryOutboxEvent",
          Set.of("WEB_GLOBAL"), Set.of("read", "write"), "USER", Set.of(), "NONE", Set.of()));
    }
    fixture.write();
    backend = backend();
    var source = webAdminTargetContext("admin-service", "listAuditEntries", AdminGrant.LevelValue.LEVEL_READ, "read");
    var global = source.toBuilder().setContext(source.getContext().toBuilder().clearTenantId()
        .setAdministrativeScope(AdminScope.newBuilder().setKind(AdminScope.KindValue.KIND_PLATFORM))).build();
    var read = new RpcContextSecurity.Policy(false, false);
    var write = new RpcContextSecurity.Policy(false, true);
    var weak = global.toBuilder().setContext(global.getContext().toBuilder().setAction("retryOutboxEvent")
        .clearScopes().addScopes("write")).build();
    var modify = weak.toBuilder().setContext(weak.getContext().toBuilder()
        .setAdministrativeLevel(AdminGrant.LevelValue.LEVEL_MODIFY)).build();
    sql("UPDATE taska.users SET global_role='GLOBAL_ADMIN'");
    assertFalse(backend.allowed(modify, retry, write).block(WAIT));
    sql("UPDATE taska.web_sessions SET assurance='ADMIN_EMAIL_MFA'");
    assertTrue(backend.allowed(global, journal, read).block(WAIT));
    assertFalse(backend.allowed(weak, retry, write).block(WAIT));
    assertTrue(backend.allowed(modify, retry, write).block(WAIT));
    assertFalse(backend.allowed(modify, journal, read).block(WAIT));
    sql("UPDATE taska.users SET auth_version=auth_version+1");
    assertFalse(backend.allowed(modify, retry, write).block(WAIT));
    assertFalse(backend.allowed(global, journal, read).block(WAIT));
  }

  @Test
  void durableAdministrativeSessionRequiresCurrentRoleMfaAndExactTarget() throws Exception {
    fixture.edges.add(
        new ManagedRpcTrust.Edge(
            "api-gateway",
            "tenant-service",
            GET_TENANT,
            "getTenant",
            Set.of("WEB_TENANT"),
            Set.of("read", "write"),
            "USER",
            Set.of(),
            "BOUND",
            Set.of()));
    fixture.write();
    backend = backend();
    var original =
        webAdminTargetContext(
            "tenant-service", "getTenant", AdminGrant.LevelValue.LEVEL_MODIFY, "read");
    var c =
        original.toBuilder()
            .setContext(
                original.getContext().toBuilder()
                    .setCredentialKind(CredentialKind.CREDENTIAL_KIND_WEB_TENANT)
                    .setSessionId(session.toString())
                    .setCredentialId(session.toString()))
            .build();
    var policy = new RpcContextSecurity.Policy(true, false);
    assertFalse(backend.allowed(c, GET_TENANT, policy).block(WAIT));
    sql("UPDATE taska.users SET global_role='GLOBAL_ADMIN' WHERE id='" + actor + "'");
    sql("UPDATE taska.web_sessions SET assurance='ADMIN_EMAIL_MFA' WHERE id='" + web + "'");
    assertFalse(backend.allowed(c, GET_TENANT, policy).block(WAIT));
    sql(
        "UPDATE taska.tenant_sessions SET administrative=true,membership_version=0 WHERE id='"
            + session
            + "'");
    member = 0;
    assertTrue(backend.allowed(c, GET_TENANT, policy).block(WAIT));
    assertTrue(backend.actorFacts(c, GET_TENANT, policy).block(WAIT).getGlobalAdmin());
    String reserve = "ru.taska.b2b.v1.QuotaAuthorityService/ReserveQuota";
    fixture.edges.add(
        new ManagedRpcTrust.Edge(
            "api-gateway",
            "tenant-service",
            reserve,
            "reserveQuota",
            Set.of("WEB_TENANT"),
            Set.of("read", "write"),
            "USER",
            Set.of(),
            "BOUND",
            Set.of()));
    fixture.write();
    backend = backend();
    var limited =
        c.toBuilder()
            .setContext(
                c.getContext().toBuilder()
                    .setAction("reserveQuota")
                    .setAdministrativeLevel(AdminGrant.LevelValue.LEVEL_READ))
            .build();
    // Native quota receipts use transport mutation=false; semantic writes still require MODIFY.
    assertFalse(backend.allowed(limited, reserve, policy).block(WAIT));
    var widened =
        limited.toBuilder().setContext(limited.getContext().toBuilder().addScopes("write")).build();
    assertFalse(backend.allowed(widened, reserve, policy).block(WAIT));
    var foreign =
        c.toBuilder()
            .setContext(c.getContext().toBuilder().setTenantId(UUID.randomUUID().toString()))
            .build();
    assertFalse(backend.allowed(foreign, GET_TENANT, policy).block(WAIT));
    sql("UPDATE taska.web_sessions SET assurance='PASSWORD' WHERE id='" + web + "'");
    assertFalse(backend.allowed(c, GET_TENANT, policy).block(WAIT));
    sql("UPDATE taska.web_sessions SET assurance='ADMIN_EMAIL_MFA' WHERE id='" + web + "'");
    sql("UPDATE taska.users SET global_role='USER' WHERE id='" + actor + "'");
    assertFalse(backend.allowed(c, GET_TENANT, policy).block(WAIT));
  }

  @Test
  void currentSessionAccountAndMembershipAreRequiredOnEveryReadAndWrite() {
    var c = context();
    assertEquals(true, backend.allowed(c, RPC, POLICY).block(WAIT));
    member = 3;
    assertEquals(
        false, replica.allowed(c, RPC, new RpcContextSecurity.Policy(true, false)).block(WAIT));
    member = 2;
    offline = true;
    assertThrows(RuntimeException.class, () -> backend.allowed(c, RPC, POLICY).block(WAIT));
    offline = false;
    sql("UPDATE taska.web_sessions SET revoked_at=now() WHERE id='" + web + "'");
    assertEquals(false, backend.allowed(c, RPC, POLICY).block(WAIT));
    sql("UPDATE taska.web_sessions SET revoked_at=NULL WHERE id='" + web + "'");
    sql("UPDATE taska.users SET auth_version=2 WHERE id='" + actor + "'");
    assertEquals(false, backend.allowed(c, RPC, POLICY).block(WAIT));
    assertEquals(
        false,
        backend
            .allowed(
                c.toBuilder()
                    .setContext(
                        c.getContext().toBuilder().setCredentialId(UUID.randomUUID().toString()))
                    .build(),
                RPC,
                POLICY)
            .block(WAIT));
  }

  @Test
  void actorFactsReadCurrentPrimaryRoleAssuranceAndCredentialDeadline() {
    var c = context();
    var initial = backend.actorFacts(c, RPC, POLICY).block(WAIT);
    assertEquals(actor.toString(), initial.getActorUserId());
    assertFalse(initial.getGlobalAdmin());
    assertFalse(initial.getWebMfa());
    sql("UPDATE taska.users SET global_role='GLOBAL_ADMIN' WHERE id='" + actor + "'");
    sql("UPDATE taska.web_sessions SET assurance='ADMIN_EMAIL_MFA' WHERE id='" + web + "'");
    sql(
        "UPDATE taska.tenant_sessions SET expires_at=now()+interval '2 seconds' WHERE id='"
            + session
            + "'");
    var changed = backend.actorFacts(c, RPC, POLICY).block(WAIT);
    assertTrue(changed.getGlobalAdmin());
    assertTrue(changed.getWebMfa());
    assertTrue(Instant.parse(changed.getExpiresAt()).isBefore(Instant.now().plusSeconds(3)));
    sql("UPDATE taska.web_sessions SET revoked_at=now() WHERE id='" + web + "'");
    assertThrows(
        StatusRuntimeException.class, () -> backend.actorFacts(c, RPC, POLICY).block(WAIT));
  }

  @Test
  void boundPersonalTokenCannotWidenScopesOrSurviveGrantRevocation() {
    UUID grant = UUID.randomUUID(), token = UUID.randomUUID();
    sql(
        "INSERT INTO"
            + " taska.integration_grants(id,user_id,kind,scope_type,tenant_id,access_level,permissions,version,created_at,expires_at)"
            + " VALUES('"
            + grant
            + "','"
            + actor
            + "','USER','ONE_TENANT','"
            + tenant
            + "','READ',ARRAY[]::text[],1,now(),now()+interval '1 hour')");
    sql(
        "INSERT INTO"
            + " taska.personal_access_tokens(id,user_id,name,token_prefix,token_hash,scopes,created_at,expires_at,integration_grant_id)"
            + " VALUES('"
            + token
            + "','"
            + actor
            + "','Owned','tsk_pat_owned','"
            + "1".repeat(64)
            + "',ARRAY['read'],now(),now()+interval '1 hour','"
            + grant
            + "')");
    var webContext = context();
    var pat =
        webContext.toBuilder()
            .setContext(
                webContext.getContext().toBuilder()
                    .setCredentialKind(CredentialKind.CREDENTIAL_KIND_USER_PAT)
                    .clearSessionId()
                    .setCredentialId(token.toString())
                    .setGrantId(grant.toString())
                    .setGrantGeneration("1"))
            .build();
    assertEquals(false, backend.allowed(pat, RPC, POLICY).block(WAIT));
    var read =
        pat.toBuilder()
            .setContext(pat.getContext().toBuilder().clearScopes().addScopes("read"))
            .build();
    assertEquals(
        true, backend.allowed(read, RPC, new RpcContextSecurity.Policy(true, false)).block(WAIT));
    sql(
        "UPDATE taska.integration_grants SET revoked_at=now(),version=version+1 WHERE id='"
            + grant
            + "'");
    assertEquals(false, replica.allowed(read, RPC, POLICY).block(WAIT));
    assertEquals(
        false,
        replica
            .allowed(
                read.toBuilder()
                    .setContext(
                        read.getContext().toBuilder().setTenantId(UUID.randomUUID().toString()))
                    .build(),
                RPC,
                POLICY)
            .block(WAIT));
  }

  @Test
  void globalAdminMfaTargetIsOnlineScopedAndSkipsMembership() {
    sql("UPDATE taska.users SET global_role='GLOBAL_ADMIN' WHERE id='" + actor + "'");
    sql("UPDATE taska.web_sessions SET assurance='ADMIN_EMAIL_MFA' WHERE id='" + web + "'");
    member = 0;
    var read =
        webAdminTargetContext(
            "tenant-service", "getTenant", AdminGrant.LevelValue.LEVEL_READ, "read");
    assertTrue(backend.allowed(read, GET_TENANT, new RpcContextSecurity.Policy(true, false)).block(WAIT));
    var projectRead =
        webAdminTargetContext(
            "project-service", "getProjectDeletion", AdminGrant.LevelValue.LEVEL_READ, "read");
    assertTrue(
        backend
            .allowed(projectRead, GET_PROJECT_DELETION, new RpcContextSecurity.Policy(true, false))
            .block(WAIT));
    assertFalse(backend.allowed(projectRead, GET_PROJECT_DELETION, POLICY).block(WAIT));
    var modify =
        webAdminTargetContext(
            "tenant-service",
            "renameTenant",
            AdminGrant.LevelValue.LEVEL_MODIFY,
            "read",
            "write");
    assertTrue(backend.allowed(modify, RENAME_TENANT, POLICY).block(WAIT));

    var bootstrap =
        webAdminTargetContext(
            "api-gateway", "gatewayRequest", AdminGrant.LevelValue.LEVEL_MODIFY, "read", "write");
    assertTrue(backend.allowed(bootstrap, "gatewayRequest", POLICY).block(WAIT));
    var genericAdminCall =
        modify.toBuilder()
            .setContext(
                modify.getContext().toBuilder()
                    .setAudienceService("project-service")
                    .setAction(ACTION))
            .build();
    assertFalse(
        backend
            .allowed(genericAdminCall, RPC, POLICY)
            .block(WAIT));
    assertFalse(
        backend
            .allowed(
                modify.toBuilder()
                    .setContext(
                        modify.getContext().toBuilder()
                            .setAdministrativeScope(
                                AdminScope.newBuilder()
                                    .setKind(AdminScope.KindValue.KIND_TENANT_SET)
                                    .addTenantIds(tenant.toString())
                                    .addTenantIds(UUID.randomUUID().toString())))
                    .build(),
                RENAME_TENANT,
                POLICY)
            .block(WAIT));
    assertTrue(
        backend
            .allowed(
                globalListContext(),
                LIST_TENANTS,
                new RpcContextSecurity.Policy(false, false))
            .block(WAIT));

    sql("UPDATE taska.web_sessions SET assurance='PASSWORD' WHERE id='" + web + "'");
    assertFalse(backend.allowed(read, GET_TENANT, new RpcContextSecurity.Policy(true, false)).block(WAIT));
    assertFalse(
        backend
            .allowed(projectRead, GET_PROJECT_DELETION, new RpcContextSecurity.Policy(true, false))
            .block(WAIT));
    sql("UPDATE taska.web_sessions SET assurance='ADMIN_EMAIL_MFA' WHERE id='" + web + "'");
    sql("UPDATE taska.users SET global_role='USER' WHERE id='" + actor + "'");
    assertFalse(backend.allowed(read, GET_TENANT, new RpcContextSecurity.Policy(true, false)).block(WAIT));
    assertFalse(
        backend
            .allowed(projectRead, GET_PROJECT_DELETION, new RpcContextSecurity.Policy(true, false))
            .block(WAIT));
  }

  @Test
  void replayIsSharedAcrossReplicasAndSurvivesBusinessRollback() {
    String jti = UUID.randomUUID().toString();
    Instant until = Instant.now().plusSeconds(30);
    var results =
        Flux.range(0, 24)
            .flatMap(
                i ->
                    (i % 2 == 0 ? backend : replica)
                        .consume("project-service", "api-gateway", jti, until),
                12)
            .collectList()
            .block(WAIT);
    assertEquals(1, results.stream().filter(Boolean::booleanValue).count());
    String rollback = UUID.randomUUID().toString();
    var tx = TransactionalOperator.create(new R2dbcTransactionManager(connections));
    assertThrows(
        RuntimeException.class,
        () ->
            backend
                .consume("project-service", "api-gateway", rollback, until)
                .flatMap(
                    ok -> {
                      assertTrue(ok);
                      return Mono.error(new IllegalStateException("owned business rollback"));
                    })
                .as(tx::transactional)
                .block(WAIT));
    assertEquals(
        false, replica.consume("project-service", "api-gateway", rollback, until).block(WAIT));
    assertEquals(true, replica.consume("auth-service", "api-gateway", jti, until).block(WAIT));
    assertEquals(
        3L,
        db.sql("SELECT count(*) AS n FROM taska.rpc_assertion_replay")
            .map((r, m) -> r.get("n", Long.class))
            .one()
            .block(WAIT));
  }

  @Test
  void replayRetentionCoversTheRecipientWindowWithPrimaryClockSkew() {
    String jti = UUID.randomUUID().toString();
    Instant recipientEnd = Instant.now().plusSeconds(1);
    var ahead =
        new AuthRpcTrustBackend(
            db,
            connections,
            (t, u) -> Mono.just(2L),
            fixture.trust("auth-service"),
            Clock.offset(Clock.systemUTC(), Duration.ofSeconds(5)));
    assertEquals(
        true, ahead.consume("project-service", "api-gateway", jti, recipientEnd).block(WAIT));
    var stored =
        db.sql("SELECT retain_until FROM taska.rpc_assertion_replay WHERE assertion_id=:id")
            .bind("id", UUID.fromString(jti))
            .map((r, m) -> r.get("retain_until", OffsetDateTime.class).toInstant())
            .one()
            .block(WAIT);
    assertFalse(stored.isBefore(recipientEnd.plusSeconds(4)));
    assertEquals(
        false, backend.consume("project-service", "api-gateway", jti, recipientEnd).block(WAIT));
    var behind =
        new AuthRpcTrustBackend(
            db,
            connections,
            (t, u) -> Mono.just(2L),
            fixture.trust("auth-service"),
            Clock.offset(Clock.systemUTC(), Duration.ofSeconds(-5)));
    assertEquals(
        true,
        behind
            .consume(
                "project-service",
                "api-gateway",
                UUID.randomUUID().toString(),
                Instant.now().plusSeconds(40))
            .block(WAIT));
    assertEquals(
        false,
        behind
            .consume(
                "project-service",
                "api-gateway",
                UUID.randomUUID().toString(),
                Instant.now().plusSeconds(46))
            .block(WAIT));
  }

  @Test
  void mtlsControlPlaneChecksRecipientAndRevokesAnExistingConnection() throws Exception {
    var ssl =
        GrpcSslContexts.forServer(
                fixture.path("auth-service.crt").toFile(),
                fixture.path("auth-service.key").toFile())
            .trustManager(fixture.path("ca.crt").toFile())
            .clientAuth(ClientAuth.REQUIRE)
            .build();
    var server =
        NettyServerBuilder.forAddress(new java.net.InetSocketAddress("127.0.0.1", 0))
            .sslContext(ssl)
            .addService(
                ServerInterceptors.interceptForward(
                    new RpcTrustControlGrpcService(backend),
                    new ManagedRpcPeerInterceptor(fixture.trust("auth-service"), "test")))
            .build()
            .start();
    var channel =
        new FileMtlsRpcChannels(
                fixture.path("ca.crt"),
                fixture.path("project-service.crt"),
                fixture.path("project-service.key"),
                "test")
            .create("localhost", server.getPort(), "auth-service");
    try (var control = new RpcControlClient(channel)) {
      assertEquals(true, control.allowed(context(), RPC, POLICY).block(WAIT));
      assertEquals(
          actor.toString(),
          control.actorFacts(context(), RPC, POLICY).block(WAIT).getActorUserId());
      String jti = UUID.randomUUID().toString();
      assertEquals(
          true,
          control
              .consume("project-service", "api-gateway", jti, Instant.now().plusSeconds(30))
              .block(WAIT));
      assertThrows(
          StatusRuntimeException.class,
          () ->
              control
                  .consume(
                      "auth-service",
                      "api-gateway",
                      UUID.randomUUID().toString(),
                      Instant.now().plusSeconds(30))
                  .block(WAIT));
      fixture.services.put("project-service", new ManagedRpcTrust.Service("1", Set.of()));
      fixture.write();
      var error =
          assertThrows(
              StatusRuntimeException.class,
              () -> control.allowed(context(), RPC, POLICY).block(WAIT));
      assertEquals(Status.Code.UNAUTHENTICATED, error.getStatus().getCode());
      assertEquals(
          1L,
          db.sql("SELECT count(*) AS n FROM taska.rpc_assertion_replay")
              .map((r, m) -> r.get("n", Long.class))
              .one()
              .block(WAIT));
    } finally {
      server.shutdownNow().awaitTermination();
    }
  }

  @Test
  void primaryRevokesServicePolicyKeyAndOriginalCertificateDespiteStaleLocalTrust()
      throws Exception {
    fixture.edges.add(
        new ManagedRpcTrust.Edge(
            "api-gateway",
            "project-service",
            RPC,
            ACTION,
            Set.of("SERVICE"),
            Set.of("write"),
            "outbox",
            Set.of("api-gateway"),
            "BOUND",
            Set.of()));
    fixture.addKey(
        "api-gateway",
        "two",
        java.security.KeyPairGenerator.getInstance("Ed25519").generateKeyPair());
    fixture.write();
    java.nio.file.Files.copy(fixture.path("trust.json"), fixture.path("stale.json"));
    var stale =
        new ManagedRpcTrust(
            fixture.path("stale.json"),
            fixture.path("api-gateway.signing.json"),
            "api-gateway",
            "test",
            Clock.systemUTC());
    var read = new RpcContextSecurity.Policy(true, false);
    var source =
        new RpcContextSecurity(
            "api-gateway",
            Clock.systemUTC(),
            stale,
            (i, j, t) -> Mono.just(true),
            (c, r, p) -> Mono.just(stale.allowed(c, r, p)));
    var original = context();
    var service =
        original.toBuilder()
            .setContext(
                original.getContext().toBuilder()
                    .clearActorUserId()
                    .clearSessionId()
                    .clearCredentialId()
                    .clearMembershipGeneration()
                    .clearScopes()
                    .addScopes("write")
                    .setCredentialKind(CredentialKind.CREDENTIAL_KIND_SERVICE)
                    .setServicePurpose("outbox")
                    .setServiceIdentity("api-gateway"))
            .build();
    var message = GetMembershipRpcRequest.newBuilder().setContext(service).build();
    String assertion =
        source
            .sign(source.authorize(service, RPC, read).block(WAIT), message, RPC, read)
            .block(WAIT);
    String fingerprint = fixture.services.get("api-gateway").certificates().iterator().next();
    var ssl =
        GrpcSslContexts.forServer(
                fixture.path("auth-service.crt").toFile(),
                fixture.path("auth-service.key").toFile())
            .trustManager(fixture.path("ca.crt").toFile())
            .clientAuth(ClientAuth.REQUIRE)
            .build();
    var server =
        NettyServerBuilder.forAddress(new java.net.InetSocketAddress("127.0.0.1", 0))
            .sslContext(ssl)
            .addService(
                ServerInterceptors.interceptForward(
                    new RpcTrustControlGrpcService(backend),
                    new ManagedRpcPeerInterceptor(fixture.trust("auth-service"), "test")))
            .build()
            .start();
    var channel =
        new FileMtlsRpcChannels(
                fixture.path("ca.crt"),
                fixture.path("project-service.crt"),
                fixture.path("project-service.key"),
                "test")
            .create("localhost", server.getPort(), "auth-service");
    try (var control = new RpcControlClient(channel)) {
      var target =
          new RpcContextSecurity(
              "project-service",
              Clock.systemUTC(),
              stale,
              (i, j, t) -> Mono.just(true),
              control::allowed,
              (i, k, f) -> control.currentKey("project-service", i, k, f));
      var hits = new java.util.concurrent.atomic.AtomicInteger();
      java.util.function.Supplier<Mono<Integer>> invoke =
          () ->
              target
                  .verify(message, assertion, RPC, "api-gateway", fingerprint, read)
                  .map(verified -> hits.incrementAndGet());
      assertEquals(1, invoke.get().block(WAIT));
      var edge = fixture.edges.remove(fixture.edges.size() - 1);
      fixture.write();
      assertEquals(
          Status.Code.PERMISSION_DENIED,
          Status.fromThrowable(
                  assertThrows(StatusRuntimeException.class, () -> invoke.get().block(WAIT)))
              .getCode());
      fixture.edges.add(edge);
      var identity = fixture.services.get("api-gateway");
      fixture.services.put(
          "api-gateway", new ManagedRpcTrust.Service("2", identity.certificates()));
      fixture.write();
      assertEquals(
          Status.Code.PERMISSION_DENIED,
          Status.fromThrowable(
                  assertThrows(StatusRuntimeException.class, () -> invoke.get().block(WAIT)))
              .getCode());
      fixture.services.put("api-gateway", new ManagedRpcTrust.Service("1", Set.of("a".repeat(64))));
      fixture.write();
      assertEquals(
          Status.Code.UNAUTHENTICATED,
          Status.fromThrowable(
                  assertThrows(StatusRuntimeException.class, () -> invoke.get().block(WAIT)))
              .getCode());
      fixture.services.put("api-gateway", identity);
      fixture.keys.replaceAll(
          k ->
              k.issuer().equals("api-gateway") && k.kid().equals("one")
                  ? new ManagedRpcTrust.Key(
                      k.issuer(), k.kid(), k.publicKey(), k.notBefore(), k.notAfter(), true)
                  : k);
      fixture.write();
      assertNotNull(stale.verificationKey("api-gateway", "one"));
      assertEquals(
          true,
          control.currentKey("project-service", "api-gateway", "two", fingerprint).block(WAIT));
      assertEquals(
          Status.Code.UNAUTHENTICATED,
          Status.fromThrowable(
                  assertThrows(StatusRuntimeException.class, () -> invoke.get().block(WAIT)))
              .getCode());
      assertEquals(1, hits.get());
      assertEquals(
          Status.Code.PERMISSION_DENIED,
          Status.fromThrowable(
                  assertThrows(
                      StatusRuntimeException.class,
                      () ->
                          control
                              .currentKey("auth-service", "api-gateway", "two", fingerprint)
                              .block(WAIT)))
              .getCode());
    } finally {
      server.shutdownNow().awaitTermination();
    }
  }
}
