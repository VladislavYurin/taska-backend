package ru.taska.security.oauth;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import io.r2dbc.spi.*;
import java.time.*;
import java.util.*;
import org.junit.jupiter.api.*;
import org.springframework.r2dbc.core.DatabaseClient;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.*;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.exception.DomainException;
import ru.taska.security.tenant.AdminIntegrationAccess;

@Testcontainers
@Timeout(90)
class AdminOAuthAuthorityIT {
  @Container static final PostgreSQLContainer<?> PG = new PostgreSQLContainer<>("postgres:16");
  static DatabaseClient db;
  static ConnectionFactory factory;
  static final Duration WAIT = Duration.ofSeconds(15);

  @BeforeAll
  static void setup() throws Exception {
    try (var jdbc =
        java.sql.DriverManager.getConnection(PG.getJdbcUrl(), PG.getUsername(), PG.getPassword())) {
      new liquibase.Liquibase(
              "db/changelog/db.changelog-master.yaml",
              new liquibase.resource.ClassLoaderResourceAccessor(),
              new liquibase.database.jvm.JdbcConnection(jdbc))
          .update("");
    }
    var f =
        ConnectionFactories.get(
            ConnectionFactoryOptions.builder()
                .option(ConnectionFactoryOptions.DRIVER, "postgresql")
                .option(ConnectionFactoryOptions.HOST, PG.getHost())
                .option(ConnectionFactoryOptions.PORT, PG.getMappedPort(5432))
                .option(ConnectionFactoryOptions.DATABASE, PG.getDatabaseName())
                .option(ConnectionFactoryOptions.USER, PG.getUsername())
                .option(ConnectionFactoryOptions.PASSWORD, PG.getPassword())
                .build());
    db = DatabaseClient.create(f);
    factory = f;
  }

  private static long count(String sql) {
    return db.sql(sql).map((r, m) -> r.get(0, Long.class)).one().block(WAIT);
  }

  private static void sql(String sql) {
    db.sql(sql).fetch().rowsUpdated().block(WAIT);
  }

  UUID actor = UUID.randomUUID(),
      grant = UUID.randomUUID(),
      jti = UUID.randomUUID(),
      family = UUID.randomUUID();
  String client = "https://example.invalid/client";
  OAuthIntrospectionClient bridge = mock(OAuthIntrospectionClient.class);
  AdminGrantAuthority admins;

  @BeforeEach
  void fixture() {
    sql(
        "INSERT INTO taska.users(id,email,display_name,status,global_role) VALUES('%s','%s@example.invalid','Owned','ACTIVE','GLOBAL_ADMIN')"
            .formatted(actor, actor));
    sql(
        """
        INSERT INTO taska.integration_grants(id,user_id,kind,scope_type,access_level,permissions,version,created_at,expires_at)
          VALUES('%s','%s','ADMIN','PLATFORM','MODIFY',ARRAY['ACCOUNT_ADMIN'],1,now(),now()+interval '1 day')
        """
            .formatted(grant, actor));
    sql(
        """
        INSERT INTO taska.admin_integration_details(grant_id,name,kind,oauth_client_id,issued_auth_version)
         VALUES('%s','oauth','OAUTH','%s',1)
        """
            .formatted(grant, client));
    admins = new AdminGrantAuthority(db, bridge);
  }

  OAuthGrantIdentity identity() {
    return new OAuthGrantIdentity(
        actor,
        family,
        jti,
        List.of("read", "write", "accounts:manage"),
        Instant.now().plusSeconds(120),
        grant,
        null,
        1L,
        client);
  }

  @Test
  void pendingConsentIsBoundOneShotClientAndVersion() {
    assertNull(admins.consent(grant, actor, "other", "state", false, null).block(WAIT));
    assertNull(admins.consent(grant, UUID.randomUUID(), client, "state", false, null).block(WAIT));
    assertNull(admins.consent(grant, actor, client, null, false, 1L).block(WAIT));
    assertThrows(DomainException.class, () -> admins.oauth(identity()).block(WAIT));
    var preview = admins.consent(grant, actor, client, "state", false, null).block(WAIT);
    assertTrue(preview.getAdministrative());
    assertTrue(preview.getTenantId().isEmpty());
    assertEquals(preview, admins.consent(grant, actor, client, "state", true, null).block(WAIT));
    assertNull(admins.consent(grant, actor, client, "newState", true, null).block(WAIT));
    assertEquals(preview, admins.consent(grant, actor, client, null, false, 1L).block(WAIT));
    sql("UPDATE taska.integration_grants SET version=2 WHERE id='" + grant + "'");
    assertNull(admins.consent(grant, actor, client, null, false, 1L).block(WAIT));
    assertThrows(DomainException.class, () -> admins.oauth(identity()).block(WAIT));
  }

  @Test
  void quotaReadRevalidatesTheOAuthParentAndCurrentGrant() {
    admins.consent(grant, actor, client, UUID.randomUUID().toString(), true, null).block(WAIT);
    var info = identity();
    var credential = admins.oauth(info).block(WAIT);
    var selected = AdminIntegrationAccess.select(credential, UUID.randomUUID().toString()).toBuilder()
        .setIssuerService("api-gateway").setAudienceService("tenant-service")
        .setAction("getTenantQuotas").clearScopes().addScopes("read")
        .setAssertionId(UUID.randomUUID().toString())
        .setExpiresAt(Instant.now().plusSeconds(30).toString()).build();
    assertTrue(AdminIntegrationAccess.quotaRead(selected));
    var call = RequestContext.newBuilder().setContext(selected)
        .setHeader(ru.taska.api.common.v1.Header.newBuilder().setActionChannel("MCP")).build();
    var rpc = TenantServiceGrpc.getGetTenantQuotasMethod().getFullMethodName();
    when(bridge.validateParent(family.toString(), jti.toString())).thenReturn(Mono.just(info));
    assertTrue(admins.authorize(call, rpc).block(WAIT));
    assertFalse(admins.authorize(call.toBuilder().clearHeader().build(), rpc).block(WAIT));
    when(bridge.validateParent(family.toString(), jti.toString())).thenReturn(Mono.empty());
    assertFalse(admins.authorize(call, rpc).block(WAIT));
    when(bridge.validateParent(family.toString(), jti.toString())).thenReturn(Mono.just(info));
    sql("UPDATE taska.integration_grants SET version=version+1 WHERE id='" + grant + "'");
    assertFalse(admins.authorize(call, rpc).block(WAIT));
  }

  @Test
  void mcpExchangeRequiresLiveConsentAndParentJtiAtEveryHop() {
    admins.consent(grant, actor, client, UUID.randomUUID().toString(), true, null).block(WAIT);
    var info = identity();
    var config = mock(OAuthBridgeProperties.class);
    when(config.enabled()).thenReturn(true);
    when(config.delegationSigningSecret()).thenReturn("key-for-local-owned-fixture-tests-1234567");
    var users = mock(ru.taska.repository.UserRepository.class);
    when(users.findById(actor))
        .thenReturn(
            Mono.just(
                ru.taska.entity.User.builder()
                    .id(actor)
                    .email("fixture@example.invalid")
                    .displayName("fixture")
                    .globalRole(ru.taska.domain.GlobalRole.GLOBAL_ADMIN)
                    .status(ru.taska.entity.UserStatus.ACTIVE)
                    .build()));
    var service = new OAuthTokenService(config, bridge, users);
    org.springframework.test.util.ReflectionTestUtils.setField(service, "admins", admins);
    when(bridge.introspect("fixture")).thenReturn(Mono.just(info));
    when(bridge.validateParent(family.toString(), jti.toString())).thenReturn(Mono.just(info));
    var issued = service.exchange("fixture").block(WAIT);
    var c =
        service.administrativeDelegation(issued.getDelegationToken()).block(WAIT).toBuilder()
            .setAssertionId(UUID.randomUUID().toString())
            .setAction("getGlobalAccount")
            .setExpiresAt(Instant.now().plusSeconds(30).toString())
            .build();
    assertTrue(c.getManageGlobalAccounts());
    var facts = admins.verify(c).block(WAIT);
    assertTrue(facts.hasAdministrativeGrant());
    assertFalse(facts.getWebMfa());
    var call =
        RequestContext.newBuilder()
            .setContext(c)
            .setHeader(ru.taska.api.common.v1.Header.newBuilder().setActionChannel("MCP"))
            .build();
    assertTrue(admins.authorize(call, "test").block(WAIT));
    assertTrue(admins.authorize(call, "test").block(WAIT));
    assertEquals(
        1,
        count(
            "SELECT count(*) FROM taska.admin_grant_audit WHERE channel='MCP' AND actor_id='"
                + actor
                + "'"));
    assertThrows(DomainException.class, () -> service.validateOriginal("fixture").block(WAIT));
    assertThrows(
        DomainException.class,
        () -> service.validateDelegation(issued.getDelegationToken()).block(WAIT));
    when(bridge.validateParent(family.toString(), jti.toString()))
        .thenReturn(Mono.defer(() -> Mono.error(OAuthIntrospectionClient.invalid())));
    assertThrows(DomainException.class, () -> admins.verify(c).block(WAIT));
    assertThrows(
        DomainException.class,
        () -> service.administrativeDelegation(issued.getDelegationToken()).block(WAIT));
  }
}
