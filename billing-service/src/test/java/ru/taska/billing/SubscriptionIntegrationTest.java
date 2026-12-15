package ru.taska.billing;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.r2dbc.pool.ConnectionPool;
import io.r2dbc.pool.ConnectionPoolConfiguration;
import io.r2dbc.spi.ConnectionFactories;
import io.r2dbc.spi.ConnectionFactory;
import io.r2dbc.spi.ConnectionFactoryOptions;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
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
import reactor.core.scheduler.Schedulers;
import ru.taska.api.b2b.v1.AdminGrant;
import ru.taska.api.b2b.v1.AdminScope;
import ru.taska.api.b2b.v1.BillingServiceGrpc;
import ru.taska.api.b2b.v1.CancelSubscriptionRenewalRpcRequest;
import ru.taska.api.b2b.v1.ChangePlanRequest;
import ru.taska.api.b2b.v1.ChangeSubscriptionPlanRpcRequest;
import ru.taska.api.b2b.v1.ConfirmedAction;
import ru.taska.api.b2b.v1.CreateInvoiceRequest;
import ru.taska.api.b2b.v1.CredentialKind;
import ru.taska.api.b2b.v1.Entitlement;
import ru.taska.api.b2b.v1.GetEntitlementRpcRequest;
import ru.taska.api.b2b.v1.GetSubscriptionRpcRequest;
import ru.taska.api.b2b.v1.ListSubscriptionPeriodsRpcRequest;
import ru.taska.api.b2b.v1.MutationOptions;
import ru.taska.api.b2b.v1.PageRequest;
import ru.taska.api.b2b.v1.PlanChange;
import ru.taska.api.b2b.v1.RestrictionCode;
import ru.taska.api.b2b.v1.ResumeSubscriptionRenewalRpcRequest;
import ru.taska.api.b2b.v1.Subscription;
import ru.taska.api.b2b.v1.SubscriptionPeriod;
import ru.taska.api.b2b.v1.SubscriptionPeriodPage;
import ru.taska.api.b2b.v1.TrustedTenantContext;
import ru.taska.billing.PlanChangeDependencies.Command;
import ru.taska.billing.PlanChangeDependencies.FreeAuthority;
import ru.taska.billing.PlanChangeDependencies.FreeProof;
import ru.taska.billing.PlanChangeDependencies.Grant;
import ru.taska.billing.SubscriptionDependencies.CoverageEvidence;
import ru.taska.billing.SubscriptionDependencies.FinancialReadAuthority;
import ru.taska.billing.SubscriptionDependencies.PaymentSource;
import ru.taska.billing.SubscriptionDependencies.PlanPayment;
import ru.taska.billing.SubscriptionDependencies.RevocationEvidence;
import ru.taska.billing.SubscriptionDependencies.SettlementEvidenceAuthority;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.r2dbc.TenantTransactionExecutor;
import ru.taska.security.tenant.RegistryTestContext;
import ru.taska.security.tenant.RpcContextBridge;

@Testcontainers
@Timeout(90)
class SubscriptionIntegrationTest {
  @Container static final PostgreSQLContainer<?> pg = new PostgreSQLContainer<>("postgres:16");
  static final String APP_PASSWORD = UUID.randomUUID().toString(),
      DEPLOY_PASSWORD = UUID.randomUUID().toString();
  private static UUID fixtureTenant(String label) {
    if (System.getenv("TASKA_BILLING_DRILL") == null) return UUID.randomUUID();
    return UUID.fromString(System.getenv("TASKA_BILLING_DRILL_" + label));
  }

  static final UUID A = fixtureTenant("A"),
      B = fixtureTenant("B"),
      OWNER_A = UUID.randomUUID(),
      OWNER_B = UUID.randomUUID(),
      OTHER = UUID.randomUUID(),
      ADMIN = UUID.randomUUID();
  static final UUID FREE = UUID.fromString("00000000-0000-8000-8000-000000000001"),
      PAID = UUID.fromString("00000000-0000-8000-8000-000000000002");
  static final Instant NOW = Instant.parse("2026-01-31T12:34:56Z");
  static final Duration WAIT = Duration.ofSeconds(20);
  static ConnectionPool pool;
  static DatabaseClient db, operator;
  static TransactionalOperator tx;
  TenantTransactionExecutor transactions;
  SubscriptionStore store;
  AtomicReference<Instant> time;
  AtomicBoolean offline;
  Clock clock;
  Map<UUID, CoverageEvidence> confirmed;
  Map<UUID, RevocationEvidence> reversed;
  Map<String, String> owners;
  Set<String> active;
  FinancialReadAuthority readers;
  SettlementEvidenceAuthority evidence;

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
            "service=billing",
            "-v",
            "schema=taska",
            "-f",
            "/tmp/bootstrap.psql");
    assertEquals(0, result.getExitCode(), result.getStderr());
    operator = DatabaseClient.create(factory(pg.getUsername(), pg.getPassword()));
    sql("CREATE SCHEMA billing_liquibase AUTHORIZATION taska_billing_migrator");
    sql("REVOKE ALL ON SCHEMA billing_liquibase FROM PUBLIC");
    sql("ALTER ROLE taska_billing_app PASSWORD '" + APP_PASSWORD + "'");
    sql("ALTER ROLE taska_billing_deployer PASSWORD '" + DEPLOY_PASSWORD + "'");
    var source =
        new BillingConfiguration()
            .registryLiquibase(pg.getJdbcUrl(), "taska_billing_deployer", DEPLOY_PASSWORD)
            .getDataSource();
    try (var connection = source.getConnection()) {
      var database =
          liquibase.database.DatabaseFactory.getInstance()
              .findCorrectDatabaseImplementation(
                  new liquibase.database.jvm.JdbcConnection(connection));
      database.setLiquibaseSchemaName("billing_liquibase");
      try (var runner =
          new liquibase.Liquibase(
              "db/changelog/db.changelog-master.yaml",
              new liquibase.resource.ClassLoaderResourceAccessor(),
              database)) {
        runner.update(2, new liquibase.Contexts(), new liquibase.LabelExpression());
      }
    }
    String checksum =
        operator
            .sql(
                "SELECT md5sum FROM billing_liquibase.databasechangelog WHERE"
                    + " id='billing-catalog-0001'")
            .map((r, m) -> r.get("md5sum", String.class))
            .one()
            .block(WAIT);
    assertEquals(
        2L,
        operator
            .sql("SELECT count(*) n FROM taska.catalog_plan_versions")
            .map((r, m) -> r.get("n", Long.class))
            .one()
            .block(WAIT));
    UUID upgradeTenant = UUID.randomUUID();
    sql(
        "INSERT INTO"
            + " taska.subscriptions(tenant_id,selected_plan_version_id,selected_terms_snapshot,mode)"
            + " VALUES('"
            + upgradeTenant
            + "','"
            + PAID
            + "','{\"upgrade\":true}','AWAITING_PAYMENT')");
    String subscriptionChecksum =
        operator
            .sql(
                "SELECT md5sum FROM billing_liquibase.databasechangelog WHERE"
                    + " id='billing-subscriptions-0002'")
            .map((r, m) -> r.get("md5sum", String.class))
            .one()
            .block(WAIT);
    migrateNext(); // 0003: start the ledger upgrade with a real issued invoice.
    UUID upgradeInvoice = UUID.randomUUID();
    InvoiceTestFixtures.ensure(operator, upgradeTenant, upgradeInvoice, PAID);
    String invoiceChecksum =
        operator
            .sql(
                "SELECT md5sum FROM billing_liquibase.databasechangelog WHERE"
                    + " id='billing-invoices-0003'")
            .map((r, m) -> r.get("md5sum", String.class))
            .one()
            .block(WAIT);
    migrateNext(); // commercial 0004
    migrateNext(); // ledger 0005
    migrateNext(); // entitlements 0006
    migrateNext(); // calendar 0007
    migrateNext(); // plan changes 0008
    UUID existingIntent = UUID.randomUUID(), existingChangeInvoice = UUID.randomUUID();
    sql(
        "INSERT INTO"
            + " taska.subscription_plan_changes(id,tenant_id,actor_id,request_key,request_hash,owner_id,owner_version,requested_version,selection_generation,previous_plan_version_id,target_plan_version_id,target_terms_snapshot,effect,state,currency,payment_method,created_at)"
            + " VALUES('"
            + existingIntent
            + "','"
            + upgradeTenant
            + "','"
            + OWNER_A
            + "','upgrade','\\x00','"
            + OWNER_A
            + "',1,1,7,'"
            + PAID
            + "','"
            + PAID
            + "','{}','AFTER_PAYMENT','AWAITING_PAYMENT','EUR','PSP',now())");
    InvoiceTestFixtures.ensure(
        operator, upgradeTenant, existingChangeInvoice, PAID, existingIntent, "PLAN_CHANGE");
    migrate(); // payment settlement0009
    assertEquals(
        7L,
        operator
            .sql("SELECT selection_generation FROM taska.invoices WHERE id=:id")
            .bind("id", existingChangeInvoice)
            .map((row, metadata) -> row.get("selection_generation", Long.class))
            .one()
            .block(WAIT));
    migrate();
    assertEquals(
        0L,
        operator
            .sql(
                "SELECT count(*) n FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace"
                    + " WHERE n.nspname='taska' AND c.relname IN"
                    + " ('invoices','subscription_plan_changes') AND NOT(c.relrowsecurity AND"
                    + " c.relforcerowsecurity)")
            .map((row, metadata) -> row.get("n", Long.class))
            .one()
            .block(WAIT));
    assertEquals(
        invoiceChecksum,
        operator
            .sql(
                "SELECT md5sum FROM billing_liquibase.databasechangelog WHERE"
                    + " id='billing-invoices-0003'")
            .map((r, m) -> r.get("md5sum", String.class))
            .one()
            .block(WAIT));
    assertEquals(
        "OPEN",
        operator
            .sql(
                "SELECT state FROM taska.invoices WHERE tenant_id='"
                    + upgradeTenant
                    + "' AND id='"
                    + upgradeInvoice
                    + "'")
            .map((r, m) -> r.get("state", String.class))
            .one()
            .block(WAIT));
    assertEquals(
        subscriptionChecksum,
        operator
            .sql(
                "SELECT md5sum FROM billing_liquibase.databasechangelog WHERE"
                    + " id='billing-subscriptions-0002'")
            .map((r, m) -> r.get("md5sum", String.class))
            .one()
            .block(WAIT));
    assertEquals(
        "AWAITING_PAYMENT",
        operator
            .sql("SELECT mode FROM taska.subscriptions WHERE tenant_id='" + upgradeTenant + "'")
            .map((r, m) -> r.get("mode", String.class))
            .one()
            .block(WAIT));
    assertEquals(
        1L,
        operator
            .sql(
                "SELECT count(*) n FROM pg_constraint WHERE"
                    + " conname='subscription_period_invoice_fk'")
            .map((r, m) -> r.get("n", Long.class))
            .one()
            .block(WAIT));
    assertEquals(
        checksum,
        operator
            .sql(
                "SELECT md5sum FROM billing_liquibase.databasechangelog WHERE"
                    + " id='billing-catalog-0001'")
            .map((r, m) -> r.get("md5sum", String.class))
            .one()
            .block(WAIT));
    assertEquals(
        2L,
        operator
            .sql("SELECT count(*) n FROM taska.catalog_plan_versions")
            .map((r, m) -> r.get("n", Long.class))
            .one()
            .block(WAIT));
    pool =
        new ConnectionPool(
            ConnectionPoolConfiguration.builder(factory("taska_billing_app", APP_PASSWORD))
                .maxSize(5)
                .initialSize(1)
                .build());
    db = DatabaseClient.create(pool);
    tx = TransactionalOperator.create(new R2dbcTransactionManager(pool));
    new BillingConfiguration().safeRuntimeRole(pool).afterPropertiesSet();
  }

  static void migrateNext() throws Exception {
    var source =
        new BillingConfiguration()
            .registryLiquibase(pg.getJdbcUrl(), "taska_billing_deployer", DEPLOY_PASSWORD)
            .getDataSource();
    try (var connection = source.getConnection()) {
      var database =
          liquibase.database.DatabaseFactory.getInstance()
              .findCorrectDatabaseImplementation(
                  new liquibase.database.jvm.JdbcConnection(connection));
      database.setLiquibaseSchemaName("billing_liquibase");
      try (var runner =
          new liquibase.Liquibase(
              "db/changelog/db.changelog-master.yaml",
              new liquibase.resource.ClassLoaderResourceAccessor(),
              database)) {
        runner.update(1, new liquibase.Contexts(), new liquibase.LabelExpression());
      }
    }
  }

  static void migrate() throws Exception {
    new BillingConfiguration()
        .registryLiquibase(pg.getJdbcUrl(), "taska_billing_deployer", DEPLOY_PASSWORD)
        .afterPropertiesSet();
  }

  static void sql(String s) {
    operator.sql(s).fetch().rowsUpdated().block(WAIT);
  }

  @AfterAll
  static void close() {
    if (pool != null) pool.disposeLater().block(WAIT);
  }

  @BeforeEach
  void reset() {
    sql(
        "TRUNCATE"
            + " taska.dispute_commands,taska.dispute_observations,taska.disputes,taska.refund_commands,taska.invoice_refund_requests,"
            + " taska.wire_renewal_notices,taska.wire_renewal_receipts,taska.wire_replacements,taska.wire_return_decisions,taska.unmatched_bank_receipts,taska.wire_assignments,taska.wire_assessments,taska.wire_confirmations,taska.wire_evidence_refinements,taska.wire_receipt_commands,taska.wire_balances,taska.wire_receipt_entries,taska.wire_invoice_routes,"
            + " taska.settlement_case_commands,taska.refunds,taska.settlement_cases,"
            + " taska.invoice_documents,taska.billing_profile_receipts,taska.billing_profiles,taska.change_notices,taska.catalog_subscriber_routes,taska.autopay_authorization_audit,taska.autopay_dispatches,taska.autopay_mandates,taska.payment_reconciliation,taska.payment_attempts,taska.billing_operations,taska.payment_methods,taska.provider_inbox,taska.provider_payment_proofs,taska.provider_pay_routes,taska.provider_ingress_limits,taska.initial_payment_deliveries,taska.payment_settlements,taska.renewal_calendar_assignments,taska.entitlement_snapshots,taska.payment_facts,taska.payment_allocations,taska.invoice_payment_matches,taska.financial_command_receipts,taska.invoices,taska.invoice_lines,taska.invoice_command_receipts,taska.subscription_plan_changes,taska.subscriptions,taska.subscription_periods,taska.subscription_command_receipts,taska.outbox_events,taska.idempotency_records,taska.processed_events");
    sql("UPDATE taska.catalog_notice_scan SET last_tenant_id=NULL WHERE id='plan-terms'");
    sql("ALTER TABLE taska.catalog_plan_versions DISABLE TRIGGER immutable_plan");
    sql("DELETE FROM taska.catalog_plan_versions WHERE version>1");
    sql("ALTER TABLE taska.catalog_plan_versions ENABLE TRIGGER immutable_plan");
    transactions = new TenantTransactionExecutor(pool);
    time = new AtomicReference<>(NOW);
    offline = new AtomicBoolean();
    clock =
        new Clock() {
          public Instant instant() {
            return time.get();
          }

          public java.time.ZoneId getZone() {
            return ZoneOffset.UTC;
          }

          public Clock withZone(java.time.ZoneId z) {
            return this;
          }
        };
    confirmed = new ConcurrentHashMap<>();
    reversed = new ConcurrentHashMap<>();
    owners =
        new ConcurrentHashMap<>(
            Map.of(A.toString(), OWNER_A.toString(), B.toString(), OWNER_B.toString()));
    active = ConcurrentHashMap.newKeySet();
    active.addAll(List.of(OWNER_A.toString(), OWNER_B.toString()));
    readers =
        v -> {
          if (offline.get())
            return Mono.error(
                CatalogErrors.fail(DomainStatus.UNAVAILABLE, "DEPENDENCY_UNAVAILABLE"));
          var c = RpcContextBridge.details(v).getContext();
          boolean admin =
              Set.of(
                          CredentialKind.CREDENTIAL_KIND_WEB_GLOBAL,
                          CredentialKind.CREDENTIAL_KIND_ADMIN_PAT,
                          CredentialKind.CREDENTIAL_KIND_ADMIN_OAUTH)
                      .contains(c.getCredentialKind())
                  && ADMIN.toString().equals(v.actorId());
          return Mono.just(
              admin
                  || (v.actorId().equals(owners.get(v.tenantId()))
                      && active.contains(v.actorId())
                      && c.getMembershipGeneration().equals("1")));
        };
    evidence =
        new SettlementEvidenceAuthority() {
          public Mono<CoverageEvidence> confirmed(DatabaseClient ignored, UUID tenant, UUID id) {
            return offline.get()
                ? Mono.error(CatalogErrors.fail(DomainStatus.UNAVAILABLE, "DEPENDENCY_UNAVAILABLE"))
                : Mono.justOrEmpty(confirmed.get(id));
          }

          public Mono<RevocationEvidence> reversed(DatabaseClient ignored, UUID tenant, UUID id) {
            return offline.get()
                ? Mono.error(CatalogErrors.fail(DomainStatus.UNAVAILABLE, "DEPENDENCY_UNAVAILABLE"))
                : Mono.justOrEmpty(reversed.get(id));
          }
        };
    store =
        new SubscriptionStore(
            transactions,
            readers,
            evidence,
            clock,
            new PeriodCursor(Base64.getEncoder().encodeToString(new byte[32]), clock));
  }

  @AfterEach
  void scopeDoesNotLeak() {
    var row =
        db.sql(
                "SELECT current_user::text role,NULLIF(current_setting('app.tenant_id',true),'')"
                    + " tenant,NULLIF(current_setting('app.actor_id',true),'') actor")
            .fetch()
            .one()
            .block(WAIT);
    assertEquals("taska_billing_app", row.get("role"));
    assertEquals(null, row.get("tenant"));
    assertEquals(null, row.get("actor"));
    assertEquals(
        0L,
        db.sql("SELECT count(*) n FROM taska.subscriptions")
            .map((r, m) -> r.get("n", Long.class))
            .one()
            .block(WAIT));
  }

  TrustedTenantContext human(UUID actor, UUID tenant, String action) {
    return TrustedTenantContext.newBuilder()
        .setActorUserId(actor.toString())
        .setTenantId(tenant.toString())
        .setActorGeneration("1")
        .setMembershipGeneration("1")
        .setCredentialKind(CredentialKind.CREDENTIAL_KIND_WEB_TENANT)
        .setSessionId(
            UUID.nameUUIDFromBytes(
                    actor.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8))
                .toString())
        .setIssuerService("api-gateway")
        .setAudienceService("billing-service")
        .setAction(action)
        .addScopes("read")
        .build();
  }

  TrustedTenantContext worker(UUID tenant, String action, String issuer) {
    return TrustedTenantContext.newBuilder()
        .setTenantId(tenant.toString())
        .setActorGeneration("1")
        .setCredentialKind(CredentialKind.CREDENTIAL_KIND_SERVICE)
        .setIssuerService(issuer)
        .setAudienceService("billing-service")
        .setAction(action)
        .addScopes("write")
        .build();
  }

  <T> Mono<T> asWorker(UUID tenant, String action, String issuer, Mono<T> work) {
    return RegistryTestContext.withClaims(worker(tenant, action, issuer), work);
  }

  Mono<Subscription> init(UUID tenant, UUID plan, String key) {
    return asWorker(
        tenant, "initializeSubscription", "tenant-service", store.initialize(tenant, plan, key));
  }

  Mono<Subscription> grant(UUID tenant, UUID proof, String key) {
    return asWorker(
        tenant, "applySubscriptionCoverage", "billing-service", store.grant(tenant, proof, key));
  }

  Mono<Subscription> revoke(UUID tenant, UUID proof, String key) {
    return asWorker(
        tenant, "revokeSubscriptionCoverage", "billing-service", store.revoke(tenant, proof, key));
  }

  Subscription get(UUID actor, UUID tenant) {
    return RegistryTestContext.withClaims(
            human(actor, tenant, "getSubscription"),
            store.get(
                GetSubscriptionRpcRequest.newBuilder().setTenantId(tenant.toString()).build()))
        .block(WAIT);
  }

  Mono<Subscription> get(TrustedTenantContext claims, UUID target) {
    return RegistryTestContext.withClaims(
        claims,
        store.get(GetSubscriptionRpcRequest.newBuilder().setTenantId(target.toString()).build()));
  }

  SubscriptionPeriodPage periods(UUID actor, UUID tenant, int size, String token) {
    var p = PageRequest.newBuilder().setLimit(size);
    if (token != null) p.setCursor(token);
    return RegistryTestContext.withClaims(
            human(actor, tenant, "listSubscriptionPeriods"),
            store.periods(
                ListSubscriptionPeriodsRpcRequest.newBuilder()
                    .setTenantId(tenant.toString())
                    .setPage(p)
                    .build()))
        .block(WAIT);
  }

  UUID proof(UUID tenant, UUID invoice, UUID fact, Instant start, Instant end) {
    InvoiceTestFixtures.ensure(operator, tenant, invoice, PAID);
    UUID key = UUID.randomUUID();
    confirmed.put(
        key,
        new CoverageEvidence(
            tenant,
            invoice,
            fact,
            PAID,
            UUID.randomUUID(),
            start,
            end,
            31,
            LocalTime.of(12, 34, 56),
            start,
            PaymentSource.PSP,
            List.of()));
    return key;
  }

  UUID proof(UUID tenant, Instant start, Instant end) {
    return proof(tenant, UUID.randomUUID(), UUID.randomUUID(), start, end);
  }

  UUID reverse(CoverageEvidence e) {
    UUID key = UUID.randomUUID();
    reversed.put(key, new RevocationEvidence(e.tenantId(), e.invoiceId(), e.financialFactId()));
    return key;
  }

  static void rejects(DomainStatus status, String code, Mono<?> work) {
    var e = assertThrows(DomainException.class, () -> work.block(WAIT));
    assertEquals(status, e.getStatus());
    assertEquals(code, e.getDetails().get("code"));
  }

  static long count(String table) {
    return operator
        .sql("SELECT count(*) n FROM taska." + table)
        .map((r, m) -> r.get("n", Long.class))
        .one()
        .block(WAIT);
  }

  static Map<String, Object> header(UUID tenant) {
    return operator
        .sql("SELECT * FROM taska.subscriptions WHERE tenant_id=:t")
        .bind("t", tenant)
        .fetch()
        .one()
        .block(WAIT);
  }

  @Test
  void concurrentProvisionCallsUseOneReceiptAndRejectDifferentPlan() {
    UUID operation = UUID.randomUUID();
    var results =
        Flux.range(0, 12)
            .flatMap(
                i ->
                    asWorker(
                        A,
                        "initializeSubscription",
                        "tenant-service",
                        store.provision(A, PAID, operation)),
                12)
            .collectList()
            .block(WAIT);
    assertEquals(1, results.stream().distinct().count());
    assertEquals(1, count("subscriptions"));
    assertEquals(1, count("subscription_command_receipts"));
    assertEquals(2, count("outbox_events"));
    assertThrows(
        DomainException.class,
        () ->
            asWorker(
                    A,
                    "initializeSubscription",
                    "tenant-service",
                    store.provision(A, FREE, operation))
                .block(WAIT));
    assertThrows(
        DomainException.class,
        () ->
            asWorker(
                    A,
                    "initializeSubscription",
                    "tenant-service",
                    store.provision(A, FREE, UUID.randomUUID()))
                .block(WAIT));
    assertEquals(1, count("subscription_command_receipts"));
    assertEquals(PAID.toString(), get(OWNER_A, A).getPlanVersionId());
  }

  @Test
  void acceptedHistoricalPlanRemainsUsableButNewOfferResolutionRejectsIt() {
    UUID next = UUID.randomUUID();
    sql(
        "INSERT INTO taska.catalog_plan_versions SELECT"
            + " (jsonb_populate_record(NULL::taska.catalog_plan_versions,to_jsonb(p)||jsonb_build_object('id','"
            + next
            + "','version',2))).* FROM taska.catalog_plan_versions p WHERE id='"
            + PAID
            + "'");
    var current = new BillingCatalog(db, tx, null);
    var claims =
        worker(A, "resolvePublishedPlan", "tenant-service").toBuilder()
            .addScopes("read")
            .addScopes("catalog:resolve")
            .build();
    assertThrows(
        DomainException.class,
        () ->
            RegistryTestContext.withClaims(
                    claims,
                    current.resolve(
                        ru.taska.api.b2b.v1.ResolvePublishedPlanRpcRequest.newBuilder()
                            .setPlanVersionId(PAID.toString())
                            .build()))
                .block(WAIT));
    assertEquals(
        PAID.toString(),
        asWorker(
                A,
                "initializeSubscription",
                "tenant-service",
                store.provision(A, PAID, UUID.randomUUID()))
            .block(WAIT)
            .getPlanVersionId());
  }

  @Test
  void provisioningAccountRetriesHaveOneRowAndRejectAlteredInputOrUntrustedCaller() {
    UUID operation = UUID.randomUUID();
    var first =
        asWorker(A, "initializeSubscription", "tenant-service", store.provision(A, PAID, operation))
            .block(WAIT);
    assertEquals(
        ru.taska.api.b2b.v1.ProvisionedBillingAccount.Mode.MODE_AWAITING_PAYMENT, first.getMode());
    assertEquals(
        first,
        asWorker(A, "initializeSubscription", "tenant-service", store.provision(A, PAID, operation))
            .block(WAIT));
    assertThrows(
        DomainException.class,
        () ->
            asWorker(
                    A,
                    "initializeSubscription",
                    "tenant-service",
                    store.provision(A, FREE, operation))
                .block(WAIT));
    assertThrows(
        DomainException.class,
        () ->
            asWorker(
                    B, "initializeSubscription", "api-gateway", store.provision(B, FREE, operation))
                .block(WAIT));
    var free =
        asWorker(B, "initializeSubscription", "tenant-service", store.provision(B, FREE, operation))
            .block(WAIT);
    assertEquals(ru.taska.api.b2b.v1.ProvisionedBillingAccount.Mode.MODE_FREE, free.getMode());
    assertEquals(2, count("subscriptions"));
    assertEquals(0, count("subscription_periods"));
    assertFalse(get(OWNER_A, A).hasPaidThrough());
    assertFalse(get(OWNER_B, B).hasPaidThrough());
  }

  @Test
  void freeAndAwaitingPaymentAreDistinctWithoutFabricatedCoverage() {
    init(A, FREE, "free").block(WAIT);
    init(B, PAID, "paid").block(WAIT);
    assertEquals("FREE", header(A).get("mode"));
    assertEquals("AWAITING_PAYMENT", header(B).get("mode"));
    for (var s : List.of(get(OWNER_A, A), get(OWNER_B, B))) {
      assertFalse(s.hasPaidThrough());
      assertFalse(s.hasCurrentPeriodId());
      assertEquals(Subscription.AutopayStateValue.AUTOPAY_STATE_DISABLED, s.getAutopayState());
    }
    assertEquals(0, count("subscription_periods"));
    assertEquals(0, periods(OWNER_B, B, 0, null).getItemsCount());
  }

  @Test
  void initializationRacesHaveOneSubscriptionAndNoPeriod() {
    var results =
        Flux.range(0, 8)
            .flatMap(i -> init(A, PAID, "init-" + i).subscribeOn(Schedulers.parallel()))
            .collectList()
            .block(WAIT);
    assertEquals(1, results.stream().map(Subscription::getVersion).distinct().count());
    assertEquals(1, count("subscriptions"));
    assertEquals(2, count("outbox_events"));
    assertEquals(0, count("subscription_periods"));
  }

  @Test
  void retryAndConflictPreserveState() {
    var first = init(A, PAID, "same").block(WAIT);
    assertEquals(first, init(A, PAID, "same").block(WAIT));
    rejects(DomainStatus.ALREADY_EXISTS, "IDEMPOTENCY_CONFLICT", init(A, FREE, "same"));
    rejects(DomainStatus.FAILED_PRECONDITION, "INVALID_STATE", init(A, FREE, "different"));
    assertEquals(PAID.toString(), get(OWNER_A, A).getPlanVersionId());
    assertEquals(1, count("subscription_command_receipts"));
  }

  @Test
  void noEvidenceAndOfflineAdaptersCannotGrantPaidTime() {
    init(A, PAID, "init").block(WAIT);
    rejects(
        DomainStatus.FAILED_PRECONDITION,
        "PAYMENT_PENDING",
        grant(A, UUID.randomUUID(), "pending"));
    offline.set(true);
    rejects(
        DomainStatus.UNAVAILABLE, "DEPENDENCY_UNAVAILABLE", grant(A, UUID.randomUUID(), "offline"));
    assertEquals("1", header(A).get("version").toString());
    assertEquals(0, count("subscription_periods"));
    assertEquals(1, count("subscription_command_receipts"));
  }

  @Test
  void confirmedCoverageIsOncePerInvoiceAcrossConcurrentCommands() {
    init(A, PAID, "init").block(WAIT);
    UUID proof = proof(A, NOW, Instant.parse("2026-02-28T12:34:56Z"));
    var results =
        Flux.range(0, 8)
            .flatMap(i -> grant(A, proof, "grant-" + i).subscribeOn(Schedulers.parallel()))
            .collectList()
            .block(WAIT);
    assertEquals(
        Set.of("2"),
        results.stream()
            .map(Subscription::getVersion)
            .collect(java.util.stream.Collectors.toSet()));
    assertEquals(1, count("subscription_periods"));
    assertEquals(4, count("outbox_events"));
    assertEquals("2026-02-28T12:34:56Z", get(OWNER_A, A).getPaidThrough());
  }

  @Test
  void duplicateInvoiceWithAnotherSourceDoesNotGrantSecondMonth() {
    init(A, PAID, "init").block(WAIT);
    UUID invoice = UUID.randomUUID();
    UUID first = proof(A, invoice, UUID.randomUUID(), NOW, Instant.parse("2026-02-28T12:34:56Z"));
    grant(A, first, "first").block(WAIT);
    UUID second = proof(A, invoice, UUID.randomUUID(), NOW, Instant.parse("2026-02-28T12:34:56Z"));
    rejects(DomainStatus.ALREADY_EXISTS, "IDEMPOTENCY_CONFLICT", grant(A, second, "second"));
    assertEquals(1, count("subscription_periods"));
    assertEquals("2", get(OWNER_A, A).getVersion());
  }

  @Test
  void invalidForeignEvidenceRollsBackWithoutStateChanges() {
    init(A, PAID, "init").block(WAIT);
    UUID proof = proof(B, NOW, Instant.parse("2026-02-28T12:34:56Z"));
    rejects(DomainStatus.INVALID_ARGUMENT, "VALIDATION_FAILED", grant(A, proof, "foreign"));
    assertEquals(0, count("subscription_periods"));
    assertEquals("1", get(OWNER_A, A).getVersion());
  }

  @Test
  void earlyRenewalKeepsCurrentTermsUntilExactUtcBoundary() {
    init(A, PAID, "init").block(WAIT);
    Instant feb = Instant.parse("2026-02-28T12:34:56Z"),
        mar = Instant.parse("2026-03-31T12:34:56Z");
    UUID first = proof(A, NOW, feb), next = proof(A, feb, mar);
    grant(A, first, "first").block(WAIT);
    grant(A, next, "next").block(WAIT);
    assertEquals(feb.toString(), get(OWNER_A, A).getPaidThrough());
    assertEquals(
        confirmed.get(first).activationOperationId().toString(),
        get(OWNER_A, A).getCurrentPeriodId());
    time.set(feb);
    assertEquals(mar.toString(), get(OWNER_A, A).getPaidThrough());
    assertEquals(31, get(OWNER_A, A).getAnchorDay());
    time.set(mar);
    assertEquals(mar.toString(), get(OWNER_A, A).getPaidThrough());
    assertFalse(time.get().isBefore(Instant.parse(get(OWNER_A, A).getPaidThrough())));
  }

  @Test
  void financialSnapshotDoesNotFollowNewCatalogPublication() {
    init(A, PAID, "init").block(WAIT);
    UUID proof = proof(A, NOW, Instant.parse("2026-02-28T12:34:56Z"));
    grant(A, proof, "grant").block(WAIT);
    String snapshot =
        operator
            .sql("SELECT terms_snapshot::text s FROM taska.subscription_periods")
            .map((r, m) -> r.get("s", String.class))
            .one()
            .block(WAIT);
    sql(
        "INSERT INTO"
            + " taska.catalog_plan_versions(id,plan_code,version,name,price_minor,currency,currency_exponent,period,max_projects,max_members,max_storage_bytes,max_tasks_per_project,features,published_at)"
            + " SELECT"
            + " gen_random_uuid(),plan_code,2,'Changed',9900,currency,currency_exponent,period,99,99,max_storage_bytes,max_tasks_per_project,features,now()"
            + " FROM taska.catalog_plan_versions WHERE plan_code='PAID' AND version=1");
    assertEquals(
        snapshot,
        operator
            .sql("SELECT terms_snapshot::text s FROM taska.subscription_periods")
            .map((r, m) -> r.get("s", String.class))
            .one()
            .block(WAIT));
    assertTrue(snapshot.contains("2000"));
    assertEquals(PAID.toString(), get(OWNER_A, A).getPlanVersionId());
  }

  @Test
  void d251RevokesWholeLinkedCoverageAndDoesNotResurrectOnRetry() {
    init(A, PAID, "init").block(WAIT);
    UUID p = proof(A, NOW, Instant.parse("2026-02-28T12:34:56Z"));
    grant(A, p, "paid").block(WAIT);
    UUID r = reverse(confirmed.get(p));
    var revoked = revoke(A, r, "loss").block(WAIT);
    assertFalse(revoked.hasPaidThrough());
    assertEquals("PAID", header(A).get("mode"));
    assertEquals(
        "REVOKED",
        operator
            .sql("SELECT status FROM taska.subscription_periods")
            .map((row, m) -> row.get("status", String.class))
            .one()
            .block(WAIT));
    assertEquals(revoked, revoke(A, r, "loss").block(WAIT));
    assertFalse(grant(A, p, "another-delivery").block(WAIT).hasPaidThrough());
    assertEquals(1, count("subscription_periods"));
  }

  @Test
  void oldOrDuplicateFinancialLossDoesNotRevokeIndependentNewCoverage() {
    init(A, PAID, "init").block(WAIT);
    UUID old = proof(A, NOW, Instant.parse("2026-02-28T12:34:56Z"));
    grant(A, old, "old").block(WAIT);
    time.set(NOW.plusSeconds(3600));
    UUID newer = proof(A, time.get(), Instant.parse("2026-02-28T13:34:56Z"));
    grant(A, newer, "new").block(WAIT);
    UUID r = reverse(confirmed.get(old));
    var result = revoke(A, r, "loss").block(WAIT);
    assertEquals(
        confirmed.get(newer).activationOperationId().toString(), result.getCurrentPeriodId());
    assertEquals("2026-02-28T13:34:56Z", result.getPaidThrough());
    assertEquals(result.getVersion(), revoke(A, r, "duplicate-loss").block(WAIT).getVersion());
    assertEquals(
        SubscriptionPeriod.StateValue.STATE_GRANTED,
        periods(OWNER_A, A, 100, null).getItems(0).getState());
  }

  @Test
  void newFullPaymentAfterRevocationStartsAnIndependentFullMonth() {
    init(A, PAID, "init").block(WAIT);
    UUID old = proof(A, NOW, Instant.parse("2026-02-28T12:34:56Z"));
    grant(A, old, "old").block(WAIT);
    revoke(A, reverse(confirmed.get(old)), "loss").block(WAIT);
    time.set(Instant.parse("2026-02-10T15:00:00Z"));
    UUID next = proof(A, time.get(), Instant.parse("2026-03-10T15:00:00Z"));
    var e = confirmed.get(next);
    confirmed.put(
        next,
        new CoverageEvidence(
            A,
            e.invoiceId(),
            e.financialFactId(),
            PAID,
            e.activationOperationId(),
            e.startsAt(),
            e.endsAt(),
            10,
            LocalTime.of(15, 0),
            e.startsAt(),
            PaymentSource.WIRE,
            List.of()));
    var sub = grant(A, next, "new-full-payment").block(WAIT);
    assertEquals("2026-03-10T15:00:00Z", sub.getPaidThrough());
    assertEquals(10, sub.getAnchorDay());
    assertEquals(2, count("subscription_periods"));
  }

  @Test
  void explicitSupersedeIsScopedAndAtomic() {
    init(A, PAID, "init").block(WAIT);
    UUID old = proof(A, NOW, Instant.parse("2026-02-28T12:34:56Z"));
    grant(A, old, "old").block(WAIT);
    UUID next = proof(A, NOW.plusSeconds(60), Instant.parse("2026-02-28T12:35:56Z"));
    var e = confirmed.get(next);
    confirmed.put(
        next,
        new CoverageEvidence(
            A,
            e.invoiceId(),
            e.financialFactId(),
            PAID,
            e.activationOperationId(),
            e.startsAt(),
            e.endsAt(),
            31,
            e.anchorTimeUtc(),
            e.confirmedAt(),
            e.source(),
            List.of(confirmed.get(old).activationOperationId())));
    rejects(DomainStatus.FAILED_PRECONDITION, "INVALID_STATE", grant(A, next, "new"));
    assertEquals(
        confirmed.get(old).activationOperationId().toString(),
        get(OWNER_A, A).getCurrentPeriodId());
    time.set(e.startsAt());
    grant(A, next, "new").block(WAIT);
    assertEquals(
        "SUPERSEDED",
        operator
            .sql("SELECT status FROM taska.subscription_periods WHERE id=:id")
            .bind("id", confirmed.get(old).activationOperationId())
            .map((r, m) -> r.get("status", String.class))
            .one()
            .block(WAIT));
  }

  @Test
  void outerSettlementRollbackRestoresVersionPeriodAndOutbox() {
    init(A, PAID, "init").block(WAIT);
    UUID p = proof(A, NOW, Instant.parse("2026-02-28T12:34:56Z"));
    var work =
        transactions.execute(
            client ->
                store
                    .grant(A, p, "rollback")
                    .then(Mono.error(new IllegalStateException("fixture rollback"))));
    assertThrows(
        IllegalStateException.class,
        () -> asWorker(A, "applySubscriptionCoverage", "billing-service", work).block(WAIT));
    assertEquals("1", get(OWNER_A, A).getVersion());
    assertEquals(0, count("subscription_periods"));
    assertEquals(2, count("outbox_events"));
    assertEquals(1, count("subscription_command_receipts"));
    grant(A, p, "rollback").block(WAIT);
    assertEquals("2", get(OWNER_A, A).getVersion());
  }

  @Test
  void outboxFailureRollsBackCoverageAndReceipt() {
    init(A, PAID, "init").block(WAIT);
    UUID p = proof(A, NOW, Instant.parse("2026-02-28T12:34:56Z"));
    sql(
        "CREATE FUNCTION taska.fixture_fail() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE"
            + " EXCEPTION 'fixture'; END $$");
    sql(
        "CREATE TRIGGER fixture_fail BEFORE INSERT ON taska.outbox_events FOR EACH ROW EXECUTE"
            + " FUNCTION taska.fixture_fail()");
    try {
      assertThrows(RuntimeException.class, () -> grant(A, p, "retry").block(WAIT));
      assertEquals(0, count("subscription_periods"));
      assertEquals("1", header(A).get("version").toString());
    } finally {
      sql("DROP TRIGGER fixture_fail ON taska.outbox_events");
      sql("DROP FUNCTION taska.fixture_fail()");
    }
    grant(A, p, "retry").block(WAIT);
    assertEquals(1, count("subscription_periods"));
  }

  @Test
  void ordinaryTenantAdminAndFormerOwnerCannotReadFinancialData() {
    init(A, PAID, "init").block(WAIT);
    rejects(
        DomainStatus.PERMISSION_DENIED,
        "OWNER_REQUIRED",
        get(human(OTHER, A, "getSubscription"), A));
    owners.put(A.toString(), OTHER.toString());
    rejects(
        DomainStatus.PERMISSION_DENIED,
        "OWNER_REQUIRED",
        get(human(OWNER_A, A, "getSubscription"), A));
    active.add(OTHER.toString());
    assertEquals(A.toString(), get(OTHER, A).getTenantId());
    active.remove(OTHER.toString());
    rejects(
        DomainStatus.PERMISSION_DENIED,
        "OWNER_REQUIRED",
        get(human(OTHER, A, "getSubscription"), A));
  }

  @Test
  void tenantSetAdministrativeReadDoesNotBecomePlatformScope() {
    init(A, PAID, "a").block(WAIT);
    init(B, PAID, "b").block(WAIT);
    var admin =
        human(ADMIN, A, "getSubscription").toBuilder()
            .setCredentialKind(CredentialKind.CREDENTIAL_KIND_ADMIN_PAT)
            .clearSessionId()
            .setCredentialId(UUID.randomUUID().toString())
            .setGrantId(UUID.randomUUID().toString())
            .setGrantGeneration("1")
            .setAdministrativeScope(
                AdminScope.newBuilder()
                    .setKind(AdminScope.KindValue.KIND_TENANT_SET)
                    .addTenantIds(A.toString()))
            .setAdministrativeLevel(AdminGrant.LevelValue.LEVEL_READ)
            .build();
    assertEquals(A.toString(), get(admin, A).block(WAIT).getTenantId());
    rejects(
        DomainStatus.PERMISSION_DENIED,
        "SCOPE_DENIED",
        get(admin.toBuilder().setTenantId(B.toString()).build(), B));
    var ordinary =
        human(ADMIN, A, "getSubscription").toBuilder()
            .setCredentialKind(CredentialKind.CREDENTIAL_KIND_USER_PAT)
            .setCredentialId(UUID.randomUUID().toString())
            .build();
    rejects(DomainStatus.PERMISSION_DENIED, "OWNER_REQUIRED", get(ordinary, A));
  }

  @Test
  void scopePurposeAndMissingAuthorityAreDeniedBeforeData() {
    init(A, PAID, "init").block(WAIT);
    rejects(
        DomainStatus.UNAUTHENTICATED,
        "AUTHENTICATION_REQUIRED",
        store.get(GetSubscriptionRpcRequest.newBuilder().setTenantId(A.toString()).build()));
    rejects(
        DomainStatus.PERMISSION_DENIED,
        "TENANT_MISMATCH",
        get(human(OWNER_A, A, "getSubscription"), B));
    rejects(DomainStatus.PERMISSION_DENIED, "TENANT_MISMATCH", get(human(OWNER_A, A, "other"), A));
    rejects(
        DomainStatus.PERMISSION_DENIED,
        "SCOPE_DENIED",
        get(human(OWNER_A, A, "getSubscription").toBuilder().clearScopes().build(), A));
    rejects(
        DomainStatus.PERMISSION_DENIED,
        "SCOPE_DENIED",
        get(
            human(OWNER_A, A, "getSubscription").toBuilder().clearMembershipGeneration().build(),
            A));
    offline.set(true);
    rejects(
        DomainStatus.UNAVAILABLE,
        "DEPENDENCY_UNAVAILABLE",
        get(human(OWNER_A, A, "getSubscription"), A));
  }

  @Test
  void readWithoutCursorKeyDoesNotDisableSubscriptionGet() {
    init(A, PAID, "init").block(WAIT);
    var noCursor =
        new SubscriptionStore(transactions, readers, evidence, clock, new PeriodCursor("", clock));
    assertEquals(
        A.toString(),
        RegistryTestContext.withClaims(
                human(OWNER_A, A, "getSubscription"),
                noCursor.get(
                    GetSubscriptionRpcRequest.newBuilder().setTenantId(A.toString()).build()))
            .block(WAIT)
            .getTenantId());
    rejects(
        DomainStatus.UNAVAILABLE,
        "POLICY_NOT_CONFIGURED",
        RegistryTestContext.withClaims(
            human(OWNER_A, A, "listSubscriptionPeriods"),
            noCursor.periods(
                ListSubscriptionPeriodsRpcRequest.newBuilder().setTenantId(A.toString()).build())));
  }

  @Test
  void periodPaginationIncludesRevokedHistoryAndInvalidatesChangedGeneration() {
    init(A, PAID, "init").block(WAIT);
    UUID first = proof(A, NOW, Instant.parse("2026-02-28T12:34:56Z")),
        second =
            proof(A, Instant.parse("2026-02-28T12:34:56Z"), Instant.parse("2026-03-31T12:34:56Z"));
    grant(A, first, "one").block(WAIT);
    grant(A, second, "two").block(WAIT);
    var page = periods(OWNER_A, A, 1, null);
    assertTrue(page.hasNextCursor());
    assertEquals(
        confirmed.get(second).activationOperationId().toString(), page.getItems(0).getId());
    assertEquals(
        confirmed.get(first).activationOperationId().toString(),
        periods(OWNER_A, A, 1, page.getNextCursor()).getItems(0).getId());
    assertThrows(DomainException.class, () -> periods(OWNER_A, A, 2, page.getNextCursor()));
    assertThrows(DomainException.class, () -> periods(OWNER_A, A, 1, page.getNextCursor() + "x"));
    revoke(A, reverse(confirmed.get(first)), "loss").block(WAIT);
    assertThrows(DomainException.class, () -> periods(OWNER_A, A, 1, page.getNextCursor()));
    assertEquals(2, periods(OWNER_A, A, 0, null).getItemsCount());
    assertThrows(DomainException.class, () -> periods(OWNER_A, A, 101, null));
    assertThrows(DomainException.class, () -> periods(OWNER_A, A, -1, null));
  }

  @Test
  void actualRuntimeRlsAndCompositeReferencesRejectForeignTenant() {
    init(A, PAID, "a").block(WAIT);
    init(B, PAID, "b").block(WAIT);
    UUID pb = proof(B, NOW, Instant.parse("2026-02-28T12:34:56Z"));
    grant(B, pb, "grant-b").block(WAIT);
    var foreign =
        transactions.execute(
            client ->
                client
                    .sql("SELECT count(*) n FROM taska.subscription_periods WHERE tenant_id=:t")
                    .bind("t", B)
                    .map((r, m) -> r.get("n", Long.class))
                    .one());
    assertEquals(0L, asWorker(A, "fixture", "billing-service", foreign).block(WAIT));
    var cross =
        transactions.execute(
            client ->
                client
                    .sql("UPDATE taska.subscriptions SET current_period_id=:p WHERE tenant_id=:t")
                    .bind("p", confirmed.get(pb).activationOperationId())
                    .bind("t", A)
                    .fetch()
                    .rowsUpdated());
    assertThrows(
        RuntimeException.class, () -> asWorker(A, "fixture", "billing-service", cross).block(WAIT));
    assertEquals(null, header(A).get("current_period_id"));
  }

  @Test
  void periodTimesTermsAndTerminalStatusCannotBeRewritten() {
    init(A, PAID, "init").block(WAIT);
    UUID p = proof(A, NOW, Instant.parse("2026-02-28T12:34:56Z"));
    grant(A, p, "grant").block(WAIT);
    for (String mutation :
        List.of(
            "UPDATE taska.subscription_periods SET ends_at=ends_at+interval '1 day'",
            "UPDATE taska.subscription_periods SET terms_snapshot='{}'::jsonb",
            "DELETE FROM taska.subscription_periods")) {
      var work = transactions.execute(client -> client.sql(mutation).fetch().rowsUpdated());
      assertThrows(
          RuntimeException.class,
          () -> asWorker(A, "fixture", "billing-service", work).block(WAIT));
    }
    revoke(A, reverse(confirmed.get(p)), "loss").block(WAIT);
    var revive =
        transactions.execute(
            client ->
                client
                    .sql("UPDATE taska.subscription_periods SET status='GRANTED'")
                    .fetch()
                    .rowsUpdated());
    assertThrows(
        RuntimeException.class,
        () -> asWorker(A, "fixture", "billing-service", revive).block(WAIT));
    assertFalse(get(OWNER_A, A).hasPaidThrough());
  }

  @Test
  void internalCommandsRequireExactVerifiedServicePurposeAndTenant() {
    rejects(
        DomainStatus.UNAUTHENTICATED,
        "AUTHENTICATION_REQUIRED",
        store.initialize(A, PAID, "missing"));
    rejects(
        DomainStatus.PERMISSION_DENIED,
        "TENANT_MISMATCH",
        asWorker(
            A, "initializeSubscription", "tenant-service", store.initialize(B, PAID, "foreign")));
    rejects(
        DomainStatus.PERMISSION_DENIED,
        "SCOPE_DENIED",
        asWorker(
            A, "initializeSubscription", "api-gateway", store.initialize(A, PAID, "wrong-issuer")));
    rejects(
        DomainStatus.PERMISSION_DENIED,
        "SCOPE_DENIED",
        RegistryTestContext.withClaims(
            human(OWNER_A, A, "initializeSubscription").toBuilder().addScopes("write").build(),
            store.initialize(A, PAID, "user")));
    assertEquals(0, count("subscriptions"));
  }

  @Test
  void invalidPeriodAndFreePlanEvidenceCannotCreateCoverage() {
    init(A, PAID, "init").block(WAIT);
    UUID key = proof(A, NOW, NOW);
    rejects(DomainStatus.INVALID_ARGUMENT, "VALIDATION_FAILED", grant(A, key, "invalid-time"));
    UUID free = proof(A, NOW, Instant.parse("2026-02-28T12:34:56Z"));
    var e = confirmed.get(free);
    confirmed.put(
        free,
        new CoverageEvidence(
            A,
            e.invoiceId(),
            e.financialFactId(),
            FREE,
            e.activationOperationId(),
            e.startsAt(),
            e.endsAt(),
            e.anchorDay(),
            e.anchorTimeUtc(),
            e.confirmedAt(),
            e.source(),
            List.of()));
    rejects(DomainStatus.FAILED_PRECONDITION, "INVALID_STATE", grant(A, free, "free-evidence"));
    assertEquals(0, count("subscription_periods"));
    assertEquals("1", header(A).get("version").toString());
  }

  @Test
  void periodCursorBindsSessionTenantAndCurrentFinancialPermission() {
    init(A, PAID, "a").block(WAIT);
    init(B, PAID, "b").block(WAIT);
    grant(A, proof(A, NOW, Instant.parse("2026-02-28T12:34:56Z")), "one").block(WAIT);
    grant(
            A,
            proof(A, Instant.parse("2026-02-28T12:34:56Z"), Instant.parse("2026-03-31T12:34:56Z")),
            "two")
        .block(WAIT);
    String token = periods(OWNER_A, A, 1, null).getNextCursor();
    var req =
        ListSubscriptionPeriodsRpcRequest.newBuilder()
            .setTenantId(A.toString())
            .setPage(PageRequest.newBuilder().setLimit(1).setCursor(token))
            .build();
    rejects(
        DomainStatus.INVALID_ARGUMENT,
        "VALIDATION_FAILED",
        RegistryTestContext.withClaims(
            human(OWNER_A, A, "listSubscriptionPeriods").toBuilder()
                .setSessionId(UUID.randomUUID().toString())
                .build(),
            store.periods(req)));
    assertThrows(DomainException.class, () -> periods(OWNER_B, B, 1, token));
    active.remove(OWNER_A.toString());
    rejects(
        DomainStatus.PERMISSION_DENIED,
        "OWNER_REQUIRED",
        RegistryTestContext.withClaims(
            human(OWNER_A, A, "listSubscriptionPeriods"), store.periods(req)));
  }

  @Test
  void realMtlsReadRpcsRecheckOwnerAndPrimaryCoverage(
      @org.junit.jupiter.api.io.TempDir java.nio.file.Path certs) throws Exception {
    init(A, PAID, "init").block(WAIT);
    UUID payment = proof(A, NOW, Instant.parse("2026-02-28T12:34:56Z"));
    grant(A, payment, "grant").block(WAIT);
    planCommands();
    BillingCatalogIntegrationTest.openssl(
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
        "/CN=tenant-test-ca");
    for (String name : List.of("api-gateway", "billing-service")) {
      BillingCatalogIntegrationTest.openssl(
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
      BillingCatalogIntegrationTest.openssl(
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

    var pair = java.security.KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
    var keys =
        new ru.taska.security.tenant.RpcContextSecurity.Keys() {
          public ru.taska.security.tenant.RpcContextSecurity.SigningKey signingKey(String issuer) {
            return new ru.taska.security.tenant.RpcContextSecurity.SigningKey(
                "fixture", pair.getPrivate());
          }

          public java.security.PublicKey verificationKey(String issuer, String kid) {
            return issuer.equals("api-gateway") && kid.equals("fixture") ? pair.getPublic() : null;
          }
        };
    var consumed = ConcurrentHashMap.<String>newKeySet();
    ru.taska.security.tenant.RpcContextSecurity.ReplayGuard replay =
        (issuer, jti, until) -> Mono.just(consumed.add(issuer + ":" + jti));
    var online = new AtomicBoolean(true);
    ru.taska.security.tenant.RpcContextSecurity.Authority authority =
        (ctx, rpc, policy) ->
            Mono.just(online.get() && ctx.getContext().getIssuerService().equals("api-gateway"));
    var sender =
        new ru.taska.security.tenant.RpcContextSecurity(
            "api-gateway", Clock.systemUTC(), keys, replay, authority);
    var receiver =
        new ru.taska.security.tenant.RpcContextSecurity(
            "billing-service", Clock.systemUTC(), keys, replay, authority);
    var beans = new org.springframework.beans.factory.support.DefaultListableBeanFactory();
    beans.registerSingleton("security", receiver);
    var interceptor =
        new BillingConfiguration()
            .registrySecurity(
                beans.getBeanProvider(ru.taska.security.tenant.RpcContextSecurity.class), "test");
    var server =
        io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder.forAddress(
                new java.net.InetSocketAddress("127.0.0.1", 0))
            .sslContext(
                io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts.forServer(
                        certs.resolve("billing-service.crt").toFile(),
                        certs.resolve("billing-service.key").toFile())
                    .trustManager(certs.resolve("ca.crt").toFile())
                    .clientAuth(io.grpc.netty.shaded.io.netty.handler.ssl.ClientAuth.REQUIRE)
                    .build())
            .addService(
                io.grpc.ServerInterceptors.intercept(
                    new BillingCatalogRpc(
                        org.mockito.Mockito.mock(BillingCatalog.class),
                        store,
                        org.mockito.Mockito.mock(InvoiceStore.class),
                        changes),
                    interceptor))
            .build()
            .start();
    var channel =
        io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder.forAddress(
                "localhost", server.getPort())
            .sslContext(
                io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts.forClient()
                    .trustManager(certs.resolve("ca.crt").toFile())
                    .keyManager(
                        certs.resolve("api-gateway.crt").toFile(),
                        certs.resolve("api-gateway.key").toFile())
                    .build())
            .build();
    try {
      var plain =
          ru.taska.api.b2b.v1.BillingServiceGrpc.newBlockingStub(channel)
              .withDeadlineAfter(10, TimeUnit.SECONDS);
      var req =
          GetSubscriptionRpcRequest.newBuilder()
              .setTenantId(A.toString())
              .setContext(wire(OWNER_A, A, "getSubscription"))
              .build();
      assertEquals(
          io.grpc.Status.Code.UNAUTHENTICATED,
          assertThrows(io.grpc.StatusRuntimeException.class, () -> plain.getSubscription(req))
              .getStatus()
              .getCode());
      String rpc =
          ru.taska.api.b2b.v1.BillingServiceGrpc.getGetSubscriptionMethod().getFullMethodName();
      var meta =
          BillingCatalogIntegrationTest.signed(
              sender,
              req,
              new ru.taska.security.tenant.RpcContextSecurity.Policy(true, false),
              rpc);
      var stub =
          plain.withInterceptors(io.grpc.stub.MetadataUtils.newAttachHeadersInterceptor(meta));
      assertTrue(stub.getSubscription(req).hasPaidThrough());
      assertEquals(
          io.grpc.Status.Code.UNAUTHENTICATED,
          assertThrows(
                  io.grpc.StatusRuntimeException.class,
                  () -> stub.getSubscription(req.toBuilder().setTenantId(B.toString()).build()))
              .getStatus()
              .getCode());
      var history =
          ListSubscriptionPeriodsRpcRequest.newBuilder()
              .setTenantId(A.toString())
              .setContext(wire(OWNER_A, A, "listSubscriptionPeriods"))
              .build();
      rpc =
          ru.taska.api.b2b.v1.BillingServiceGrpc.getListSubscriptionPeriodsMethod()
              .getFullMethodName();
      assertEquals(
          1,
          plain
              .withInterceptors(
                  io.grpc.stub.MetadataUtils.newAttachHeadersInterceptor(
                      BillingCatalogIntegrationTest.signed(
                          sender,
                          history,
                          new ru.taska.security.tenant.RpcContextSecurity.Policy(true, false),
                          rpc)))
              .listSubscriptionPeriods(history)
              .getItemsCount());

      var cancel =
          CancelSubscriptionRenewalRpcRequest.newBuilder()
              .setTenantId(A.toString())
              .setContext(
                  wire(OWNER_A, A, "cancelSubscriptionRenewal").toBuilder()
                      .setContext(
                          wire(OWNER_A, A, "cancelSubscriptionRenewal").getContext().toBuilder()
                              .addScopes("write")))
              .setPayload(ConfirmedAction.newBuilder().setConfirmed(true))
              .setMutation(
                  MutationOptions.newBuilder()
                      .setExpectedVersion(get(OWNER_A, A).getVersion())
                      .setIdempotencyKey("rpc-cancel"))
              .build();
      var cancelStub =
          plain.withInterceptors(
              io.grpc.stub.MetadataUtils.newAttachHeadersInterceptor(
                  BillingCatalogIntegrationTest.signed(
                      sender,
                      cancel,
                      new ru.taska.security.tenant.RpcContextSecurity.Policy(true, true),
                      BillingServiceGrpc.getCancelSubscriptionRenewalMethod()
                          .getFullMethodName())));
      var stopped = cancelStub.cancelSubscriptionRenewal(cancel);
      assertTrue(stopped.getRenewalCancelled());
      assertTrue(stopped.hasPaidThrough());
      assertEquals(
          io.grpc.Status.Code.UNAUTHENTICATED,
          assertThrows(
                  io.grpc.StatusRuntimeException.class,
                  () -> cancelStub.cancelSubscriptionRenewal(cancel))
              .getStatus()
              .getCode());
      var resume =
          ResumeSubscriptionRenewalRpcRequest.newBuilder()
              .setTenantId(A.toString())
              .setContext(
                  wire(OWNER_A, A, "resumeSubscriptionRenewal").toBuilder()
                      .setContext(
                          wire(OWNER_A, A, "resumeSubscriptionRenewal").getContext().toBuilder()
                              .addScopes("write")))
              .setMutation(
                  MutationOptions.newBuilder()
                      .setExpectedVersion(stopped.getVersion())
                      .setIdempotencyKey("rpc-resume"))
              .build();
      assertFalse(
          plain
              .withInterceptors(
                  io.grpc.stub.MetadataUtils.newAttachHeadersInterceptor(
                      BillingCatalogIntegrationTest.signed(
                          sender,
                          resume,
                          new ru.taska.security.tenant.RpcContextSecurity.Policy(true, true),
                          BillingServiceGrpc.getResumeSubscriptionRenewalMethod()
                              .getFullMethodName())))
              .resumeSubscriptionRenewal(resume)
              .getRenewalCancelled());

      revoke(A, reverse(confirmed.get(payment)), "loss").block(WAIT);
      assertFalse(stub.getSubscription(req).hasPaidThrough());

      var select =
          selection(FREE, "rpc-free", get(OWNER_A, A).getVersion()).toBuilder()
              .setContext(
                  wire(OWNER_A, A, "changeSubscriptionPlan").toBuilder()
                      .setContext(
                          wire(OWNER_A, A, "changeSubscriptionPlan").getContext().toBuilder()
                              .addScopes("write")))
              .build();
      assertEquals(
          FREE.toString(),
          plain
              .withInterceptors(
                  io.grpc.stub.MetadataUtils.newAttachHeadersInterceptor(
                      BillingCatalogIntegrationTest.signed(
                          sender,
                          select,
                          new ru.taska.security.tenant.RpcContextSecurity.Policy(true, true),
                          BillingServiceGrpc.getChangeSubscriptionPlanMethod()
                              .getFullMethodName())))
              .changeSubscriptionPlan(select)
              .getSubscription()
              .getPlanVersionId());

      active.remove(OWNER_A.toString());
      assertEquals(
          io.grpc.Status.Code.PERMISSION_DENIED,
          assertThrows(io.grpc.StatusRuntimeException.class, () -> stub.getSubscription(req))
              .getStatus()
              .getCode());
      active.add(OWNER_A.toString());
      online.set(false);
      assertEquals(
          io.grpc.Status.Code.PERMISSION_DENIED,
          assertThrows(io.grpc.StatusRuntimeException.class, () -> stub.getSubscription(req))
              .getStatus()
              .getCode());
    } finally {
      channel.shutdownNow().awaitTermination(10, TimeUnit.SECONDS);
      server.shutdownNow().awaitTermination(10, TimeUnit.SECONDS);
    }
  }

  private ru.taska.api.b2b.v1.RequestContext wire(UUID actor, UUID tenant, String action) {
    Instant now = Instant.now();
    return ru.taska.api.b2b.v1.RequestContext.newBuilder()
        .setHeader(
            ru.taska.api.common.v1.Header.newBuilder().setRequestId(UUID.randomUUID().toString()))
        .setContext(
            human(actor, tenant, action).toBuilder()
                .setIssuedAt(now.toString())
                .setExpiresAt(now.plusSeconds(30).toString())
                .setAssertionId(UUID.randomUUID().toString())
                .setContextVersion(1))
        .build();
  }

  // Confirmed facts below are the explicit TAS-354 fake settlement port; no PSP E2E is claimed.
  SubscriptionPlanChanges changes;
  Map<UUID, FreeProof> freeDecisions;
  Set<UUID> freeOwners;
  AtomicBoolean loseFreeReply, denyFree, abortAfterFree;

  void planCommands() {
    freeDecisions = new ConcurrentHashMap<>();
    freeOwners = ConcurrentHashMap.newKeySet();
    loseFreeReply = new AtomicBoolean();
    denyFree = new AtomicBoolean();
    abortAfterFree = new AtomicBoolean();
    changes =
        new SubscriptionPlanChanges(
            store,
            (context, command) -> {
              if (offline.get())
                return Mono.error(
                    CatalogErrors.fail(DomainStatus.UNAVAILABLE, "DEPENDENCY_UNAVAILABLE"));
              if (command != Command.RECOVER_FREE
                  && !context.actorId().equals(owners.get(context.tenantId())))
                return Mono.error(
                    CatalogErrors.fail(DomainStatus.PERMISSION_DENIED, "OWNER_REQUIRED"));
              return Mono.just(new Grant(UUID.fromString(owners.get(context.tenantId())), 1));
            },
            new FreeAuthority() {
              public Mono<FreeProof> admit(UUID t, UUID op, UUID owner, long version) {
                return Mono.defer(
                    () -> {
                      var old = freeDecisions.get(op);
                      if (old != null) return Mono.just(old);
                      if (denyFree.get() || !freeOwners.add(owner))
                        return Mono.error(
                            CatalogErrors.fail(
                                DomainStatus.FAILED_PRECONDITION, "FREE_ELIGIBILITY_USED"));
                      var proof = new FreeProof(t, op, owner, version);
                      freeDecisions.put(op, proof);
                      if (abortAfterFree.getAndSet(false))
                        return Mono.error(
                            CatalogErrors.fail(DomainStatus.ABORTED, "VERSION_CONFLICT"));
                      return loseFreeReply.getAndSet(false)
                          ? Mono.error(
                              CatalogErrors.fail(
                                  DomainStatus.UNAVAILABLE, "FREE_ADMISSION_UNAVAILABLE"))
                          : Mono.just(proof);
                    });
              }

              public Mono<FreeProof> accepted(UUID t, UUID op, UUID owner, long version) {
                return Mono.justOrEmpty(freeDecisions.get(op))
                    .switchIfEmpty(
                        Mono.error(
                            CatalogErrors.fail(
                                DomainStatus.NOT_FOUND, "FREE_ADMISSION_NOT_FOUND")));
              }

              public Mono<FreeProof> cancel(UUID t, UUID op, UUID owner, long version) {
                return Mono.fromSupplier(
                    () ->
                        freeDecisions.computeIfAbsent(
                            op, k -> new FreeProof(t, op, owner, version, false)));
              }
            },
            clock);
  }

  UUID plan(long price) {
    UUID id = UUID.randomUUID();
    String code = "P" + id.toString().replace("-", "").toUpperCase();
    sql("INSERT INTO taska.catalog_plans(plan_code,kind) VALUES('" + code + "','PAID')");
    sql(
        "INSERT INTO taska.catalog_plan_versions SELECT"
            + " (jsonb_populate_record(NULL::taska.catalog_plan_versions,to_jsonb(p)||jsonb_build_object('id','"
            + id
            + "','plan_code','"
            + code
            + "','price_minor',"
            + price
            + "))).* FROM taska.catalog_plan_versions p WHERE id='"
            + PAID
            + "'");
    return id;
  }

  Entitlement rights() {
    var entitlements = new EntitlementStore(transactions, readers::allowed, clock);
    return RegistryTestContext.withClaims(
            human(OWNER_A, A, "getEntitlement"),
            entitlements.get(
                GetEntitlementRpcRequest.newBuilder().setTenantId(A.toString()).build()))
        .block(WAIT);
  }

  UUID paid() {
    init(A, PAID, "init").block(WAIT);
    UUID fact = proof(A, NOW, Instant.parse("2026-02-28T12:34:56Z"));
    grant(A, fact, "first").block(WAIT);
    planCommands();
    return fact;
  }

  ChangeSubscriptionPlanRpcRequest selection(UUID target, String key, String version) {
    return ChangeSubscriptionPlanRpcRequest.newBuilder()
        .setTenantId(A.toString())
        .setPayload(
            ChangePlanRequest.newBuilder()
                .setPlanVersionId(target.toString())
                .setConfirmed(true)
                .setCurrency(ChangePlanRequest.CurrencyValue.CURRENCY_EUR)
                .setPaymentMethod(ChangePlanRequest.PaymentMethodValue.PAYMENT_METHOD_PSP))
        .setMutation(
            MutationOptions.newBuilder().setIdempotencyKey(key).setExpectedVersion(version))
        .build();
  }

  Mono<PlanChange> change(ChangeSubscriptionPlanRpcRequest request) {
    return RegistryTestContext.withClaims(
        human(OWNER_A, A, "changeSubscriptionPlan").toBuilder().addScopes("write").build(),
        changes.change(request));
  }

  PlanChange select(UUID target, String key) {
    return change(selection(target, key, get(OWNER_A, A).getVersion())).block(WAIT);
  }

  UUID settled(
      PlanChange change, UUID target, Instant success, Instant confirmation, PaymentSource source) {
    UUID invoice = UUID.randomUUID(),
        fact = UUID.randomUUID(),
        op = UUID.fromString(change.getOperationId());
    InvoiceTestFixtures.ensure(operator, A, invoice, target, op, "PLAN_CHANGE");
    var proof =
        asWorker(
                A,
                "applySubscriptionCoverage",
                "billing-service",
                transactions.execute(
                    client ->
                        PlanCoveragePolicy.evidence(
                            client,
                            new PlanPayment(A, op, invoice, fact, source, success, confirmation),
                            clock.instant())))
            .block(WAIT);
    UUID lookup = UUID.randomUUID();
    confirmed.put(lookup, proof);
    return lookup;
  }

  Mono<Subscription> renewal(boolean cancel, String key, String version) {
    String action = cancel ? "cancelSubscriptionRenewal" : "resumeSubscriptionRenewal";
    var options =
        MutationOptions.newBuilder().setIdempotencyKey(key).setExpectedVersion(version).build();
    return RegistryTestContext.withClaims(
        human(OWNER_A, A, action).toBuilder().addScopes("write").build(),
        cancel
            ? changes.cancel(
                CancelSubscriptionRenewalRpcRequest.newBuilder()
                    .setTenantId(A.toString())
                    .setPayload(ConfirmedAction.newBuilder().setConfirmed(true))
                    .setMutation(options)
                    .build())
            : changes.resume(
                ResumeSubscriptionRenewalRpcRequest.newBuilder()
                    .setTenantId(A.toString())
                    .setMutation(options)
                    .build()));
  }

  @Test
  void freeOnlyRejectsPaidSelectionWithoutChangingSubscriptionOrHistory() {
    init(A, FREE, "free").block(WAIT);
    init(B, PAID, "historical").block(WAIT);
    var before = get(OWNER_A, A);
    var historical = get(OWNER_B, B);
    long events = count("outbox_events");
    long receipts = count("subscription_command_receipts");
    store =
        new SubscriptionStore(
            transactions,
            readers,
            evidence,
            clock,
            new PeriodCursor(Base64.getEncoder().encodeToString(new byte[32]), clock),
            store.entitlements(),
            true);
    planCommands();

    rejects(
        DomainStatus.NOT_FOUND,
        "RESOURCE_NOT_FOUND",
        change(selection(PAID, "blocked", before.getVersion())));
    assertEquals(before, get(OWNER_A, A));
    assertEquals(historical, get(OWNER_B, B));
    assertEquals(0, count("subscription_plan_changes"));
    assertEquals(receipts, count("subscription_command_receipts"));
    assertEquals(events, count("outbox_events"));
    assertEquals(PlanChange.EffectValue.EFFECT_IMMEDIATE, select(FREE, "same").getEffect());
  }

  @Test
  void immediateFreeSealsEveryOldPeriodAndOldCoverageReceiptsCannotRevivePaid() {
    UUID original = paid();
    var request = selection(FREE, "free", get(OWNER_A, A).getVersion());
    var free = change(request).block(WAIT);
    assertEquals(PlanChange.EffectValue.EFFECT_IMMEDIATE, free.getEffect());
    assertEquals(FREE.toString(), free.getSubscription().getPlanVersionId());
    assertFalse(free.getSubscription().hasPaidThrough());
    assertFalse(
        rights().getRestrictionsList().contains(RestrictionCode.RESTRICTION_CODE_PAYMENT_EXPIRED));
    assertEquals(
        "SUPERSEDED", periods(OWNER_A, A, 100, null).getItems(0).getState().name().substring(6));
    assertEquals(FREE.toString(), grant(A, original, "first").block(WAIT).getPlanVersionId());
    assertEquals(FREE.toString(), grant(A, original, "new-key").block(WAIT).getPlanVersionId());
    assertEquals(free, change(request).block(WAIT));
    assertEquals(1, freeOwners.size());
    assertEquals(1, count("subscription_periods"));
    var newPayment = select(PAID, "return");
    assertEquals(PlanChange.EffectValue.EFFECT_AFTER_PAYMENT, newPayment.getEffect());
    assertEquals(FREE.toString(), get(OWNER_A, A).getPlanVersionId());
    time.set(Instant.parse("2026-02-04T10:00:00Z"));
    var proof = settled(newPayment, PAID, time.get(), time.get(), PaymentSource.PSP);
    var activated = grant(A, proof, "new-full-payment").block(WAIT);
    assertEquals("2026-03-04T10:00:00Z", activated.getPaidThrough());
    assertEquals(4, activated.getAnchorDay());
    assertEquals(activated, grant(A, proof, "another-key").block(WAIT));
  }

  @Test
  void cheaperPlanWaitsForFullFactThenStartsNewMonthWithoutOldRemainder() {
    paid();
    UUID cheap = plan(1000);
    var pending = select(cheap, "cheap");
    assertEquals(PlanChange.EffectValue.EFFECT_AFTER_PAYMENT, pending.getEffect());
    assertEquals(PAID.toString(), get(OWNER_A, A).getPlanVersionId());
    assertEquals(1, count("subscription_periods"));
    Instant succeeded = Instant.parse("2026-02-10T08:00:00Z");
    time.set(succeeded.plusSeconds(60));
    var proof = settled(pending, cheap, succeeded, time.get(), PaymentSource.PSP);
    var result = grant(A, proof, "cheap-confirmed").block(WAIT);
    assertEquals(cheap.toString(), result.getPlanVersionId());
    assertEquals("2026-03-10T08:00:00Z", result.getPaidThrough());
    assertEquals(10, result.getAnchorDay());
    assertEquals(2, count("subscription_periods"));
  }

  @Test
  void wireUsesAdministratorConfirmationTimeAndPreservesCalendarMonthClamp() {
    paid();
    UUID cheap = plan(1000);
    var pending = select(cheap, "wire");
    Instant succeeded = Instant.parse("2026-02-01T10:00:00Z"),
        confirmedAt = Instant.parse("2026-03-31T10:00:00Z");
    time.set(confirmedAt);
    var proof = settled(pending, cheap, succeeded, confirmedAt, PaymentSource.WIRE);
    var result = grant(A, proof, "wire-confirmed").block(WAIT);
    assertEquals("2026-04-30T10:00:00Z", result.getPaidThrough());
    assertEquals(31, result.getAnchorDay());
  }

  @Test
  void higherPlanChangesAtNextPaidBoundaryAndNeverBeforeIt() {
    paid();
    UUID high = plan(4000);
    var pending = select(high, "high");
    assertEquals(PlanChange.EffectValue.EFFECT_NEXT_PERIOD, pending.getEffect());
    assertEquals("2026-02-28T12:34:56Z", pending.getEffectiveAt());
    var proof = settled(pending, high, NOW, NOW, PaymentSource.PSP);
    assertEquals(PAID.toString(), grant(A, proof, "prepaid").block(WAIT).getPlanVersionId());
    assertEquals(high.toString(), get(OWNER_A, A).getScheduledPlanVersionId());
    time.set(Instant.parse(pending.getEffectiveAt()));
    var current = get(OWNER_A, A);
    assertEquals(high.toString(), current.getPlanVersionId());
    assertEquals("2026-03-31T12:34:56Z", current.getPaidThrough());
    assertFalse(current.hasScheduledPlanVersionId());
  }

  @Test
  void unpaidHigherPlanGapStartsFreshMonthAtActualNewPayment() {
    paid();
    UUID high = plan(4000);
    var pending = select(high, "high");
    time.set(Instant.parse("2026-03-02T11:00:00Z"));
    assertTrue(
        rights().getRestrictionsList().contains(RestrictionCode.RESTRICTION_CODE_PAYMENT_EXPIRED));
    var proof = settled(pending, high, time.get(), time.get(), PaymentSource.PSP);
    var current = grant(A, proof, "late").block(WAIT);
    assertEquals("2026-04-02T11:00:00Z", current.getPaidThrough());
    assertEquals(2, current.getAnchorDay());
    assertFalse(
        rights().getRestrictionsList().contains(RestrictionCode.RESTRICTION_CODE_PAYMENT_EXPIRED));
  }

  @Test
  void newSelectionRejectsStalePendingPaymentWithoutChangingRights() {
    paid();
    UUID cheap = plan(1000), other = plan(500);
    var first = select(cheap, "first-choice");
    var proof = settled(first, cheap, NOW, NOW, PaymentSource.PSP);
    select(other, "other-choice");
    rejects(
        DomainStatus.FAILED_PRECONDITION,
        "PLAN_SELECTION_CHANGED",
        grant(A, proof, "stale-payment"));
    assertEquals(PAID.toString(), get(OWNER_A, A).getPlanVersionId());
    assertEquals(1, count("subscription_periods"));
  }

  @Test
  void cancellationAndResumeNeverChangeCoverageOrRestoreAutopayConsent() {
    paid();
    sql("UPDATE taska.subscriptions SET autopay_state='DISABLED' WHERE tenant_id='" + A + "'");
    var before = get(OWNER_A, A);
    var stopped = renewal(true, "stop", before.getVersion()).block(WAIT);
    assertTrue(stopped.getRenewalCancelled());
    assertEquals(before.getPaidThrough(), stopped.getPaidThrough());
    var resumed = renewal(false, "resume", stopped.getVersion()).block(WAIT);
    assertFalse(resumed.getRenewalCancelled());
    assertEquals(Subscription.AutopayStateValue.AUTOPAY_STATE_DISABLED, resumed.getAutopayState());
    assertEquals(0, freeOwners.size());
    assertEquals(1, count("subscription_periods"));
    assertEquals(1, count("invoices"));
    time.set(Instant.parse(before.getPaidThrough()));
    assertEquals(PAID.toString(), get(OWNER_A, A).getPlanVersionId());
    assertEquals(0, freeOwners.size());
  }

  @Test
  void durableAdmissionRecoversLostResponseAndBlocksConflictingCommandsWhileUnknown() {
    paid();
    loseFreeReply.set(true);
    var request = selection(FREE, "lost", get(OWNER_A, A).getVersion());
    rejects(DomainStatus.UNAVAILABLE, "FREE_ADMISSION_UNAVAILABLE", change(request));
    assertEquals(PAID.toString(), get(OWNER_A, A).getPlanVersionId());
    rejects(
        DomainStatus.ABORTED,
        "FREE_TRANSITION_PENDING",
        renewal(true, "stop", get(OWNER_A, A).getVersion()));
    UUID operation = (UUID) header(A).get("active_plan_change_id");
    var claims =
        worker(A, "recoverFreePlanChange", "billing-service").toBuilder()
            .addScopes("plans:recover")
            .addScopes("free:admit")
            .build();
    var recovered =
        RegistryTestContext.withClaims(claims, changes.recoverPendingFree(1).collectList())
            .block(WAIT);
    assertEquals(1, recovered.size());
    var result = recovered.getFirst();
    assertEquals(operation.toString(), result.getOperationId());
    assertTrue(
        RegistryTestContext.withClaims(claims, changes.recoverPendingFree(1).collectList())
            .block(WAIT)
            .isEmpty());
    assertEquals(FREE.toString(), result.getSubscription().getPlanVersionId());
    assertEquals(1, freeOwners.size());
    assertEquals(1, freeDecisions.size());
    assertEquals(result, change(request).block(WAIT));
  }

  @Test
  void definitiveFreeRejectionRestoresPriorPendingSelectionAndItsPaymentFence() {
    paid();
    UUID cheap = plan(1000);
    var pending = select(cheap, "cheap");
    var proof = settled(pending, cheap, NOW, NOW, PaymentSource.PSP);
    long generation = (Long) header(A).get("selection_generation");
    denyFree.set(true);
    var request = selection(FREE, "denied", get(OWNER_A, A).getVersion());
    rejects(DomainStatus.FAILED_PRECONDITION, "FREE_ELIGIBILITY_USED", change(request));
    assertEquals(UUID.fromString(pending.getOperationId()), header(A).get("active_plan_change_id"));
    assertEquals(generation, header(A).get("selection_generation"));
    assertEquals(PAID.toString(), get(OWNER_A, A).getPlanVersionId());
    assertEquals(cheap.toString(), grant(A, proof, "still-valid").block(WAIT).getPlanVersionId());
    rejects(DomainStatus.FAILED_PRECONDITION, "FREE_ELIGIBILITY_USED", change(request));
    assertEquals(0, freeOwners.size());
  }

  @Test
  void planMutationDeniesReadOnlyAndFormerOwnerWithoutLeavingIntent() {
    paid();
    var request = selection(FREE, "denied", get(OWNER_A, A).getVersion());
    rejects(
        DomainStatus.PERMISSION_DENIED,
        "SCOPE_DENIED",
        RegistryTestContext.withClaims(
            human(OWNER_A, A, "changeSubscriptionPlan"), changes.change(request)));
    rejects(
        DomainStatus.PERMISSION_DENIED,
        "OWNER_REQUIRED",
        RegistryTestContext.withClaims(
            human(OTHER, A, "changeSubscriptionPlan").toBuilder().addScopes("write").build(),
            changes.change(request)));
    assertEquals(0, count("subscription_plan_changes"));
    assertEquals(0, freeOwners.size());
  }

  @Test
  void expectedVersionMakesConcurrentChoicesChooseOneWinner() {
    paid();
    UUID first = plan(1000), second = plan(500);
    String version = get(OWNER_A, A).getVersion();
    var outcomes =
        Flux.merge(
                change(selection(first, "one", version)).materialize(),
                change(selection(second, "two", version)).materialize())
            .collectList()
            .block(WAIT);
    assertEquals(1, outcomes.stream().filter(signal -> signal.hasValue()).count());
    assertEquals(1, outcomes.stream().filter(signal -> signal.isOnError()).count());
    assertEquals(1, count("subscription_plan_changes"));
    assertEquals(1, count("subscription_periods"));
  }

  @Test
  void billingOutboxFailureAfterRootAdmissionKeepsPreparedIntentAndRecoversExactlyOnce() {
    paid();
    sql(
        "CREATE FUNCTION taska.fixture_free_fail() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF"
            + " NEW.event_type='SubscriptionPlanChanged' THEN RAISE EXCEPTION 'fixture'; END IF;"
            + " RETURN NEW; END $$");
    sql(
        "CREATE TRIGGER fixture_free_fail BEFORE INSERT ON taska.outbox_events FOR EACH ROW EXECUTE"
            + " FUNCTION taska.fixture_free_fail()");
    var request = selection(FREE, "free-outbox", get(OWNER_A, A).getVersion());
    try {
      assertThrows(RuntimeException.class, () -> change(request).block(WAIT));
    } finally {
      sql("DROP TRIGGER fixture_free_fail ON taska.outbox_events");
      sql("DROP FUNCTION taska.fixture_free_fail()");
    }
    assertEquals(PAID.toString(), get(OWNER_A, A).getPlanVersionId());
    assertEquals(1, freeDecisions.size());
    assertEquals(1, freeOwners.size());
    var completed = change(request).block(WAIT);
    assertEquals(FREE.toString(), completed.getSubscription().getPlanVersionId());
    assertEquals(1, freeOwners.size());
    assertEquals(1, count("subscription_periods"));
    assertEquals(1, count("subscription_plan_changes"));
  }

  // The final Root snapshot remains current for any later request.
  void ownerReads(Grant... snapshots) {
    var read = new java.util.concurrent.atomic.AtomicInteger();
    var policy = new CurrentSubscriptionPolicy(tenant -> Mono.fromSupplier(() -> {
      var grant = snapshots[Math.min(read.getAndIncrement(), snapshots.length - 1)];
      return ru.taska.api.b2b.v1.TenantPaymentState.newBuilder()
          .setTenantId(tenant.toString())
          .setLifecycle(ru.taska.api.b2b.v1.Tenant.LifecycleValue.LIFECYCLE_ACTIVE)
          .setRestrictionVersion("1")
          .setOwnershipTransferPending(false)
          .setOwnerId(grant.owner().toString())
          .setOwnerVersion(Long.toString(grant.ownerVersion()))
          .build();
    }));
    changes = new SubscriptionPlanChanges(store, policy, org.mockito.Mockito.mock(FreeAuthority.class), clock);
  }

  @Test
  void ownerTransferBackBetweenPlanChecksRejectsBothMutationAndStaleReplay() {
    paid();
    var before = get(OWNER_A, A);
    var request = selection(plan(1000), "move", before.getVersion());
    long events = count("outbox_events");
    var original = new Grant(OWNER_A, 1);
    var restored = new Grant(OWNER_A, 3);
    ownerReads(original, restored);
    rejects(DomainStatus.FAILED_PRECONDITION, "INVALID_STATE", change(request));
    assertEquals(before, get(OWNER_A, A));
    assertEquals(0, count("subscription_plan_changes"));
    assertEquals(events, count("outbox_events"));
    var accepted = change(request).block(WAIT);
    assertEquals(1, count("subscription_plan_changes WHERE owner_version=3"));
    long after = count("outbox_events");
    ownerReads(restored, restored, new Grant(OWNER_A, 5));
    rejects(DomainStatus.FAILED_PRECONDITION, "INVALID_STATE", change(request));
    assertEquals(accepted, change(request).block(WAIT));
    assertEquals(1, count("subscription_plan_changes"));
    assertEquals(after, count("outbox_events"));
  }

  @Test
  void selectedAdministratorCannotCarryAPlanChoiceAcrossOwners() {
    paid();
    var before = get(OWNER_A, A);
    var request = selection(plan(1000), "admin-move", before.getVersion());
    var actor = human(ADMIN, A, "changeSubscriptionPlan");
    var admin = actor.toBuilder().setCredentialKind(CredentialKind.CREDENTIAL_KIND_WEB_GLOBAL)
        .setCredentialId(actor.getSessionId()).clearMembershipGeneration().addScopes("write")
        .setAdministrativeScope(AdminScope.newBuilder().setKind(AdminScope.KindValue.KIND_TENANT_SET)
            .addTenantIds(A.toString()))
        .setAdministrativeLevel(AdminGrant.LevelValue.LEVEL_MODIFY).build();
    long events = count("outbox_events");
    ownerReads(new Grant(OWNER_A, 1), new Grant(OTHER, 2));
    rejects(DomainStatus.FAILED_PRECONDITION, "INVALID_STATE",
        RegistryTestContext.withClaims(admin, changes.change(request)));
    assertEquals(before, get(OWNER_A, A));
    assertEquals(0, count("subscription_plan_changes"));
    assertEquals(events, count("outbox_events"));
    RegistryTestContext.withClaims(admin, changes.change(request)).block(WAIT);
    assertEquals(1, count("subscription_plan_changes WHERE owner_version=2 AND owner_id='" + OTHER + "'"));
  }

  @Test
  void renewalRechecksOwnerGenerationBeforeWritingAndBeforeReturningAReceipt() {
    paid();
    for (boolean cancel : List.of(true, false)) {
      var before = get(OWNER_A, A);
      String key = cancel ? "stop" : "restart";
      long receipts = count("subscription_command_receipts");
      long events = count("outbox_events");
      ownerReads(new Grant(OWNER_A, 1), new Grant(OWNER_A, 3));
      rejects(DomainStatus.FAILED_PRECONDITION, "INVALID_STATE", renewal(cancel, key, before.getVersion()));
      assertEquals(before, get(OWNER_A, A));
      assertEquals(receipts, count("subscription_command_receipts"));
      assertEquals(events, count("outbox_events"));
      var accepted = renewal(cancel, key, before.getVersion()).block(WAIT);
      assertEquals(cancel, accepted.getRenewalCancelled());
      ownerReads(new Grant(OWNER_A, 3), new Grant(OWNER_A, 5));
      rejects(DomainStatus.FAILED_PRECONDITION, "INVALID_STATE", renewal(cancel, key, before.getVersion()));
      assertEquals(accepted, renewal(cancel, key, before.getVersion()).block(WAIT));
      assertEquals(receipts + 1, count("subscription_command_receipts"));
      String event = cancel ? "SubscriptionRenewalCancelled" : "SubscriptionRenewalResumed";
      assertEquals(1, count("outbox_events WHERE event_type='" + event + "'"));
      // The subscription transition also publishes its entitlement snapshot.
      assertEquals(events + 2, count("outbox_events"));
    }
  }

  @Test
  void historicalChoiceReceiptStillRequiresCurrentOwnerAndExactPayload() {
    paid();
    UUID cheap = plan(1000);
    var request = selection(cheap, "stable", get(OWNER_A, A).getVersion());
    var accepted = change(request).block(WAIT);
    assertEquals(accepted, change(request).block(WAIT));
    rejects(
        DomainStatus.ALREADY_EXISTS,
        "IDEMPOTENCY_CONFLICT",
        change(
            request.toBuilder()
                .setPayload(request.getPayload().toBuilder().setPlanVersionId(FREE.toString()))
                .build()));
    owners.put(A.toString(), OTHER.toString());
    active.add(OTHER.toString());
    rejects(DomainStatus.PERMISSION_DENIED, "OWNER_REQUIRED", change(request));
    assertEquals(1, count("subscription_plan_changes"));
  }

  @Test
  void planInvoiceObligationUsesDurableChoiceAndHasNoGuessedPaidWindow() {
    paid();
    UUID cheap = plan(1000);
    var pending = select(cheap, "cheap");
    var invoice =
        CreateInvoiceRequest.newBuilder()
            .setPlanVersionId(cheap.toString())
            .setPurpose(CreateInvoiceRequest.PurposeValue.PURPOSE_PLAN_CHANGE)
            .setCurrency(CreateInvoiceRequest.CurrencyValue.CURRENCY_EUR)
            .setPaymentMethod(CreateInvoiceRequest.PaymentMethodValue.PAYMENT_METHOD_WIRE)
            .build();
    PlanChangeDependencies.Policy policy = (c, command) -> Mono.just(new Grant(OWNER_A, 1));
    var work =
        transactions.execute(client -> PlanChangeObligations.resolve(client, A, invoice, policy));
    var result =
        RegistryTestContext.withClaims(
                human(OWNER_A, A, "createInvoice").toBuilder().addScopes("write").build(), work)
            .block(WAIT);
    assertEquals(UUID.fromString(pending.getOperationId()), result.operationId());
    assertEquals(cheap, result.planVersionId());
    assertEquals(null, result.periodStartsAt());
    assertEquals(null, result.periodEndsAt());
    assertEquals(1, count("invoices"));
    assertEquals(1, count("subscription_periods"));
  }

  @Test
  void cheaperPlanWithoutPaymentExpiresWithoutCreatingCoverageOrFree() {
    paid();
    UUID cheap = plan(1000);
    select(cheap, "unpaid");
    time.set(Instant.parse("2026-02-28T12:34:56Z"));
    assertEquals(PAID.toString(), get(OWNER_A, A).getPlanVersionId());
    assertTrue(
        rights().getRestrictionsList().contains(RestrictionCode.RESTRICTION_CODE_PAYMENT_EXPIRED));
    assertEquals(1, count("subscription_periods"));
    assertEquals(0, freeOwners.size());
  }

  @Test
  void admittedDecisionWinsWhenCancellationRunsAfterDefinitiveRemoteError() {
    paid();
    abortAfterFree.set(true);
    var result = select(FREE, "root-admitted-before-error");
    assertEquals(FREE.toString(), result.getSubscription().getPlanVersionId());
    assertEquals(1, freeOwners.size());
    assertEquals(1, freeDecisions.size());
    assertTrue(freeDecisions.values().iterator().next().admitted());
  }

  @Test
  void newCoverageCannotSlipBetweenPreparedFreeAndItsCompletion() {
    paid();
    loseFreeReply.set(true);
    rejects(
        DomainStatus.UNAVAILABLE,
        "FREE_ADMISSION_UNAVAILABLE",
        change(selection(FREE, "unknown-free", get(OWNER_A, A).getVersion())));
    UUID renewal = proof(A, NOW, Instant.parse("2026-02-28T12:34:56Z"));
    rejects(DomainStatus.ABORTED, "FREE_TRANSITION_PENDING", grant(A, renewal, "new-coverage"));
    assertEquals(1, count("subscription_periods"));
    var claims =
        worker(A, "recoverFreePlanChange", "billing-service").toBuilder()
            .addScopes("plans:recover")
            .addScopes("free:admit")
            .build();
    var results =
        Flux.merge(
                RegistryTestContext.withClaims(claims, changes.recoverPendingFree(1).collectList()),
                RegistryTestContext.withClaims(claims, changes.recoverPendingFree(1).collectList()))
            .collectList()
            .block(WAIT);
    assertTrue(results.stream().mapToInt(List::size).sum() >= 1);
    assertEquals(1, freeOwners.size());
    assertEquals(FREE.toString(), get(OWNER_A, A).getPlanVersionId());
    rejects(
        DomainStatus.FAILED_PRECONDITION,
        "PLAN_SELECTION_CHANGED",
        grant(A, renewal, "new-coverage"));
    assertEquals(1, count("subscription_periods"));
  }

  @Test
  void usdObligationBindsChoiceAndUnknownCurrencyFailsWithoutNewDocuments() {
    paid();
    UUID cheap = plan(1000);
    var request =
        selection(cheap, "usd", get(OWNER_A, A).getVersion()).toBuilder()
            .setPayload(
                selection(cheap, "usd", get(OWNER_A, A).getVersion()).getPayload().toBuilder()
                    .setCurrency(ChangePlanRequest.CurrencyValue.CURRENCY_USD))
            .build();
    var pending = change(request).block(WAIT);
    var invoice =
        CreateInvoiceRequest.newBuilder()
            .setPlanVersionId(cheap.toString())
            .setPurpose(CreateInvoiceRequest.PurposeValue.PURPOSE_PLAN_CHANGE)
            .setCurrency(CreateInvoiceRequest.CurrencyValue.CURRENCY_USD)
            .setPaymentMethod(CreateInvoiceRequest.PaymentMethodValue.PAYMENT_METHOD_PSP)
            .build();
    PlanChangeDependencies.Policy policy = (c, command) -> Mono.just(new Grant(OWNER_A, 1));
    var claims = human(OWNER_A, A, "createInvoice").toBuilder().addScopes("write").build();
    var obligation =
        RegistryTestContext.withClaims(
                claims,
                transactions.execute(
                    client -> PlanChangeObligations.resolve(client, A, invoice, policy)))
            .block(WAIT);
    assertEquals(UUID.fromString(pending.getOperationId()), obligation.operationId());
    rejects(
        DomainStatus.INVALID_ARGUMENT,
        "VALIDATION_FAILED",
        RegistryTestContext.withClaims(
            claims,
            transactions.execute(
                client ->
                    PlanChangeObligations.resolve(
                        client, A, invoice.toBuilder().setCurrencyValue(999).build(), policy))));
    assertEquals(1, count("invoices"));
    assertEquals(1, count("subscription_periods"));
  }
}
