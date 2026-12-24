package ru.taska.billing;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static ru.taska.billing.SubscriptionIntegrationTest.A;
import static ru.taska.billing.SubscriptionIntegrationTest.B;
import static ru.taska.billing.SubscriptionIntegrationTest.OWNER_A;
import static ru.taska.billing.SubscriptionIntegrationTest.WAIT;
import static ru.taska.billing.SubscriptionIntegrationTest.operator;
import static ru.taska.billing.SubscriptionIntegrationTest.sql;

import java.time.Instant;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;
import ru.taska.api.b2b.v1.AutopayConsentRequest;
import ru.taska.api.b2b.v1.AutopayOptions;
import ru.taska.api.b2b.v1.AutopayPaymentMethod;
import ru.taska.api.b2b.v1.CommercialAutopay;
import ru.taska.api.b2b.v1.CommercialEnvironment;
import ru.taska.api.b2b.v1.MerchantConfiguration;
import ru.taska.api.b2b.v1.MerchantConfigurationSnapshot;
import ru.taska.api.b2b.v1.MutationOptions;
import ru.taska.api.b2b.v1.PlatformConfigurationSnapshot;
import ru.taska.api.b2b.v1.PlatformFlag;
import ru.taska.api.b2b.v1.SetAutopayConsentRpcRequest;
import ru.taska.api.b2b.v1.Tenant;
import ru.taska.api.b2b.v1.TenantPaymentState;
import ru.taska.billing.commercial.CommercialDependencies.ConfigurationSource;
import ru.taska.billing.fixtures.OwnedAutopayProvider;
import ru.taska.billing.payment.PaymentProvider;
import ru.taska.billing.payment.PaymentProviderRegistry;
import ru.taska.exception.DomainException;

@Testcontainers
@Timeout(90)
class SavedPaymentMethodsIntegrationTest {
  @Container static final PostgreSQLContainer<?> database = SubscriptionIntegrationTest.pg;
  final InvoiceIntegrationTest fixture = new InvoiceIntegrationTest();
  final AtomicReference<String> version = new AtomicReference<>("1");
  final AtomicBoolean enabled = new AtomicBoolean(true);
  final AtomicBoolean configured = new AtomicBoolean(true);
  final AtomicLong ownerVersion = new AtomicLong(1);
  final AtomicBoolean oldRoot = new AtomicBoolean();
  OwnedAutopayProvider provider;
  SavedPaymentMethods methods;
  SubscriptionStore bindingSubscriptions;
  AutopayStore consent;

  @BeforeAll static void setup() throws Exception { SubscriptionIntegrationTest.setup(); }
  @AfterAll static void close() { SubscriptionIntegrationTest.close(); }
  @AfterEach void noLeak() { fixture.f.scopeDoesNotLeak(); }
  @BeforeEach void reset() {
    fixture.resetInvoices();
    sql("TRUNCATE taska.payment_method_setups CASCADE");
    version.set("1"); ownerVersion.set(1); enabled.set(true); configured.set(true); oldRoot.set(false);
    provider = new OwnedAutopayProvider();
    var merchant = new PaymentProvider.Merchant("owned", PaymentProvider.Environment.TEST);
    var registry = new PaymentProviderRegistry(Map.of(new PaymentProviderRegistry.Identity("stripe", merchant),
        new PaymentProviderRegistry.Registration(provider, Set.of("1", "2", "3", "4"))));
    ConfigurationSource configs = new ConfigurationSource() {
      public Mono<MerchantConfigurationSnapshot> current() { return Mono.just(snapshot()); }
      public Mono<MerchantConfigurationSnapshot> version(String ignored) { return current(); }
    };
    var policy = new ManagedAutopayPolicy(this::root, configs, this::flags, fixture.f.clock, fixture.f.readers);
    bindingSubscriptions = org.mockito.Mockito.spy(fixture.f.store);
    methods = new SavedPaymentMethods(bindingSubscriptions, policy, registry, fixture.f.clock);
    consent = new AutopayStore(fixture.f.store, policy, registry, fixture.f.clock, this::root, methods);
  }

  MerchantConfigurationSnapshot snapshot() {
    var template = CommercialFixtures.profile();
    var config = template.toBuilder().setEnvironment(CommercialEnvironment.COMMERCIAL_ENVIRONMENT_SANDBOX)
        .setStripe(template.getStripe().toBuilder().setMerchantAccount("owned").setEnvironment(CommercialEnvironment.COMMERCIAL_ENVIRONMENT_SANDBOX)
            .setApiKeyReference("secret://sandbox/owned/api").setWebhookKeyReference("secret://sandbox/owned/webhook"));
    if (configured.get()) config.setAutopay(CommercialAutopay.newBuilder().setTermsVersion("test-v1").setTermsText("Тестовые условия, не юридический документ."));
    return MerchantConfigurationSnapshot.newBuilder().setVersion(version.get())
        .setEffectiveAt(Instant.EPOCH.toString()).setConfiguration(config).build();
  }
  Mono<TenantPaymentState> root(UUID tenant) {
    var result = TenantPaymentState.newBuilder().setTenantId(tenant.toString())
        .setOwnerId(fixture.f.owners.get(tenant.toString())).setOwnerVersion(Long.toString(ownerVersion.get()))
        .setLifecycle(Tenant.LifecycleValue.LIFECYCLE_ACTIVE).setRestrictionVersion("1")
        .setOwnershipTransferPending(false);
    if (!oldRoot.get()) result.setFinancialRevocationVersion("0");
    return Mono.just(result.build());
  }
  Mono<PlatformConfigurationSnapshot> flags() {
    var items = new java.util.ArrayList<PlatformFlag>();
    for (String key : ru.taska.configuration.PlatformConfigurationSnapshotCache.keys()) {
      var flag = PlatformFlag.newBuilder().setKey(key).setVersion("1").setOwner("billing-service").setEffectiveAt(Instant.EPOCH.toString());
      if (key.endsWith("_SECONDS")) flag.setType(PlatformFlag.TypeValue.TYPE_DURATION_SECONDS)
          .setIntegerValue("3600").setDefaultIntegerValue("3600").setMinimumValue("1").setMaximumValue("7200");
      else flag.setType(PlatformFlag.TypeValue.TYPE_BOOLEAN).setBooleanValue(enabled.get()).setDefaultBooleanValue(false);
      items.add(flag.build());
    }
    return Mono.just(ru.taska.configuration.PlatformConfigurationSnapshotCache.snapshot(items));
  }

  <T> T as(String action, Mono<T> work) { return fixture.as(action, work).block(WAIT); }
  AutopayOptions options() { return as("getAutopayOptions", methods.options(A)); }
  AutopayPaymentMethod bind() {
    var setup = as("createPaymentMethodSetup", methods.start(A, UUID.randomUUID().toString()));
    var id = UUID.fromString(setup.getSetupId()); provider.approve(id);
    return as("confirmPaymentMethodSetup", methods.confirm(A, id));
  }
  SetAutopayConsentRpcRequest request(AutopayPaymentMethod method, String terms, String key, long v) {
    return SetAutopayConsentRpcRequest.newBuilder().setTenantId(A.toString())
        .setMutation(MutationOptions.newBuilder().setExpectedVersion(Long.toString(v)).setIdempotencyKey(key))
        .setPayload(AutopayConsentRequest.newBuilder().setConsent(true).setConfirmed(true)
            .setPaymentMethodId(method.getPaymentMethodId()).setTermsVersion(terms)).build();
  }
  long count(String where) {
    return operator.sql("SELECT count(*) n FROM taska." + where).map((r,m) -> r.get("n",Long.class)).one().block(WAIT);
  }
  void fails(String code, String action, Mono<?> work) {
    var error = assertThrows(DomainException.class, () -> as(action, work));
    assertEquals(code, error.getDetails().get("code"));
  }

  @Test void firstConsentComesOnlyFromApiBindingAndExactCurrentTerms() {
    var empty = options(); assertFalse(empty.getAvailable());
    assertEquals("NO_ELIGIBLE_PAYMENT_METHOD", empty.getUnavailableReason());
    assertEquals(0, count("payment_methods"));
    var method = bind();
    var available = options(); assertTrue(available.getAvailable());
    assertEquals(method, available.getPaymentMethods(0));
    assertFalse(available.toString().contains("private-"));
    var q = request(method, available.getTermsVersion(), "first", 1);
    var result = as("setAutopayConsent", consent.consent(q));
    assertEquals(result, as("setAutopayConsent", consent.consent(q)));
    assertEquals(1, count("autopay_mandates"));
    assertEquals(1, count("outbox_events WHERE event_type='AUTOPAY_CONSENT_CHANGED'"));
    assertEquals("CONSENTED", operator.sql("SELECT autopay_state FROM taska.subscriptions WHERE tenant_id=:t")
        .bind("t",A).map((r,m) -> r.get("autopay_state",String.class)).one().block(WAIT));
    assertEquals(snapshot().getConfiguration().getAutopay().getTermsText(),
        operator.sql("SELECT consent_text FROM taska.autopay_mandates").map((r,m) -> r.get("consent_text",String.class)).one().block(WAIT));
    var off = q.toBuilder().setMutation(MutationOptions.newBuilder().setIdempotencyKey("off").setExpectedVersion("2"))
        .setPayload(AutopayConsentRequest.newBuilder().setConsent(false).setConfirmed(true)).build();
    configured.set(false); provider.offline = true;
    as("setAutopayConsent", consent.consent(off));
    assertEquals(1, count("autopay_mandates WHERE state='REVOKED'"));
    assertEquals(0, count("subscriptions WHERE renewal_cancelled"));
  }

  @Test void pendingAndLostSetupResponsesAreRecoveredWithoutSecondProviderEffect() {
    provider.loseBeginResponse = true;
    fails("AUTOPAY_PROVIDER_UNAVAILABLE", "createPaymentMethodSetup", methods.start(A,"lost"));
    provider.loseBeginResponse = false;
    var setup = as("createPaymentMethodSetup", methods.start(A,"lost"));
    var id = UUID.fromString(setup.getSetupId());
    fails("PAYMENT_METHOD_SETUP_PENDING", "confirmPaymentMethodSetup", methods.confirm(A,id));
    assertEquals(0, count("payment_methods"));
    provider.approve(id);
    var first = as("confirmPaymentMethodSetup", methods.confirm(A,id));
    assertEquals(first, as("confirmPaymentMethodSetup", methods.confirm(A,id)));
    assertEquals(1, provider.begins.get()); assertEquals(1, count("payment_methods"));
  }

  @Test void staleTermsVersionProviderFailureAndMethodRevocationLeaveNoConsent() {
    var method = bind(); var initial = options();
    version.set("2");
    assertTrue(options().getAvailable());
    assertEquals(method, options().getPaymentMethods(0));
    fails("CONSENT_TERMS_CHANGED", "setAutopayConsent", consent.consent(request(method,initial.getTermsVersion(),"stale",1)));
    provider.offline = true;
    fails("AUTOPAY_PROVIDER_UNAVAILABLE", "getAutopayOptions", methods.options(A));
    provider.offline = false; provider.revoked = true;
    assertFalse(options().getAvailable());
    assertEquals("PAYMENT_METHOD_REVOKED", options().getUnavailableReason());
    fails("PAYMENT_METHOD_REVOKED", "setAutopayConsent", consent.consent(request(method,options().getTermsVersion(),"revoked",1)));
    assertEquals(0, count("autopay_mandates"));
    assertEquals(1, count("subscriptions WHERE tenant_id='" + A + "' AND version=1"));
  }

  @Test void localRevocationIsIrreversibleAndIsolated() {
    var method = bind(); var id = UUID.fromString(method.getPaymentMethodId());
    fails("TENANT_MISMATCH", "getAutopayOptions", methods.options(B));
    as("revokePaymentMethod", methods.revoke(A,id));
    as("revokePaymentMethod", methods.revoke(A,id));
    assertFalse(options().getAvailable());
    var setup = operator.sql("SELECT setup_id FROM taska.payment_methods WHERE id=:id").bind("id",id)
        .map((r,m) -> r.get("setup_id",UUID.class)).one().block(WAIT);
    fails("PAYMENT_METHOD_REVOKED", "confirmPaymentMethodSetup", methods.confirm(A,setup));
    assertEquals("PAYMENT_METHOD_REVOKED", options().getUnavailableReason());
    assertEquals(1, count("payment_methods WHERE status='REVOKED'"));
    assertThrows(Exception.class, () -> sql("UPDATE taska.payment_methods SET owner_version=2"));
    assertFalse(as("getAutopayOptions", fixture.f.transactions.execute(db -> db.sql("SELECT * FROM taska.payment_methods WHERE tenant_id=:t")
        .bind("t",B).fetch().all().collectList())).iterator().hasNext());
  }

  @Test void changedOwnerCannotReplayOrSeePriorMethodAndMissingPolicyStaysClosed() {
    var method = bind(); var shown = options();
    var q = request(method, shown.getTermsVersion(), "owned",1);
    as("setAutopayConsent", consent.consent(q));
    fixture.f.owners.put(A.toString(), UUID.randomUUID().toString());
    fails("OWNER_REQUIRED", "setAutopayConsent", consent.consent(q));
    fails("OWNER_REQUIRED", "getAutopayOptions", methods.options(A));
    fixture.f.owners.put(A.toString(),OWNER_A.toString()); oldRoot.set(true);
    fails("AUTOPAY_ROOT_UNAVAILABLE", "getAutopayOptions", methods.options(A));
    oldRoot.set(false); configured.set(false);
    fails("AUTOPAY_POLICY_NOT_CONFIGURED", "getAutopayOptions", methods.options(A));
    configured.set(true); enabled.set(false);
    fails("AUTOPAY_UNAVAILABLE", "getAutopayOptions", methods.options(A));
  }

  @Test void returningOwnerDoesNotRecoverOldMethodOrOldReceipt() {
    var method = bind();
    var q = request(method, options().getTermsVersion(), "before-transfer", 1);
    as("setAutopayConsent", consent.consent(q));
    ownerVersion.set(3);
    assertFalse(options().getAvailable());
    fails("AUTOPAY_AUTHORITY_CHANGED", "setAutopayConsent", consent.consent(q));
    assertEquals(1, count("autopay_mandates"));
  }

  @Test void staleVersionAndExtraRevocationFieldsCannotCreateEffects() {
    var method = bind(); var q = request(method, options().getTermsVersion(), "stale-version", 2);
    fails("VERSION_CONFLICT", "setAutopayConsent", consent.consent(q));
    fails("VALIDATION_FAILED", "setAutopayConsent", consent.consent(q.toBuilder()
        .setPayload(q.getPayload().toBuilder().setConsent(false)).build()));
    assertEquals(0, count("autopay_mandates"));
    assertEquals(1, count("subscriptions WHERE tenant_id='" + A + "' AND version=1"));
  }

  @Test void newOwnerCanWithdrawConsentWithoutReceivingTheFormerOwnersMethod() {
    var method = bind();
    var initial = as("setAutopayConsent", consent.consent(request(method, options().getTermsVersion(), "previous-owner", 1)));
    var nextOwner = UUID.randomUUID();
    fixture.f.owners.put(A.toString(), nextOwner.toString()); fixture.f.active.add(nextOwner.toString());
    ownerVersion.set(2);
    var off = SetAutopayConsentRpcRequest.newBuilder().setTenantId(A.toString())
        .setMutation(MutationOptions.newBuilder().setExpectedVersion("2").setIdempotencyKey("new-owner-withdrawal"))
        .setPayload(AutopayConsentRequest.newBuilder().setConsent(false).setConfirmed(true)).build();
    var claims = fixture.f.human(nextOwner, A, "setAutopayConsent").toBuilder().addScopes("write").build();
    var result = ru.taska.security.tenant.RegistryTestContext.withClaims(claims, consent.consent(off)).block(WAIT);
    assertNotNull(result); assertEquals(initial.getId(), result.getId());
    assertFalse(result.hasConsentSnapshot()); assertFalse(result.hasConsentChannel());
    assertFalse(result.toString().contains(method.getPaymentMethodId()));
    assertEquals(result, ru.taska.security.tenant.RegistryTestContext.withClaims(claims, consent.consent(off)).block(WAIT));
  }

  @Test
  @SuppressWarnings("unchecked")
  void lossOfAuthorityWhileWaitingForSubscriptionLockDoesNotPersistTheBinding() {
    var setup = as("createPaymentMethodSetup", methods.start(A, "before-lock"));
    var id = UUID.fromString(setup.getSetupId()); provider.approve(id);
    org.mockito.Mockito.doAnswer(invocation -> {
      var actual = (Mono<Map<String,Object>>) invocation.callRealMethod();
      return actual.doOnNext(row -> fixture.f.active.clear());
    }).when(bindingSubscriptions).lock(org.mockito.ArgumentMatchers.any(org.springframework.r2dbc.core.DatabaseClient.class),
        org.mockito.ArgumentMatchers.eq(A));
    fails("OWNER_REQUIRED", "confirmPaymentMethodSetup", methods.confirm(A,id));
    assertEquals(0, count("payment_methods"));
    assertEquals(0, count("autopay_mandates"));
    assertEquals(1, count("subscriptions WHERE tenant_id='" + A + "' AND version=1"));
  }

  @Test void methodRevocationInvalidatesOneActiveMandateAndKeepsItsEventIdentity() {
    var method = bind();
    var result = as("setAutopayConsent", consent.consent(request(method, options().getTermsVersion(), "consent", 1)));
    var id = UUID.fromString(method.getPaymentMethodId());
    as("revokePaymentMethod", methods.revoke(A,id));
    as("revokePaymentMethod", methods.revoke(A,id));
    assertEquals(1, count("subscriptions WHERE tenant_id='" + A + "' AND autopay_state='SUSPENDED' AND version=3"));
    assertEquals(1, count("autopay_mandates WHERE state='REVOKED'"));
    assertEquals(1, count("outbox_events WHERE event_type='AUTOPAY_INVALIDATED' AND payload->>'mandateId'='" + result.getId() + "'"));
  }

  @Test void missingProviderReadinessIsNotAnEmptyListAndProviderErrorsAreRedacted() {
    provider.ready = false;
    fails("AUTOPAY_PROVIDER_UNAVAILABLE", "getAutopayOptions", methods.options(A));
    provider.ready = true; provider.domainFailure = true;
    fails("AUTOPAY_PROVIDER_UNAVAILABLE", "getAutopayOptions", methods.options(A));
    assertEquals(0, count("payment_methods"));
  }

  @Test void membershipRevokedDuringProviderReadStopsTheWrite() {
    var method = bind(); var terms = options().getTermsVersion();
    provider.afterActive = () -> fixture.f.active.clear();
    fails("OWNER_REQUIRED", "setAutopayConsent", consent.consent(request(method, terms, "revoked-during-read", 1)));
    assertEquals(0, count("autopay_mandates"));
    assertEquals(1, count("subscriptions WHERE tenant_id='" + A + "' AND version=1"));
  }

  @Test void concurrentConsentHasOneEffectAndChangedBodyCannotReuseReceipt() {
    var method = bind(); var terms = options().getTermsVersion();
    var first = request(method, terms,"race-a",1); var second = request(method,terms,"race-b",1);
    var results = Flux.merge(fixture.as("setAutopayConsent", consent.consent(first)).subscribeOn(Schedulers.boundedElastic()).materialize(),
        fixture.as("setAutopayConsent", consent.consent(second)).subscribeOn(Schedulers.boundedElastic()).materialize()).collectList().block(WAIT);
    assertNotNull(results); assertEquals(1, results.stream().filter(s -> s.isOnNext()).count());
    assertEquals(1, count("autopay_mandates"));
    // Ключ победителя читается по БД, порядок завершения потоков не задаёт победителя.
    String key = operator.sql("SELECT key FROM taska.idempotency_records WHERE operation_code='setAutopayConsent'")
        .map((r,m) -> r.get("key",String.class)).one().block(WAIT);
    var changed = first.toBuilder().setMutation(first.getMutation().toBuilder().setIdempotencyKey(key))
        .setPayload(first.getPayload().toBuilder().setTermsVersion("another")).build();
    fails("IDEMPOTENCY_CONFLICT", "setAutopayConsent", consent.consent(changed));
  }
}
