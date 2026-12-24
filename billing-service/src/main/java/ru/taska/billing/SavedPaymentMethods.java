package ru.taska.billing;

import static ru.taska.billing.CatalogErrors.fail;
import static ru.taska.billing.CatalogErrors.invalid;

import java.net.URI;
import java.time.Clock;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Map;
import java.util.UUID;
import java.util.function.Supplier;
import org.springframework.r2dbc.core.DatabaseClient;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.AutopayOptions;
import ru.taska.api.b2b.v1.AutopayPaymentMethod;
import ru.taska.api.b2b.v1.PaymentMethodRevocation;
import ru.taska.api.b2b.v1.PaymentMethodSetup;
import ru.taska.billing.AutopayDependencies.Grant;
import ru.taska.billing.AutopayDependencies.Use;
import ru.taska.billing.payment.PaymentProvider;
import ru.taska.billing.payment.PaymentProviderRegistry;
import ru.taska.billing.payment.SavedMethodProvider;
import ru.taska.exception.DomainStatus;
import ru.taska.r2dbc.TenantTransactionExecutor;
import ru.taska.security.tenant.VerifiedTenantContext;

/** Привязка не создаёт согласия; приватные идентичности PSP не входят в публичную проекцию. */
public final class SavedPaymentMethods {
  private final SubscriptionStore subscriptions;
  private final TenantTransactionExecutor transactions;
  private final FinancialAccess access;
  private final AutopayDependencies.Policy policy;
  private final PaymentProviderRegistry providers;
  private final Clock clock;

  public SavedPaymentMethods(SubscriptionStore subscriptions, AutopayDependencies.Policy policy,
      PaymentProviderRegistry providers, Clock clock) {
    this.subscriptions = subscriptions;
    this.transactions = subscriptions.transactions();
    this.access = new FinancialAccess(subscriptions.readers());
    this.policy = policy;
    this.providers = providers;
    this.clock = clock;
  }

  private record Observation(AutopayPaymentMethod method, boolean revoked) {}

  public Mono<AutopayOptions> options(UUID tenant) {
    return access.authorize(tenant, "getAutopayOptions", false)
        .flatMap(c -> current(c, Use.OPTIONS).flatMap(g -> adapter(g).flatMap(adapter ->
            transactions.execute(db -> db.sql("SELECT * FROM taska.payment_methods WHERE tenant_id=:t"
                    + " AND owner_id=:o AND owner_version=:v AND status='ACTIVE' AND setup_id IS NOT NULL"
                    + " ORDER BY created_at,id LIMIT 101")
                .bind("t", tenant).bind("o", g.owner()).bind("v", g.ownerVersion())
                .fetch().all().collectList())
            .flatMap(rows -> {
              if (rows.size() > 100) return Mono.error(fail(DomainStatus.RESOURCE_EXHAUSTED, "PAYMENT_METHOD_LIMIT"));
              return Flux.fromIterable(rows).filter(row -> bound(row, g))
                  .concatMap(row -> observe(adapter, g, row).map(active -> new Observation(active ? view(row) : null, !active)))
                  .collectList();
            })
            .flatMap(observed -> {
              var eligible = observed.stream().map(Observation::method).filter(java.util.Objects::nonNull).toList();
              boolean remoteRevoked = observed.stream().anyMatch(Observation::revoked);
              Mono<Boolean> revoked = !eligible.isEmpty() || remoteRevoked ? Mono.just(remoteRevoked)
                  : transactions.execute(db -> db.sql("SELECT EXISTS(SELECT 1 FROM taska.payment_methods WHERE tenant_id=:t"
                          + " AND owner_id=:o AND owner_version=:v AND status='REVOKED' AND setup_id IS NOT NULL"
                          + " AND provider=:p AND merchant_account=:merchant AND provider_environment=:env) AS revoked")
                      .bind("t", tenant).bind("o", g.owner()).bind("v", g.ownerVersion())
                      .bind("p", g.method().provider()).bind("merchant", g.method().merchantAccount())
                      .bind("env", g.method().environment().name())
                      .map((row, metadata) -> row.get("revoked", Boolean.class)).one());
              return revoked.map(wasRevoked -> {
                var out = AutopayOptions.newBuilder().setAvailable(!eligible.isEmpty())
                    .addAllPaymentMethods(eligible).setTermsVersion(g.termsVersion()).setTermsText(g.termsText());
                if (eligible.isEmpty()) out.setUnavailableReason(wasRevoked ? "PAYMENT_METHOD_REVOKED" : "NO_ELIGIBLE_PAYMENT_METHOD");
                return out.build();
              });
            })
            .delayUntil(result -> unchanged(c, Use.OPTIONS, g)))));
  }

  public Mono<PaymentMethodSetup> start(UUID tenant, String key) {
    if (key == null || !key.matches("[A-Za-z0-9._:-]{1,128}")) return Mono.error(invalid());
    return access.authorize(tenant, "createPaymentMethodSetup", true)
        .flatMap(c -> current(c, Use.OPTIONS).flatMap(g -> {
          owner(c, g);
          return adapter(g).flatMap(adapter -> transactions.execute(db ->
              db.sql("INSERT INTO taska.payment_method_setups(id,tenant_id,actor_id,owner_id,owner_version,request_key,"
                      + "provider,merchant_account,provider_environment,merchant_profile_version,state,created_at)"
                      + " VALUES(:id,:t,:a,:o,:v,:key,:p,:m,:e,:profile,'NEW',:now)"
                      + " ON CONFLICT(tenant_id,actor_id,request_key) DO NOTHING")
                  .bind("id", UUID.randomUUID()).bind("t", tenant).bind("a", UUID.fromString(c.actorId()))
                  .bind("o", g.owner()).bind("v", g.ownerVersion()).bind("key", key)
                  .bind("p", g.method().provider()).bind("m", g.method().merchantAccount())
                  .bind("e", g.method().environment().name()).bind("profile", g.method().profileVersion())
                  .bind("now", now()).then()
                  .then(db.sql("SELECT * FROM taska.payment_method_setups WHERE tenant_id=:t AND actor_id=:a AND request_key=:key")
                      .bind("t", tenant).bind("a", UUID.fromString(c.actorId())).bind("key", key).fetch().one()))
              .flatMap(row -> {
                check(row, g);
                UUID operation = (UUID) row.get("id");
                if (row.get("provider_reference") != null)
                  return unchanged(c, Use.OPTIONS, g).thenReturn(setup(row));
                return transactions.execute(db -> db.sql("UPDATE taska.payment_method_setups SET state='SUBMITTED'"
                        + " WHERE tenant_id=:t AND id=:id AND state='NEW'")
                    .bind("t", tenant).bind("id", operation).fetch().rowsUpdated())
                    .flatMap(won -> provider(() -> won == 1
                        ? ((SavedMethodProvider) adapter).begin(g.method().merchant(), owner(g, tenant), operation, "method:" + operation)
                        : ((SavedMethodProvider) adapter).find(g.method().merchant(), owner(g, tenant), operation))
                        .switchIfEmpty(Mono.error(fail(DomainStatus.UNAVAILABLE, "PAYMENT_METHOD_SETUP_UNKNOWN")))
                        .flatMap(result -> {
                          validateLink(adapter, result);
                          return unchanged(c, Use.OPTIONS, g).then(transactions.execute(db ->
                              db.sql("UPDATE taska.payment_method_setups SET provider_reference=:ref,redirect_url=:url,expires_at=:expires,state='READY'"
                                      + " WHERE tenant_id=:t AND id=:id AND provider_reference IS NULL")
                                  .bind("ref", result.reference()).bind("url", result.address())
                                  .bind("expires", result.expiresAt().atOffset(ZoneOffset.UTC))
                                  .bind("t", tenant).bind("id", operation).then()
                                  .then(setupRow(db, tenant, operation)))).map(SavedPaymentMethods::setup);
                        })
                        .onErrorResume(error -> transactions.execute(db -> db.sql("UPDATE taska.payment_method_setups SET state='UNKNOWN'"
                                + " WHERE tenant_id=:t AND id=:id AND provider_reference IS NULL AND state='SUBMITTED'")
                            .bind("t", tenant).bind("id", operation).then()).then(Mono.error(error))));
              }));
        }));
  }

  public Mono<AutopayPaymentMethod> confirm(UUID tenant, UUID operation) {
    return access.authorize(tenant, "confirmPaymentMethodSetup", true)
        .flatMap(c -> current(c, Use.OPTIONS).flatMap(g -> {
          owner(c, g);
          return adapter(g).flatMap(adapter -> transactions.execute(db -> setupRow(db, tenant, operation))
              .flatMap(row -> {
                check(row, g);
                if (row.get("provider_reference") == null)
                  return Mono.error(fail(DomainStatus.FAILED_PRECONDITION, "PAYMENT_METHOD_SETUP_PENDING"));
                return provider(() -> ((SavedMethodProvider) adapter).inspect(g.method().merchant(), owner(g, tenant),
                    operation, row.get("provider_reference").toString()));
              })
              .flatMap(proof -> {
                if (!operation.equals(proof.operation()) || !owner(g, tenant).equals(proof.owner())
                    || !g.method().merchant().equals(proof.merchant()))
                  return Mono.error(fail(DomainStatus.UNAVAILABLE, "PAYMENT_METHOD_EVIDENCE_INVALID"));
                if (proof.state() != SavedMethodProvider.State.ACTIVE || proof.method() == null)
                  return Mono.error(fail(DomainStatus.FAILED_PRECONDITION,
                      proof.state() == SavedMethodProvider.State.REVOKED ? "PAYMENT_METHOD_REVOKED" : "PAYMENT_METHOD_SETUP_PENDING"));
                if (proof.lastFour() == null || !proof.lastFour().matches("[0-9]{4}"))
                  return Mono.error(fail(DomainStatus.UNAVAILABLE, "PAYMENT_METHOD_EVIDENCE_INVALID"));
                return unchanged(c, Use.OPTIONS, g).then(transactions.execute(db ->
                    subscriptions.lock(db, tenant).then(unchanged(c, Use.OPTIONS, g))
                        .then(setupRow(db, tenant, operation))
                        .doOnNext(row -> check(row, g))
                        .then(db.sql("INSERT INTO taska.payment_methods(id,tenant_id,owner_id,owner_version,provider,provider_customer_ref,provider_method_ref,"
                                + "status,created_at,merchant_account,provider_environment,merchant_profile_version,display_name,setup_id)"
                                + " VALUES(:id,:t,:o,:v,:p,:customer,:method,'ACTIVE',:now,:merchant,:env,:profile,:label,:setup)"
                                + " ON CONFLICT DO NOTHING")
                            .bind("id", UUID.randomUUID()).bind("t", tenant).bind("o", g.owner()).bind("v", g.ownerVersion())
                            .bind("p", g.method().provider()).bind("customer", proof.method().customerReference())
                            .bind("method", proof.method().methodReference()).bind("now", now())
                            .bind("merchant", g.method().merchantAccount()).bind("env", g.method().environment().name())
                            .bind("profile", g.method().profileVersion()).bind("label", "Карта •••• " + proof.lastFour()).bind("setup", operation).then())
                        .then(db.sql("SELECT * FROM taska.payment_methods WHERE tenant_id=:t AND setup_id IS NOT NULL"
                                + " AND provider=:p AND merchant_account=:merchant AND provider_environment=:env"
                                + " AND provider_customer_ref=:customer AND provider_method_ref=:method")
                            .bind("t", tenant).bind("p", g.method().provider()).bind("merchant", g.method().merchantAccount())
                            .bind("env", g.method().environment().name()).bind("customer", proof.method().customerReference())
                            .bind("method", proof.method().methodReference()).fetch().one()
                            .switchIfEmpty(Mono.error(fail(DomainStatus.UNAVAILABLE, "PAYMENT_METHOD_EVIDENCE_INVALID"))))
                        .map(row -> { if (!"ACTIVE".equals(row.get("status")) || !bound(row, g)
                            || !proof.method().customerReference().equals(row.get("provider_customer_ref"))
                            || !proof.method().methodReference().equals(row.get("provider_method_ref")))
                            throw fail(DomainStatus.FAILED_PRECONDITION, "PAYMENT_METHOD_REVOKED"); return view(row); })
                        .delayUntil(result -> db.sql("UPDATE taska.payment_method_setups SET state='COMPLETED',redirect_url=NULL,expires_at=NULL"
                                + " WHERE tenant_id=:t AND id=:id AND state<>'COMPLETED'")
                            .bind("t", tenant).bind("id", operation).then())));
              }));
        }));
  }

  public Mono<PaymentMethodRevocation> revoke(UUID tenant, UUID method) {
    return access.authorize(tenant, "revokePaymentMethod", true)
        .flatMap(c -> current(c, Use.REVOKE).flatMap(g -> {
          owner(c, g);
          return transactions.execute(db -> subscriptions.lock(db, tenant)
              .then(unchanged(c, Use.REVOKE, g))
              .then(method(db, tenant, method, true))
              .flatMap(row -> {
                if (!g.owner().equals(row.get("owner_id")) || !Long.valueOf(g.ownerVersion()).equals(row.get("owner_version")))
                  return Mono.error(fail(DomainStatus.NOT_FOUND, "PAYMENT_METHOD_NOT_FOUND"));
                return db.sql("UPDATE taska.payment_methods SET status='REVOKED',revoked_at=:now"
                        + " WHERE tenant_id=:t AND id=:id AND status='ACTIVE'")
                    .bind("now", now()).bind("t", tenant).bind("id", method).then()
                    .then(db.sql("UPDATE taska.subscriptions SET autopay_state='SUSPENDED',version=version+1,updated_at=:now"
                            + " WHERE tenant_id=:t AND autopay_state='CONSENTED' AND EXISTS(SELECT 1 FROM taska.autopay_mandates"
                            + " WHERE tenant_id=:t AND payment_method_id=:id AND state='ACTIVE') RETURNING version,(SELECT id FROM taska.autopay_mandates WHERE tenant_id=:t"
                            + " AND payment_method_id=:id ORDER BY created_subscription_version DESC LIMIT 1) AS mandate_id")
                        .bind("t", tenant).bind("id", method).bind("now", now()).fetch().one()
                        .flatMap(changed -> db.sql("INSERT INTO taska.outbox_events(id,tenant_id,aggregate_type,aggregate_id,aggregate_version,"
                                + "event_type,schema_version,payload,operation_id,status,created_at,attempts)"
                                + " VALUES(:op,:t,'SUBSCRIPTION',:t,:v,'AUTOPAY_INVALIDATED',1,jsonb_build_object('mandateId',CAST(:mandate AS text)),:op,'NEW',:now,0)")
                            .bind("op", UUID.randomUUID()).bind("t", tenant).bind("v", changed.get("version")).bind("mandate", changed.get("mandate_id").toString()).bind("now", now()).then()))
                    .thenReturn(PaymentMethodRevocation.newBuilder().setPaymentMethodId(method.toString()).setState("REVOKED").build());
              }));
        }));
  }

  Mono<Void> verifyConsent(DatabaseClient db, VerifiedTenantContext c, Grant g, UUID id) {
    return method(db, UUID.fromString(c.tenantId()), id, true).flatMap(row -> {
      if (!bound(row, g) || !"ACTIVE".equals(row.get("status")) || row.get("setup_id") == null)
        return Mono.error(fail(DomainStatus.FAILED_PRECONDITION, "PAYMENT_METHOD_REVOKED"));
      return adapter(g).flatMap(adapter -> observe(adapter, g, row))
          .filter(Boolean::booleanValue)
          .switchIfEmpty(Mono.error(fail(DomainStatus.FAILED_PRECONDITION, "PAYMENT_METHOD_REVOKED"))).then();
    });
  }

  private Mono<Grant> current(VerifiedTenantContext c, Use use) {
    return policy.require(c, use, null).timeout(Duration.ofSeconds(5))
        .switchIfEmpty(Mono.error(fail(DomainStatus.UNAVAILABLE, "AUTOPAY_POLICY_NOT_CONFIGURED")));
  }
  private Mono<Void> unchanged(VerifiedTenantContext c, Use use, Grant expected) {
    return access.authorize(UUID.fromString(c.tenantId()), c.action(), !"getAutopayOptions".equals(c.action()))
        .then(current(c, use)).map(now -> {
      if (!now.equals(expected)) throw fail(DomainStatus.ABORTED, "AUTOPAY_AUTHORITY_CHANGED"); return now;
    }).then();
  }
  private Mono<PaymentProvider> adapter(Grant g) {
    if (!g.admissionAllowed() && !g.administrative())
      return Mono.error(fail(DomainStatus.FAILED_PRECONDITION, "AUTOPAY_UNAVAILABLE"));
    return Mono.defer(() -> {
      if (providers == null || g.method() == null)
        return Mono.error(fail(DomainStatus.UNAVAILABLE, "AUTOPAY_PROVIDER_NOT_CONFIGURED"));
      var b = g.method();
      final PaymentProvider adapter;
      try { adapter = providers.require(b.provider(), b.merchant(), b.profileVersion()); }
      catch (ru.taska.billing.payment.ProviderException unsupported) {
        return Mono.error(fail(DomainStatus.FAILED_PRECONDITION, "RECURRING_UNSUPPORTED"));
      }
      if (!(adapter instanceof SavedMethodProvider saved))
        return Mono.error(fail(DomainStatus.FAILED_PRECONDITION, "RECURRING_UNSUPPORTED"));
      return provider(() -> adapter.capabilities(b.merchant()))
          .filter(cap -> cap.recurring() && cap.statusLookup() && cap.signedWebhooks())
          .switchIfEmpty(Mono.error(fail(DomainStatus.FAILED_PRECONDITION, "RECURRING_UNSUPPORTED")))
          .then(provider(() -> saved.recurringReady(b.merchant())))
          .filter(Boolean::booleanValue)
          .switchIfEmpty(Mono.error(fail(DomainStatus.UNAVAILABLE, "AUTOPAY_PROVIDER_UNAVAILABLE")))
          .thenReturn(adapter);
    });
  }

  private Mono<Boolean> observe(PaymentProvider adapter, Grant g, Map<String,Object> row) {
    return provider(() -> ((SavedMethodProvider) adapter).active(g.method().merchant(), owner(g, (UUID) row.get("tenant_id")),
        new PaymentProvider.SavedMethod(row.get("provider_customer_ref").toString(), row.get("provider_method_ref").toString())));
  }
  private static <T> Mono<T> provider(Supplier<Mono<T>> effect) {
    return Mono.defer(effect).timeout(Duration.ofSeconds(5))
        .switchIfEmpty(Mono.error(fail(DomainStatus.UNAVAILABLE, "AUTOPAY_PROVIDER_UNAVAILABLE")))
        .onErrorMap(e -> fail(DomainStatus.UNAVAILABLE, "AUTOPAY_PROVIDER_UNAVAILABLE"));
  }
  private static void validateLink(PaymentProvider adapter, SavedMethodProvider.Setup result) {
    try {
      var u = URI.create(result.address());
      if (!"https".equals(u.getScheme()) || !adapter.hostedDomain().equals(u.getHost())
          || u.getUserInfo() != null || u.getPort() != -1 || result.reference() == null || result.reference().isBlank()
          || result.expiresAt() == null) throw new IllegalArgumentException();
    } catch (RuntimeException invalid) { throw fail(DomainStatus.UNAVAILABLE, "PAYMENT_METHOD_EVIDENCE_INVALID"); }
  }
  private static boolean bound(Map<String,Object> row, Grant g) {
    return g.owner().equals(row.get("owner_id")) && Long.valueOf(g.ownerVersion()).equals(row.get("owner_version"))
        && g.method().provider().equals(row.get("provider")) && g.method().merchantAccount().equals(row.get("merchant_account"))
        && g.method().environment().name().equals(row.get("provider_environment"))
        && row.get("merchant_profile_version") instanceof String profile && !profile.isBlank();
  }
  private static void check(Map<String,Object> row, Grant g) {
    if (!bound(row, g) || !g.method().profileVersion().equals(row.get("merchant_profile_version"))) throw fail(DomainStatus.FAILED_PRECONDITION, "PAYMENT_METHOD_SETUP_CHANGED");
  }
  private static void owner(VerifiedTenantContext c, Grant g) {
    if (!g.owner().toString().equals(c.actorId()))
      throw fail(DomainStatus.PERMISSION_DENIED, "OWNER_REQUIRED");
  }
  private static SavedMethodProvider.Owner owner(Grant g, UUID tenant) {
    return new SavedMethodProvider.Owner(tenant, g.owner(), g.ownerVersion());
  }
  private static Mono<Map<String,Object>> setupRow(DatabaseClient db, UUID tenant, UUID id) {
    return db.sql("SELECT * FROM taska.payment_method_setups WHERE tenant_id=:t AND id=:id")
        .bind("t", tenant).bind("id", id).fetch().one()
        .switchIfEmpty(Mono.error(fail(DomainStatus.NOT_FOUND, "PAYMENT_METHOD_SETUP_NOT_FOUND")));
  }
  private static Mono<Map<String,Object>> method(DatabaseClient db, UUID tenant, UUID id, boolean lock) {
    return db.sql("SELECT * FROM taska.payment_methods WHERE tenant_id=:t AND id=:id" + (lock ? " FOR UPDATE" : ""))
        .bind("t", tenant).bind("id", id).fetch().one()
        .switchIfEmpty(Mono.error(fail(DomainStatus.NOT_FOUND, "PAYMENT_METHOD_NOT_FOUND")));
  }
  private static AutopayPaymentMethod view(Map<String,Object> row) {
    return AutopayPaymentMethod.newBuilder().setPaymentMethodId(row.get("id").toString())
        .setDisplayName(row.get("display_name").toString()).build();
  }
  private static PaymentMethodSetup setup(Map<String,Object> row) {
    var result = PaymentMethodSetup.newBuilder().setSetupId(row.get("id").toString()).setState(row.get("state").toString());
    if (row.get("redirect_url") != null) result.setRedirectUrl(row.get("redirect_url").toString());
    if (row.get("expires_at") != null) result.setExpiresAt(((OffsetDateTime) row.get("expires_at")).toInstant().toString());
    return result.build();
  }
  private OffsetDateTime now() { return clock.instant().atOffset(ZoneOffset.UTC); }
}
