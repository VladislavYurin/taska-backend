package ru.taska.billing;

import static ru.taska.billing.CatalogErrors.fail;
import static ru.taska.billing.CatalogErrors.invalid;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Duration;
import java.util.HexFormat;
import java.util.UUID;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.billing.commercial.CommercialReadiness;
import ru.taska.billing.commercial.CommercialReadiness.CheckoutTerms;
import ru.taska.billing.commercial.CommercialReadiness.PaymentAuthorization;
import ru.taska.billing.payment.*;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.r2dbc.TenantTransactionExecutor;
import ru.taska.security.tenant.AdministrativeAccess;
import ru.taska.security.tenant.RpcContextBridge;

@Service
final class HostedCheckouts {
  private final TenantTransactionExecutor transactions;
  private final FinancialAccess access;
  private final CommercialReadiness commercial;
  private final PaymentAttemptCoordinator coordinator;
  private final PaymentProviderRegistry providers;
  private final Clock clock;
  private static final String PROVIDER = "stripe";
  private static final CommercialEnvironment ENVIRONMENT =
      CommercialEnvironment.COMMERCIAL_ENVIRONMENT_SANDBOX;

  @Autowired
  HostedCheckouts(
      SubscriptionStore subscriptions,
      CommercialReadiness commercial,
      ObjectProvider<PaymentAttemptCoordinator> attempts,
      ObjectProvider<PaymentProviderRegistry> providers) {
    this(
        subscriptions.transactions(),
        new FinancialAccess(subscriptions.readers()),
        commercial,
        attempts.getIfAvailable(),
        providers.getIfAvailable(),
        Clock.systemUTC());
  }

  HostedCheckouts(
      TenantTransactionExecutor transactions,
      FinancialAccess access,
      CommercialReadiness commercial,
      PaymentAttemptCoordinator coordinator,
      PaymentProviderRegistry providers,
      Clock clock) {
    this.transactions = transactions;
    this.access = access;
    this.commercial = commercial;
    this.coordinator = coordinator;
    this.providers = providers;
    this.clock = clock;
  }

  private record Bill(PaymentProvider.Invoice invoice, CheckoutTerms terms, boolean initial) {}

  private record Attempt(
      UUID id,
      UUID invoice,
      String target,
      String paymentId,
      String merchant,
      String profile,
      PaymentAttemptStore.State state) {}

  private Mono<UUID> owner(UUID tenant, boolean write) {
    return access
        .authorize(tenant, write ? "createCheckout" : "getCheckout", write)
        .map(
            v -> {
              var c = RpcContextBridge.details(v).getContext();
              if (c.getCredentialKind() != CredentialKind.CREDENTIAL_KIND_WEB_TENANT
                  || AdministrativeAccess.selectedWeb(c))
                throw fail(DomainStatus.PERMISSION_DENIED, "OWNER_REQUIRED");
              return uuid(v.actorId());
            });
  }

  Mono<Checkout> create(CreateCheckoutRpcRequest request) {
    UUID tenant = uuid(request.getTenantId());
    return owner(tenant, true)
        .flatMap(
            actor -> {
              var invoice = uuid(request.getInvoiceId());
              var key = providerKey(tenant, actor, uuid(request.getMutation().getIdempotencyKey()));
              if (!request.getPayload().getConfirmed()) throw invalid();
              String target =
                  switch (request.getPayload().getReturnTarget()) {
                    case RETURN_TARGET_BILLING -> "BILLING";
                    case RETURN_TARGET_CREATION -> "CREATION";
                    default -> throw invalid();
                  };
              return find(tenant, actor, null, key)
                  .flatMap(
                      a -> {
                        if (!invoice.equals(a.invoice()) || !target.equals(a.target()))
                          return Mono.error(
                              fail(DomainStatus.ALREADY_EXISTS, "IDEMPOTENCY_CONFLICT"));
                        if (a.state() == PaymentAttemptStore.State.ACCEPTED)
                          return Mono.<Checkout>empty();
                        if (coordinator == null || a.paymentId() == null) return view(tenant, a);
                        return coordinator.restoreMapping(tenant, a.id())
                            .then(read(tenant, actor, a.id()));
                      })
                  .switchIfEmpty(
                      Mono.defer(
                          () -> {
                            if (coordinator == null || providers == null)
                              return Mono.error(unavailable());
                            return bill(tenant, invoice)
                                .switchIfEmpty(
                                    Mono.error(
                                        fail(DomainStatus.FAILED_PRECONDITION, "INVALID_STATE")))
                                .flatMap(
                                    b -> {
                                      if ("CREATION".equals(target) && !b.initial())
                                        throw invalid();
                                      return commercial.checkout(
                                          b.terms(),
                                          ENVIRONMENT,
                                          auth -> {
                                            var merchant = merchant(auth, b);
                                            var adapter =
                                                providers.require(
                                                    PROVIDER,
                                                    merchant,
                                                    auth.configurationVersion());
                                            String snapshot =
                                                "{\"kind\":\"HOSTED\",\"owner\":\""
                                                    + actor
                                                    + "\",\"target\":\""
                                                    + target
                                                    + "\"}";
                                            var command =
                                                new PaymentAttemptStore.Request(
                                                    tenant,
                                                    invoice,
                                                    PROVIDER,
                                                    key,
                                                    merchant.accountId(),
                                                    merchant.environment(),
                                                    snapshot);
                                            return adapter
                                                .capabilities(merchant)
                                                .filter(c -> c.hostedCheckout() && c.statusLookup())
                                                .switchIfEmpty(Mono.error(unavailable()))
                                                .flatMap(
                                                    ignored ->
                                                        coordinator.create(
                                                            command, merchant, b.invoice()));
                                          });
                                    })
                                .flatMap(a -> read(tenant, actor, a.id()));
                          }));
            })
        .onErrorMap(ProviderException.class, HostedCheckouts::failure);
  }

  Mono<Checkout> get(GetCheckoutRpcRequest request) {
    UUID tenant = uuid(request.getTenantId());
    return owner(tenant, false)
        .flatMap(actor -> read(tenant, actor, uuid(request.getCheckoutId())));
  }

  private Mono<Checkout> read(UUID tenant, UUID actor, UUID id) {
    return find(tenant, actor, id, null)
        .switchIfEmpty(Mono.error(fail(DomainStatus.NOT_FOUND, "RESOURCE_NOT_FOUND")))
        .flatMap(a -> view(tenant, a));
  }

  private Mono<Attempt> find(UUID tenant, UUID actor, UUID id, String key) {
    return transactions.execute(
        db -> {
          var query =
              db.sql(
                      """
                      SELECT id,invoice_id,request_snapshot->>'target' AS route,provider_payment_id,merchant_account,
                             merchant_profile_version,state
                      FROM taska.payment_attempts
                      WHERE tenant_id=:tenant AND provider='stripe' AND provider_environment='TEST'
                        AND request_snapshot->>'kind'='HOSTED' AND request_snapshot->>'owner'=:actor
                      """
                          + (id == null
                              ? " AND provider_idempotency_key=:lookup"
                              : " AND id=:lookup"))
                  .bind("tenant", tenant)
                  .bind("actor", actor.toString());
          return (id == null ? query.bind("lookup", key) : query.bind("lookup", id))
              .map(
                  (r, m) ->
                      new Attempt(
                          r.get("id", UUID.class),
                          r.get("invoice_id", UUID.class),
                          r.get("route", String.class),
                          r.get("provider_payment_id", String.class),
                          r.get("merchant_account", String.class),
                          r.get("merchant_profile_version", String.class),
                          PaymentAttemptStore.State.valueOf(r.get("state", String.class))))
              .one();
        });
  }

  private Mono<Bill> bill(UUID tenant, UUID id) {
    return transactions.execute(
        db ->
            db.sql(
                    """
                    SELECT purpose,currency,total_minor, pricing_snapshot->>'profileVersion' AS profile,
                           pricing_snapshot #>> '{commercialTerms,selection,country}' AS country,
                           pricing_snapshot #>> '{commercialTerms,selection,buyerType}' AS buyer
                    FROM taska.invoices
                    WHERE tenant_id=:tenant AND id=:id AND method='PSP' AND state='OPEN' AND payable_until>:now
                      AND pricing_snapshot #>> '{commercialTerms,environment}'='COMMERCIAL_ENVIRONMENT_SANDBOX'
                      AND pricing_snapshot #>> '{commercialTerms,configurationVersion}'=pricing_snapshot->>'profileVersion'
                      AND pricing_snapshot #>> '{commercialTerms,grossMinor}'=total_minor::text
                      AND pricing_snapshot #>> '{commercialTerms,selection,currency}'='COMMERCIAL_CURRENCY_'||currency
                      AND pricing_snapshot #>> '{commercialTerms,selection,method}'='COMMERCIAL_METHOD_PSP'
                      AND pricing_snapshot #>> '{commercialTerms,selection,buyerType}'
                        IN ('COMMERCIAL_BUYER_BUSINESS','COMMERCIAL_BUYER_CONSUMER')
                    """)
                .bind("tenant", tenant)
                .bind("id", id)
                .bind("now", clock.instant())
                .map(
                    (r, m) -> {
                      String currency = r.get("currency", String.class);
                      var amount =
                          new PaymentProvider.Money(r.get("total_minor", Long.class), currency);
                      var selection =
                          new CommercialReadiness.Selection(
                              r.get("country", String.class),
                              CommercialBuyerType.valueOf(r.get("buyer", String.class)),
                              CommercialCurrency.valueOf("COMMERCIAL_CURRENCY_" + currency),
                              CommercialMethod.COMMERCIAL_METHOD_PSP);
                      return new Bill(
                          new PaymentProvider.Invoice(id, amount),
                          new CheckoutTerms(
                              r.get("profile", String.class),
                              ENVIRONMENT,
                              selection,
                              amount.amountMinor()),
                          "INITIAL".equals(r.get("purpose", String.class)));
                    })
                .one());
  }

  private Mono<Checkout> view(UUID tenant, Attempt a) {
    var state =
        switch (a.state()) {
          case ACCEPTED -> Checkout.StateValue.STATE_CREATED;
          case SUBMITTED, UNKNOWN -> Checkout.StateValue.STATE_UNKNOWN;
          case PENDING -> Checkout.StateValue.STATE_PENDING;
          case SUCCEEDED -> Checkout.StateValue.STATE_SUCCEEDED;
          case FAILED, CANCELLED -> Checkout.StateValue.STATE_FAILED;
        };
    var result =
        Checkout.newBuilder()
            .setId(a.id().toString())
            .setInvoiceId(a.invoice().toString())
            .setState(state)
            .build();
    if (state != Checkout.StateValue.STATE_PENDING
        || a.paymentId() == null
        || providers == null
        || coordinator == null) return Mono.just(result);
    // Session credentials are fetched from the original account only, never persisted or logged.
    return bill(tenant, a.invoice())
        .flatMap(
            b ->
                commercial
                    .checkout(
                        b.terms(),
                        ENVIRONMENT,
                        auth -> {
                          var merchant = merchant(auth, b);
                          if (!a.merchant().equals(merchant.accountId())
                              || !a.profile().equals(auth.configurationVersion()))
                            return Mono.<Checkout>empty();
                          var provider = providers.require(PROVIDER, merchant, a.profile());
                          return provider
                              .hostedSession(merchant, a.paymentId())
                              .timeout(Duration.ofSeconds(4))
                              .filter(s -> valid(a, b, s, provider))
                              .map(
                                  s -> {
                                    var answer = result.toBuilder().setRedirectUrl(s.address());
                                    if (s.expiresAt() != null)
                                      answer.setExpiresAt(s.expiresAt().toString());
                                    return answer.build();
                                  });
                        })
                    .onErrorResume(DomainException.class, e -> Mono.empty())
                    .onErrorResume(ProviderException.class, e -> Mono.empty())
                    .onErrorResume(java.util.concurrent.TimeoutException.class, e -> Mono.empty()))
        .defaultIfEmpty(result);
  }

  private boolean valid(
      Attempt a, Bill b, PaymentProvider.HostedSession s, PaymentProvider provider) {
    var p = s.payment();
    if (p == null
        || p.state() != PaymentProvider.State.PENDING
        || !a.paymentId().equals(p.providerPaymentId())
        || !a.invoice().equals(p.invoiceId())
        || !b.invoice().total().equals(p.amount())
        || (s.expiresAt() != null && !s.expiresAt().isAfter(clock.instant()))
        || s.address() == null
        || s.address().length() > 2048) return false;
    try {
      var uri = URI.create(s.address());
      return "https".equals(uri.getScheme())
          && uri.getRawUserInfo() == null
          && uri.getPort() == -1
          && uri.getHost() != null
          && uri.getHost().equals(provider.hostedDomain());
    } catch (IllegalArgumentException unsafe) {
      return false;
    }
  }

  private static PaymentProvider.Merchant merchant(PaymentAuthorization auth, Bill bill) {
    if (auth.environment() != ENVIRONMENT
        || !auth.configurationVersion().equals(bill.terms().configurationVersion())
        || auth.currency() != bill.terms().selection().currency()
        || auth.amountMinor() != bill.terms().grossMinor()) throw unavailable();
    return new PaymentProvider.Merchant(auth.merchantAccount(), PaymentProvider.Environment.TEST);
  }

  private static DomainException unavailable() {
    return fail(DomainStatus.UNAVAILABLE, "DEPENDENCY_UNAVAILABLE");
  }

  private static DomainException failure(ProviderException e) {
    return switch (e.reason()) {
      case IDEMPOTENCY_CONFLICT -> fail(DomainStatus.ALREADY_EXISTS, "IDEMPOTENCY_CONFLICT");
      case NOT_FOUND -> fail(DomainStatus.NOT_FOUND, "RESOURCE_NOT_FOUND");
      default -> unavailable();
    };
  }

  private static UUID uuid(String s) {
    try {
      var id = UUID.fromString(s);
      if (!id.toString().equals(s)) throw invalid();
      return id;
    } catch (IllegalArgumentException e) {
      throw invalid();
    }
  }

  private static String providerKey(UUID tenant, UUID actor, UUID key) {
    try {
      var input = "hosted:" + tenant + ":" + actor + ":" + key;
      return HexFormat.of()
          .formatHex(
              MessageDigest.getInstance("SHA-256").digest(input.getBytes(StandardCharsets.UTF_8)));
    } catch (java.security.NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }
}
