package ru.taska.billing;

import static ru.taska.billing.CatalogErrors.fail;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.Set;
import java.util.UUID;
import java.util.function.Supplier;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.AdminGrant;
import ru.taska.api.b2b.v1.AdminScope;
import ru.taska.api.b2b.v1.CommercialEnvironment;
import ru.taska.api.b2b.v1.CredentialKind;
import ru.taska.api.b2b.v1.PlatformConfigurationSnapshot;
import ru.taska.api.b2b.v1.PlatformFlag;
import ru.taska.api.b2b.v1.RestrictionCode;
import ru.taska.api.b2b.v1.Tenant;
import ru.taska.api.b2b.v1.TenantPaymentState;
import ru.taska.billing.AutopayDependencies.Grant;
import ru.taska.billing.AutopayDependencies.MethodBinding;
import ru.taska.billing.AutopayDependencies.Use;
import ru.taska.billing.commercial.CommercialDependencies.ConfigurationSource;
import ru.taska.billing.payment.PaymentProvider;
import ru.taska.commercial.CommercialConfigurationRules;
import ru.taska.exception.DomainStatus;
import ru.taska.security.tenant.RpcContextBridge;
import ru.taska.security.tenant.VerifiedTenantContext;

/** Первичные факты Root и опубликованный оператором профиль; отсутствующие факты не разрешают согласие. */
final class ManagedAutopayPolicy implements AutopayDependencies.Policy {
  private final PaymentSettlementDependencies.TenantAuthority root;
  private final ConfigurationSource configurations;
  private final Supplier<Mono<PlatformConfigurationSnapshot>> flags;
  private final Clock clock;
  private final SubscriptionDependencies.FinancialReadAuthority readers;

  ManagedAutopayPolicy(PaymentSettlementDependencies.TenantAuthority root,
      ConfigurationSource configurations, Supplier<Mono<PlatformConfigurationSnapshot>> flags,
      Clock clock, SubscriptionDependencies.FinancialReadAuthority readers) {
    this.root = root;
    this.configurations = configurations;
    this.flags = flags;
    this.clock = clock;
    this.readers = readers;
  }

  @Override
  public Mono<Grant> require(VerifiedTenantContext actor, Use use, UUID method) {
    return Mono.defer(() -> {
      boolean worker = use == Use.DISPATCH;
      var claims = RpcContextBridge.details(actor).getContext();
      if (actor.tenantId() == null || claims.getActorGeneration().isBlank()
          || !actor.scopes().contains(use == Use.OPTIONS && "getAutopayOptions".equals(actor.action()) ? "read" : "write")) throw denied();
      boolean administrative = ru.taska.security.tenant.AdministrativeAccess.selectedWeb(claims) || Set.of(CredentialKind.CREDENTIAL_KIND_WEB_GLOBAL,
          CredentialKind.CREDENTIAL_KIND_ADMIN_PAT, CredentialKind.CREDENTIAL_KIND_ADMIN_OAUTH)
          .contains(claims.getCredentialKind());
      if (worker) {
        if (claims.getCredentialKind() != CredentialKind.CREDENTIAL_KIND_SERVICE
            || !"billing-service".equals(claims.getIssuerService())
            || !actor.scopes().contains("payment:recurring")) throw denied();
      } else {
        if (actor.actorId() == null) throw denied();
        if (administrative) {
          boolean level = claims.getAdministrativeLevel() == AdminGrant.LevelValue.LEVEL_MODIFY
              || use == Use.OPTIONS && "getAutopayOptions".equals(actor.action()) && claims.getAdministrativeLevel() == AdminGrant.LevelValue.LEVEL_READ;
          var scope = claims.getAdministrativeScope();
          if (!level || !(scope.getKind() == AdminScope.KindValue.KIND_PLATFORM
              || scope.getKind() == AdminScope.KindValue.KIND_TENANT_SET
                  && scope.getTenantIdsList().contains(actor.tenantId()))) throw denied();
        } else if (claims.getCredentialKind() != CredentialKind.CREDENTIAL_KIND_WEB_TENANT
            || claims.getSessionId().isBlank() || claims.getMembershipGeneration().isBlank()) throw denied();
      }
      Mono<Void> authority = worker ? Mono.empty() : Mono.defer(() -> readers.allowed(actor))
          .timeout(Duration.ofSeconds(5))
          .onErrorMap(error -> fail(DomainStatus.UNAVAILABLE, "AUTOPAY_AUTHORITY_UNAVAILABLE"))
          .switchIfEmpty(Mono.error(fail(DomainStatus.UNAVAILABLE, "AUTOPAY_AUTHORITY_UNAVAILABLE")))
          .flatMap(allowed -> allowed ? Mono.empty() : Mono.error(denied()));
      return authority.then(Mono.defer(() -> root.current(UUID.fromString(actor.tenantId())))
          .timeout(Duration.ofSeconds(5)).onErrorMap(e -> unavailable())
          .switchIfEmpty(Mono.error(unavailable()))
          .flatMap(state -> {
            validate(actor, state);
            var owner = UUID.fromString(state.getOwnerId());
            long ownerVersion = Long.parseLong(state.getOwnerVersion());
            if (!worker && !administrative && !owner.toString().equals(actor.actorId())) throw denied();
            if (state.getOwnershipTransferPending()
                || state.getLifecycle() != Tenant.LifecycleValue.LIFECYCLE_ACTIVE
                || state.getIndependentRestrictionsList().contains(
                    RestrictionCode.RESTRICTION_CODE_PENDING_FIRST_PAYMENT))
              throw fail(DomainStatus.FAILED_PRECONDITION, "INVALID_STATE");
            // Отзыв и квитанция повтора не зависят от PSP, флагов и опубликованных условий.
            if (use == Use.REPLAY || use == Use.REVOKE)
              return Mono.just(new Grant(owner, ownerVersion, "revocation-only", false,
                  null, null, null, null, null, administrative));
            if (!state.hasFinancialRevocationVersion()
                || !state.getFinancialRevocationVersion().matches("0|[1-9][0-9]{0,18}"))
              throw unavailable();
            return Mono.zip(configurations.current(), flags.get())
                .timeout(Duration.ofSeconds(5))
                .onErrorMap(e -> fail(DomainStatus.UNAVAILABLE, "AUTOPAY_POLICY_UNAVAILABLE"))
                .switchIfEmpty(Mono.error(fail(DomainStatus.UNAVAILABLE, "AUTOPAY_POLICY_NOT_CONFIGURED")))
                .map(pair -> {
                  var snapshot = pair.getT1();
                  try {
                    CommercialConfigurationRules.validate(snapshot.getConfiguration());
                    if (!snapshot.getVersion().matches("[1-9][0-9]{0,18}")
                        || Long.parseLong(snapshot.getVersion()) < 1
                        || Instant.parse(snapshot.getEffectiveAt()).isAfter(clock.instant())) throw unavailable();
                  } catch (RuntimeException invalid) {
                    throw unavailable();
                  }
                  var config = snapshot.getConfiguration();
                  if (!config.getEnabled() || !config.hasAutopay())
                    throw fail(DomainStatus.UNAVAILABLE, "AUTOPAY_POLICY_NOT_CONFIGURED");
                  var a = config.getAutopay();
                  boolean psp = enabled(pair.getT2(), "PSP_PAYMENT");
                  boolean autopay = enabled(pair.getT2(), "AUTOPAY");
                  boolean enabled = psp && autopay;
                  boolean restricted = state.getIndependentRestrictionsList().stream().anyMatch(r ->
                      r == RestrictionCode.RESTRICTION_CODE_OWNER_PAUSE
                          || r == RestrictionCode.RESTRICTION_CODE_PLATFORM_BLOCK
                          || r == RestrictionCode.RESTRICTION_CODE_PAYMENT_DISPUTE);
                  return new Grant(owner, ownerVersion, state.getFinancialRevocationVersion(),
                      enabled && !restricted,
                      snapshot.getVersion() + ":" + a.getTermsVersion(),
                      HexFormat.of().formatHex(AutopayStore.digest(a.getTermsText())),
                      new MethodBinding("stripe", config.getStripe().getMerchantAccount(),
                          config.getStripe().getEnvironment() == CommercialEnvironment.COMMERCIAL_ENVIRONMENT_LIVE
                              ? PaymentProvider.Environment.LIVE : PaymentProvider.Environment.TEST,
                          snapshot.getVersion()),
                      a.getTermsText(), snapshot.getVersion(), administrative);
                });
          }));
    });
  }

  private static void validate(VerifiedTenantContext actor, TenantPaymentState state) {
    try {
      if (!actor.tenantId().equals(state.getTenantId()) || !state.hasOwnershipTransferPending()
          || !UUID.fromString(state.getOwnerId()).toString().equals(state.getOwnerId())
          || Long.parseLong(state.getOwnerVersion()) < 1
          || !Long.toString(Long.parseLong(state.getOwnerVersion())).equals(state.getOwnerVersion())
          || Long.parseLong(state.getRestrictionVersion()) < 1
          || state.getIndependentRestrictionsList().stream().anyMatch(r ->
              r == RestrictionCode.UNRECOGNIZED || r == RestrictionCode.RESTRICTION_CODE_UNSPECIFIED))
        throw unavailable();
    } catch (IllegalArgumentException invalid) { throw unavailable(); }
  }

  private boolean enabled(PlatformConfigurationSnapshot snapshot, String key) {
    var canonical = ru.taska.configuration.PlatformConfigurationSnapshotCache.snapshot(snapshot.getItemsList());
    if (!canonical.getVersion().equals(snapshot.getVersion())
        || snapshot.getCacheMaxAgeSeconds() < 1 || snapshot.getCacheMaxAgeSeconds() > 30
        || snapshot.getItemsList().stream().anyMatch(f -> Instant.parse(f.getEffectiveAt()).isAfter(clock.instant())))
      throw unavailable();
    var rows = snapshot.getItemsList().stream().filter(f -> key.equals(f.getKey())).toList();
    if (rows.size() != 1 || rows.getFirst().getType() != PlatformFlag.TypeValue.TYPE_BOOLEAN
        || !rows.getFirst().hasBooleanValue()) throw unavailable();
    return rows.getFirst().getBooleanValue();
  }

  private static ru.taska.exception.DomainException denied() {
    return fail(DomainStatus.PERMISSION_DENIED, "OWNER_REQUIRED");
  }
  private static ru.taska.exception.DomainException unavailable() {
    return fail(DomainStatus.UNAVAILABLE, "AUTOPAY_ROOT_UNAVAILABLE");
  }
}
