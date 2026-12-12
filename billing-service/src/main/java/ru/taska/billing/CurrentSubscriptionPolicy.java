package ru.taska.billing;

import static ru.taska.billing.CatalogErrors.fail;

import java.util.Set;
import java.util.UUID;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.billing.PlanChangeDependencies.Command;
import ru.taska.billing.PlanChangeDependencies.Grant;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.security.tenant.AdministrativeAccess;
import ru.taska.security.tenant.RpcContextBridge;
import ru.taska.security.tenant.VerifiedTenantContext;

/** Fresh Root evidence after the caller's FinancialAccess check. No local owner cache. */
final class CurrentSubscriptionPolicy implements PlanChangeDependencies.Policy {
  private final PaymentSettlementDependencies.TenantAuthority root;

  CurrentSubscriptionPolicy(PaymentSettlementDependencies.TenantAuthority root) {
    this.root = root;
  }

  @Override
  public Mono<Grant> require(VerifiedTenantContext actor, Command command) {
    String action =
        switch (command) {
          case CHANGE, REPLAY -> "changeSubscriptionPlan";
          case ISSUE_PLAN_INVOICE -> "createInvoice";
          case CANCEL_RENEWAL -> "cancelSubscriptionRenewal";
          case RESUME_RENEWAL -> "resumeSubscriptionRenewal";
          case RECOVER_FREE -> "recoverFreePlanChange";
        };
    return current(actor, action, command == Command.RECOVER_FREE, true);
  }

  Mono<AutopayDependencies.Grant> revocation(VerifiedTenantContext actor) {
    return current(actor, "setAutopayConsent", false, false)
        .map(
            g ->
                new AutopayDependencies.Grant(
                    g.owner(),
                    g.ownerVersion(),
                    "revocation-only",
                    false,
                    null,
                    null,
                    null,
                    null,
                    null));
  }

  private Mono<Grant> current(
      VerifiedTenantContext actor, String action, boolean worker, boolean administrative) {
    return Mono.defer(
        () -> {
          if (!action.equals(actor.action())
              || !actor.scopes().contains("write")
              || actor.tenantId() == null) throw denied();
          UUID tenant = UUID.fromString(actor.tenantId());
          var c = RpcContextBridge.details(actor).getContext();
          boolean selected = AdministrativeAccess.selectedWeb(c);
          if (worker) {
            if (c.getCredentialKind() != CredentialKind.CREDENTIAL_KIND_SERVICE
                || !"billing-service".equals(c.getIssuerService())
                || !actor.scopes().containsAll(Set.of("plans:recover", "free:admit")))
              throw denied();
          } else {
            if (actor.actorId() == null || c.getActorGeneration().isBlank()) throw denied();
            if (selected) {
              if (!administrative
                  || c.getAdministrativeLevel() != AdminGrant.LevelValue.LEVEL_MODIFY)
                throw denied();
            } else if (c.getCredentialKind() != CredentialKind.CREDENTIAL_KIND_WEB_TENANT
                || c.getSessionId().isBlank()
                || c.getMembershipGeneration().isBlank()) throw denied();
          }
          return root.current(tenant)
              .onErrorMap(e -> unavailable())
              .switchIfEmpty(Mono.error(unavailable()))
              .map(
                  state -> {
                    if (!state.getTenantId().equals(actor.tenantId())
                        || !state.hasOwnershipTransferPending()
                        || state.getRestrictionVersion().isBlank()
                        || state.getIndependentRestrictionsList().stream()
                            .anyMatch(
                                r ->
                                    r == RestrictionCode.RESTRICTION_CODE_UNSPECIFIED
                                        || r == RestrictionCode.UNRECOGNIZED)) throw unavailable();
                    if (state.getOwnershipTransferPending()
                        || state.getLifecycle() != Tenant.LifecycleValue.LIFECYCLE_ACTIVE
                        || state
                            .getIndependentRestrictionsList()
                            .contains(RestrictionCode.RESTRICTION_CODE_PENDING_FIRST_PAYMENT))
                      throw fail(DomainStatus.FAILED_PRECONDITION, "INVALID_STATE");
                    final UUID owner;
                    final long version;
                    try {
                      owner = UUID.fromString(state.getOwnerId());
                      version = Long.parseLong(state.getOwnerVersion());
                      if (!owner.toString().equals(state.getOwnerId())
                          || version < 1
                          || !Long.toString(version).equals(state.getOwnerVersion())
                          || Long.parseLong(state.getRestrictionVersion()) < 1) throw unavailable();
                    } catch (IllegalArgumentException invalid) {
                      throw unavailable();
                    }
                    if (!worker && !selected && !state.getOwnerId().equals(actor.actorId()))
                      throw denied();
                    return new Grant(owner, version);
                  });
        });
  }

  private static DomainException denied() {
    return fail(DomainStatus.PERMISSION_DENIED, "OWNER_REQUIRED");
  }

  private static DomainException unavailable() {
    return fail(DomainStatus.UNAVAILABLE, "DEPENDENCY_UNAVAILABLE");
  }
}
