package ru.taska.tenant;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.EnumSet;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.springframework.r2dbc.core.DatabaseClient;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.Entitlement;
import ru.taska.api.b2b.v1.RestrictionCode;
import ru.taska.capability.Action;
import ru.taska.capability.CapabilityEvaluator;
import ru.taska.entitlement.EntitlementProjection;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;

/**
 * Fetch financial facts before entering a transaction. Decide on fresh commands only, after current
 * ACL, receipt lookup and the tenant row lock.
 */
final class TenantCommandGuard {
  private final EntitlementProjection.Source source;
  private final Clock clock;

  TenantCommandGuard(EntitlementProjection.Source source, Clock clock) {
    this.source = source;
    this.clock = clock;
  }

  record Snapshot(Entitlement terms, Instant until) {}

  Mono<Snapshot> snapshot(UUID tenant, boolean administrative) {
    var unavailable = new Snapshot(null, Instant.MIN);
    if (administrative) return Mono.just(unavailable);
    return Mono.defer(
        () -> {
          Instant until = clock.instant().plusSeconds(5);
          return source
              .current(tenant, 0)
              .timeout(Duration.ofSeconds(5))
              .map(EntitlementProjection::validate)
              .filter(e -> tenant.toString().equals(e.getTenantId()))
              .map(e -> new Snapshot(e, until))
              .defaultIfEmpty(unavailable)
              .onErrorReturn(unavailable);
        });
  }

  Mono<Void> check(
      DatabaseClient db, UUID tenant, Action action, boolean administrative, Snapshot snapshot) {
    if (administrative || action == Action.MEMBERSHIP_LEAVE) return Mono.empty();
    return db.sql(
            "SELECT "
                + TenantRestrictions.SELECT
                + ", greatest(coalesce((SELECT max(entitlement_version) FROM taska.quota_counters"
                + " WHERE tenant_id=t.id),0),coalesce((SELECT version FROM"
                + " taska.entitlement_projections WHERE tenant_id=t.id),0)) AS observed FROM"
                + " taska.tenants t WHERE t.id=:tenant")
        .bind("tenant", tenant)
        .fetch()
        .one()
        .switchIfEmpty(
            Mono.error(TenantRegistryService.fail(DomainStatus.NOT_FOUND, "TENANT_NOT_FOUND")))
        .doOnNext(
            row -> {
              var active = EnumSet.noneOf(RestrictionCode.class);
              active.addAll(TenantRestrictions.codes(row.get("independent_restrictions")));
              if (action != Action.MEMBERSHIP_REMOVE && action != Action.INVITATION_REVOKE) {
                if (snapshot == null)
                  throw TenantRegistryService.fail(
                      DomainStatus.UNAVAILABLE, "DEPENDENCY_UNAVAILABLE");
                var e = snapshot.terms();
                Instant now = clock.instant();
                if (e == null
                    || !now.isBefore(snapshot.until())
                    || Long.parseLong(e.getVersion())
                        < ((Number) row.get("observed")).longValue()) {
                  require(action, active);
                  throw TenantRegistryService.fail(
                      DomainStatus.UNAVAILABLE, "DEPENDENCY_UNAVAILABLE");
                }
                addFinancialRestrictions(active, e, now);
              }
              require(action, active);
            })
        .then();
  }

  static void addFinancialRestrictions(Set<RestrictionCode> active, Entitlement e, Instant now) {
    active.addAll(e.getRestrictionsList());
    if (now.isBefore(Instant.parse(e.getValidFrom()))
        || (e.hasValidUntil() && !now.isBefore(Instant.parse(e.getValidUntil())))
        || (e.hasPaidThrough() && !now.isBefore(Instant.parse(e.getPaidThrough()))))
      active.add(RestrictionCode.RESTRICTION_CODE_PAYMENT_EXPIRED);
  }

  static void require(Action action, Set<RestrictionCode> active) {
    var reasons =
        CapabilityEvaluator.tenantCommandRestrictions(action, active).stream()
            .map(code -> code.name().substring("RESTRICTION_CODE_".length()))
            .toList();
    if (!reasons.isEmpty())
      throw new DomainException(
          DomainStatus.PERMISSION_DENIED,
          "READ_ONLY",
          Map.of(
              "code",
              "READ_ONLY",
              "reason",
              reasons.getFirst(),
              "reasons",
              String.join(",", reasons)));
  }
}
