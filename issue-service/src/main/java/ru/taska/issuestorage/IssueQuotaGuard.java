package ru.taska.issuestorage;

import java.time.Duration;
import java.util.Set;
import java.util.UUID;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.capability.ManagedDomainReads;
import ru.taska.capability.TenantDecisionFacts.Frame;
import ru.taska.entitlement.EntitlementProjection;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.r2dbc.TenantTransactionExecutor;

/** Online observations, never a cached admission or a callback through public quota policy. */
public final class IssueQuotaGuard {
  private final TenantTransactionExecutor transactions;
  private final ManagedDomainReads reads;

  public IssueQuotaGuard(TenantTransactionExecutor transactions, ManagedDomainReads reads) {
    this.transactions = transactions;
    this.reads = reads;
  }

  public Mono<Frame> current(Frame frame) {
    UUID tenant = UUID.fromString(frame.context().tenantId());
    return Mono.zip(
            transactions.execute(
                db ->
                    db.sql(
                            """
                            SELECT COALESCE(max(lifetime_created),0) AS maximum FROM taska.project_counters
                            WHERE tenant_id=:t AND retired_at IS NULL
                            """)
                        .bind("t", tenant)
                        .map((r, m) -> r.get("maximum", Long.class))
                        .one()),
            reads.service(
                "billing",
                "tenant-service",
                ContentQuotaServiceGrpc.getGetContentStorageQuotaMethod().getFullMethodName(),
                "getContentStorageQuota",
                tenant,
                Set.of("read"),
                c ->
                    GetContentStorageQuotaRequest.newBuilder()
                        .setContext(c)
                        .setTenantId(tenant.toString())
                        .build(),
                (q, auth) ->
                    ReactorContentQuotaServiceGrpc.newReactorStub(reads.channel("tenant-service"))
                        .withDeadlineAfter(5, java.util.concurrent.TimeUnit.SECONDS)
                        .withInterceptors(auth)
                        .getContentStorageQuota(q)))
        .map(
            values ->
                frame.withRestrictions(
                    restrictions(frame.entitlement(), values.getT1(), values.getT2())))
        .switchIfEmpty(Mono.error(unavailable()))
        .timeout(Duration.ofSeconds(5))
        // Principal/project authorization already succeeded. An internal source credential,
        // transport or SQL failure is a dependency outage, never a new actor permission denial.
        .onErrorMap(error -> unavailable());
  }

  static Set<RestrictionCode> restrictions(
      Entitlement entitlement, long maximum, ContentStorageQuota response) {
    try {
      var e = EntitlementProjection.validate(entitlement);
      if (maximum < 0
          || !e.getTenantId().equals(response.getTenantId())
          || !e.getVersion().equals(response.getEntitlementVersion())
          || !response.hasStorage()) throw unavailable();
      var task =
          e.getLimitsList().stream()
              .filter(l -> l.getKind() == QuotaLimit.KindValue.KIND_TASK_LIFETIME)
              .findFirst()
              .orElseThrow(IssueQuotaGuard::unavailable);
      var storageLimit =
          e.getLimitsList().stream()
              .filter(l -> l.getKind() == QuotaLimit.KindValue.KIND_STORAGE_BYTES)
              .findFirst()
              .orElseThrow(IssueQuotaGuard::unavailable);
      var storage = response.getStorage();
      if (storage.getKind() != QuotaUsage.KindValue.KIND_STORAGE_BYTES
          || storage.hasProjectId()
          || storage.getUnlimited() != storageLimit.getUnlimited()
          || storage.hasLimit() != storageLimit.hasLimit()
          || !storage.getLimit().equals(storageLimit.getLimit())
          || !response.getEntitlementVersion().equals(storage.getVersion())) throw unavailable();
      long total = Math.addExact(number(storage.getUsed()), number(storage.getReserved()));
      boolean over =
          (!task.getUnlimited() && maximum > number(task.getLimit()))
              || (!storageLimit.getUnlimited() && total > number(storageLimit.getLimit()));
      return over ? Set.of(RestrictionCode.RESTRICTION_CODE_OVER_QUOTA) : Set.of();
    } catch (IllegalArgumentException | ArithmeticException error) {
      throw unavailable();
    }
  }

  private static long number(String value) {
    long result = Long.parseLong(value);
    if (result < 0 || !Long.toString(result).equals(value)) throw unavailable();
    return result;
  }

  private static DomainException unavailable() {
    return new DomainException(
        DomainStatus.UNAVAILABLE,
        "CONTENT_QUOTA_UNAVAILABLE",
        java.util.Map.of("code", "DEPENDENCY_UNAVAILABLE"));
  }
}
