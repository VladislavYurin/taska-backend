package ru.taska.billing;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;
import reactor.core.publisher.*;
import ru.taska.api.b2b.v1.*;
import ru.taska.capability.ManagedDomainReads;
import ru.taska.security.tenant.*;

/**
 * Committed notice preparation, remote mandatory admission, then a separate receipt transaction.
 */
public final class PlanTermsWorker {
  private static final org.slf4j.Logger LOG =
      org.slf4j.LoggerFactory.getLogger(PlanTermsWorker.class);
  private final PlanTermsScan scan;
  private final PlanTermsStore store;
  private final ManagedServiceContexts contexts;
  private final ManagedDomainReads reads;

  public PlanTermsWorker(
      PlanTermsScan scan,
      PlanTermsStore store,
      ManagedServiceContexts contexts,
      ManagedDomainReads reads) {
    this.scan = scan;
    this.store = store;
    this.contexts = contexts;
    this.reads = reads;
  }

  public Mono<Integer> run() {
    return PlanTermsAuthority.require("billing-service", "runPlanTerms", "billing:terms", null)
        .then(scan.claim(5))
        .flatMapMany(Flux::fromIterable)
        .concatMap(
            tenant ->
                contexts
                    .authorize(
                        "BILLING_PLAN_TERMS",
                        "billing-service",
                        PlanTermsServiceGrpc.getRunTenantMethod().getFullMethodName(),
                        "runTenantPlanTerms",
                        tenant,
                        Set.of("billing:terms"),
                        new RpcContextSecurity.Policy(true, true))
                    .flatMap(v -> RpcContextBridge.install(runTenant(tenant), v))
                    .thenReturn(1)
                    .onErrorResume(
                        error -> {
                          LOG.warn("Tenant plan terms temporarily unavailable");
                          return Mono.just(0);
                        }))
        .reduce(0, Integer::sum);
  }

  public Mono<Integer> runTenant(UUID tenant) {
    return PlanTermsAuthority.require(
            "billing-service", "runTenantPlanTerms", "billing:terms", tenant)
        .then(store.prepare(tenant))
        .flatMapMany(Flux::fromIterable)
        .concatMap(
            pending ->
                send(pending)
                    .thenReturn(1)
                    .onErrorResume(
                        error -> {
                          LOG.warn("Mandatory plan terms notice temporarily unavailable");
                          return Mono.just(0);
                        }))
        .reduce(0, Integer::sum)
        .flatMap(count -> store.refresh(tenant).thenReturn(count))
        .timeout(Duration.ofSeconds(25));
  }

  private Mono<Void> send(PlanTermsStore.Pending pending) {
    return reads
        .service(
            "NOTIFICATION_INGEST",
            "notification-service",
            NotificationIngressServiceGrpc.getCreateOwnerNoticeMethod().getFullMethodName(),
            "createOwnerNotificationNotice",
            pending.tenant(),
            Set.of("notifications:publish"),
            c ->
                CreateOwnerNoticeRequest.newBuilder()
                    .setContext(c)
                    .setTenantId(pending.tenant().toString())
                    .setNoticeId(pending.id().toString())
                    .setPurpose(CreateOwnerNoticeRequest.PurposeValue.PURPOSE_PLAN_TERMS)
                    .setResolveCurrentOwner(true)
                    .build(),
            (q, auth) ->
                ReactorNotificationIngressServiceGrpc.newReactorStub(
                        reads.channel("notification-service"))
                    .withDeadlineAfter(5, TimeUnit.SECONDS)
                    .withInterceptors(auth)
                    .createOwnerNotice(q))
        .flatMap(receipt -> store.receipt(pending, receipt));
  }
}
