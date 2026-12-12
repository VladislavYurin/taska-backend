package ru.taska.billing;

import java.time.*;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.context.annotation.*;
import org.springframework.scheduling.annotation.*;
import reactor.core.publisher.*;
import ru.taska.api.b2b.v1.*;
import ru.taska.capability.ManagedDomainReads;
import ru.taska.security.tenant.*;

/** Internal managed jobs only. No global access to invoices, periods or personal data. */
@Configuration(proxyBeanMethods = false)
@EnableScheduling
@ConditionalOnExpression(
    "${taska.rpc.context.enabled:false} && '${taska.rpc.trust.snapshot:}' != ''")
class WireRenewalConfiguration {
  @Bean
  WireRenewals wireRenewals(
      SubscriptionStore subscriptions,
      InvoiceStore invoices,
      WirePolicy policy,
      PaymentSettlementDependencies.TenantAuthority root,
      ManagedDomainReads reads,
      @Value("${billing.wire-renewal.lead:P7D}") Duration lead,
      @Value("${billing.wire-renewal.validity:P7D}") Duration validity) {
    return new WireRenewals(
        subscriptions,
        invoices,
        policy,
        root,
        (tenant, notice) ->
            reads.service(
                "NOTIFICATION_INGEST",
                "notification-service",
                NotificationIngressServiceGrpc.getCreateOwnerNoticeMethod().getFullMethodName(),
                "createOwnerNotificationNotice",
                tenant,
                Set.of("notifications:publish"),
                c ->
                    CreateOwnerNoticeRequest.newBuilder()
                        .setContext(c)
                        .setTenantId(tenant.toString())
                        .setNoticeId(notice.toString())
                        .setResolveCurrentOwner(true)
                        .setPurpose(CreateOwnerNoticeRequest.PurposeValue.PURPOSE_BANK_RENEWAL)
                        .build(),
                (q, auth) ->
                    ReactorNotificationIngressServiceGrpc.newReactorStub(
                            reads.channel("notification-service"))
                        .withDeadlineAfter(5, TimeUnit.SECONDS)
                        .withInterceptors(auth)
                        .createOwnerNotice(q)),
        Clock.systemUTC(),
        lead,
        validity);
  }

  @Bean
  Dispatcher wireRenewalDispatcher(
      PlanTermsScan scan,
      WireRenewals renewals,
      ManagedServiceContexts contexts,
      @Value("${billing.wire-renewal.enabled:false}") boolean enabled) {
    return new Dispatcher(scan, renewals, contexts, enabled);
  }

  static final class Dispatcher {
    private static final org.slf4j.Logger LOG = org.slf4j.LoggerFactory.getLogger(Dispatcher.class);
    private final PlanTermsScan scan;
    private final WireRenewals renewals;
    private final ManagedServiceContexts contexts;
    private final boolean enabled;
    private final AtomicBoolean running = new AtomicBoolean();

    Dispatcher(
        PlanTermsScan scan,
        WireRenewals renewals,
        ManagedServiceContexts contexts,
        boolean enabled) {
      this.scan = scan;
      this.renewals = renewals;
      this.contexts = contexts;
      this.enabled = enabled;
    }

    @Scheduled(fixedDelayString = "${billing.wire-renewal.interval:PT30S}")
    public void tick() {
      if (!enabled || !running.compareAndSet(false, true)) return;
      run()
          .doFinally(s -> running.set(false))
          .subscribe(n -> {}, error -> LOG.warn("WIRE renewal scan unavailable"));
    }

    Mono<Void> run() {
      return contexts
          .authorize(
              "BILLING_WIRE_RENEWAL",
              "billing-service",
              "runWireRenewals",
              "runWireRenewals",
              null,
              Set.of("wire:dispatch"),
              new RpcContextSecurity.Policy(false, true))
          .flatMap(v -> RpcContextBridge.install(scan.wire(5), v))
          .flatMapMany(Flux::fromIterable)
          .concatMap(
              tenant ->
                  contexts
                      .authorize(
                          "BILLING_WIRE_RENEWAL",
                          "billing-service",
                          "issueRenewalInvoice",
                          "issueRenewalInvoice",
                          tenant,
                          Set.of("write"),
                          new RpcContextSecurity.Policy(true, true))
                      .flatMap(v -> RpcContextBridge.install(renewals.run(tenant), v))
                      .timeout(Duration.ofSeconds(25))
                      .onErrorResume(
                          error -> {
                            LOG.warn("WIRE renewal will be retried");
                            return Mono.empty();
                          }))
          .then();
    }
  }
}
