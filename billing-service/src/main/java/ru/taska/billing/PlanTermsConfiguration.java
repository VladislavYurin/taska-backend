package ru.taska.billing;

import java.time.Clock;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.context.annotation.*;
import org.springframework.grpc.server.GlobalServerInterceptor;
import org.springframework.scheduling.annotation.*;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.capability.ManagedDomainReads;
import ru.taska.security.tenant.*;

@Configuration(proxyBeanMethods = false)
@EnableScheduling
@ConditionalOnExpression(
    "${taska.rpc.context.enabled:false} && '${taska.rpc.trust.snapshot:}' != ''")
public class PlanTermsConfiguration {
  @Bean
  PlanTermsStore planTermsStore(
      SubscriptionStore subscriptions,
      @Value("${billing.plan-terms.warning-days:30}") int warningDays) {
    return new PlanTermsStore(subscriptions, Clock.systemUTC(), warningDays);
  }

  @Bean
  PlanTermsScan planTermsScan(io.r2dbc.spi.ConnectionFactory factory) {
    return new PlanTermsScan(
        org.springframework.r2dbc.core.DatabaseClient.create(factory),
        org.springframework.transaction.reactive.TransactionalOperator.create(
            new org.springframework.r2dbc.connection.R2dbcTransactionManager(factory)));
  }

  @Bean
  PlanTermsWorker planTermsWorker(
      PlanTermsScan scan,
      PlanTermsStore store,
      ManagedServiceContexts contexts,
      ManagedDomainReads reads) {
    return new PlanTermsWorker(scan, store, contexts, reads);
  }

  @Bean
  Scheduler planTermsScheduler(
      PlanTermsWorker worker,
      ManagedServiceContexts contexts,
      @Value("${billing.plan-terms.scheduler-enabled:false}") boolean enabled) {
    return new Scheduler(worker, contexts, enabled);
  }

  @Bean
  Rpc planTermsRpc(PlanTermsWorker worker) {
    return new Rpc(worker);
  }

  @Bean
  @GlobalServerInterceptor
  io.grpc.ServerInterceptor planTermsSecurity(
      RpcContextSecurity security, @Value("${DEPLOY_ENVIRONMENT:local}") String environment) {
    return new TenantServerInterceptor(
        security,
        Map.of(
            PlanTermsServiceGrpc.getRunMethod().getFullMethodName(),
                new RpcContextSecurity.Policy(false, true),
            PlanTermsServiceGrpc.getRunTenantMethod().getFullMethodName(),
                new RpcContextSecurity.Policy(true, true)),
        environment);
  }

  static final class Scheduler {
    private final PlanTermsWorker worker;
    private final ManagedServiceContexts contexts;
    private final boolean enabled;
    private final AtomicBoolean running = new AtomicBoolean();

    Scheduler(PlanTermsWorker worker, ManagedServiceContexts contexts, boolean enabled) {
      this.worker = worker;
      this.contexts = contexts;
      this.enabled = enabled;
    }

    @Scheduled(fixedDelayString = "${billing.plan-terms.poll-interval:30s}")
    public void tick() {
      if (!enabled || !running.compareAndSet(false, true)) return;
      contexts
          .authorize(
              "BILLING_PLAN_TERMS",
              "billing-service",
              PlanTermsServiceGrpc.getRunMethod().getFullMethodName(),
              "runPlanTerms",
              null,
              Set.of("billing:terms"),
              new RpcContextSecurity.Policy(false, true))
          .flatMap(v -> RpcContextBridge.install(worker.run(), v))
          .doFinally(s -> running.set(false))
          .subscribe(
              n -> {},
              e ->
                  org.slf4j.LoggerFactory.getLogger(Scheduler.class)
                      .warn("Plan terms dispatcher temporarily unavailable"));
    }
  }

  static final class Rpc extends ReactorPlanTermsServiceGrpc.PlanTermsServiceImplBase {
    private final PlanTermsWorker worker;

    Rpc(PlanTermsWorker worker) {
      this.worker = worker;
    }

    @Override
    public Mono<PlanTermsRunResult> run(Mono<RunPlanTermsRequest> input) {
      return safe(input.flatMap(q -> worker.run()));
    }

    @Override
    public Mono<PlanTermsRunResult> runTenant(Mono<RunTenantPlanTermsRequest> input) {
      return safe(input.flatMap(q -> worker.runTenant(PlanTermsAuthority.uuid(q.getTenantId()))));
    }

    private Mono<PlanTermsRunResult> safe(Mono<Integer> work) {
      return RpcContextBridge.inbound(
              work.map(n -> PlanTermsRunResult.newBuilder().setProcessed(n).build()))
          .onErrorMap(
              ru.taska.exception.DomainException.class,
              mapper.GrpcExceptionMapper::toStatusRuntimeException)
          .onErrorMap(mapper.GrpcExceptionMapper::toGrpcStatus);
    }
  }
}
