package ru.taska.billing.retention;

import io.r2dbc.spi.ConnectionFactory;
import java.security.PublicKey;
import java.util.Set;
import java.util.UUID;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.*;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.capability.ManagedDomainReads;

@Configuration(proxyBeanMethods = false)
@EnableScheduling
public class BillingRetentionConfiguration {
  /**
   * Installed separately by the approved owner. No fallback to the business role or caller input.
   */
  public interface Authority {
    ConnectionFactory job();

    PublicKey verificationKey();

    Flux<Target> dueIncludingUnconfirmed();
  }

  public record Target(UUID tenant, String dataset, UUID recordId, UUID caseId) {}

  private final ObjectProvider<Authority> authority;
  private final ObjectProvider<ManagedDomainReads> clients;

  public BillingRetentionConfiguration(
      ObjectProvider<Authority> authority, ObjectProvider<ManagedDomainReads> clients) {
    this.authority = authority;
    this.clients = clients;
  }

  private Mono<RetentionResult> request(RetentionStep step) {
    return Mono.defer(
        () -> {
          var client = clients.getObject();
          return client.service(
              "RETENTION",
              "tenant-service",
              RetentionControlServiceGrpc.getProcessMethod().getFullMethodName(),
              "processRetentionStep",
              null,
              Set.of("retention:process"),
              true,
              c -> step.toBuilder().setContext(c).build(),
              (q, headers) ->
                  ReactorRetentionControlServiceGrpc.newReactorStub(
                          client.channel("tenant-service"))
                      .withInterceptors(headers)
                      .process(q));
        });
  }

  Flux<BillingRetentionWorker.Outcome> sweep() {
    return Flux.defer(
        () -> {
          var source = authority.getIfAvailable();
          if (source == null || source.verificationKey() == null)
            return Flux.just(BillingRetentionWorker.Outcome.HELD);
          var worker =
              new BillingRetentionWorker(source.job(), source.verificationKey(), this::request);
          return source
              .dueIncludingUnconfirmed()
              .concatMap(
                  k ->
                      worker
                          .process(
                              new AccountingEvidence.Scope(
                                  k.tenant(), k.dataset(), k.recordId(), k.caseId()))
                          .onErrorResume(
                              error -> {
                                org.slf4j.LoggerFactory.getLogger(getClass())
                                    .warn("Billing retention pending owner verification");
                                return Mono.just(BillingRetentionWorker.Outcome.HELD);
                              }));
        });
  }

  @Scheduled(fixedDelayString = "${billing.retention.poll-interval:PT1H}")
  public Mono<Void> poll() {
    return sweep().then();
  }
}
