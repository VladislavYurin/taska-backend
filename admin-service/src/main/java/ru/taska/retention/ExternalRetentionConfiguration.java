package ru.taska.retention;

import io.r2dbc.spi.ConnectionFactory;
import java.util.UUID;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;
import reactor.core.publisher.Mono;
import ru.taska.capability.ManagedDomainReads;

/** Deliberately opt-in. The ordinary admin-service has no authority for external objects. */
@Configuration(proxyBeanMethods = false)
@EnableScheduling
@ConditionalOnProperty(name = "taska.retention.external.enabled", havingValue = "true")
public class ExternalRetentionConfiguration {
  @Bean
  ExternalRetentionWorker externalRetentionWorker(
      Environment env,
      ConnectionFactory factory,
      ExternalRetentionProvider provider,
      ManagedDomainReads client) {
    if (!provider.owner().equals(env.getRequiredProperty("spring.application.name"))
        || !provider
            .id()
            .equals(
                UUID.fromString(env.getRequiredProperty("taska.retention.external.provider-id"))))
      throw new IllegalStateException("Inventory provider identity mismatch");
    return new ExternalRetentionWorker(factory, provider, client);
  }

  @Bean
  Poller externalRetentionPoller(ExternalRetentionWorker worker) {
    return new Poller(worker);
  }

  record Poller(ExternalRetentionWorker worker) {
    @Scheduled(fixedDelayString = "${taska.retention.external.poll-interval:PT1M}")
    Mono<Void> poll() {
      return Mono.defer(worker::poll);
    }
  }
}
