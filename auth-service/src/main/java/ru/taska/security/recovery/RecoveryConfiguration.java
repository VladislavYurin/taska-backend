package ru.taska.security.recovery;

import java.time.Clock;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.transaction.reactive.TransactionalOperator;
import ru.taska.security.PasswordHashService;
import ru.taska.util.PasswordValidator;

@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(name = "taska.b2b.sessions.enabled", havingValue = "true")
public class RecoveryConfiguration {
  @Bean
  RecoverySecrets recoverySecrets(
      @Value("${taska.b2b.recovery.keys:}") String keys,
      @Value("${taska.b2b.recovery.active-key:}") String active,
      @Value("${taska.b2b.recovery.reset-url:https://taska.ozero.dev/reset-password}") String url) {
    return new RecoverySecrets(keys, active, url);
  }

  @Bean
  RecoveryRetention recoveryRetention(PasswordRecoveryStore store) {
    return new RecoveryRetention(store);
  }

  static final class RecoveryRetention {
    private final PasswordRecoveryStore store;
    private final java.util.concurrent.atomic.AtomicBoolean running =
        new java.util.concurrent.atomic.AtomicBoolean();

    RecoveryRetention(PasswordRecoveryStore store) {
      this.store = store;
    }

    @org.springframework.scheduling.annotation.Scheduled(
        fixedDelayString = "${taska.b2b.recovery.cleanup-delay:3600000}")
    public void cleanup() {
      if (!running.compareAndSet(false, true)) return;
      store
          .cleanup()
          .timeout(java.time.Duration.ofSeconds(30))
          .doFinally(ignored -> running.set(false))
          .subscribe(
              ignored -> {},
              error ->
                  org.slf4j.LoggerFactory.getLogger(RecoveryRetention.class)
                      .warn("Recovery retention unavailable"));
    }
  }

  @Bean
  PasswordRecoveryStore passwordRecoveryStore(
      DatabaseClient db,
      @org.springframework.beans.factory.annotation.Qualifier("transactionalOperator")
          TransactionalOperator tx,
      RecoverySecrets secrets,
      PasswordValidator validator,
      PasswordHashService passwords) {
    return new PasswordRecoveryStore(db, tx, secrets, validator, passwords, Clock.systemUTC());
  }
}
