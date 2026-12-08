package ru.taska.security.account;

import java.time.Clock;
import org.springframework.beans.factory.annotation.*;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.*;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.transaction.reactive.TransactionalOperator;
import ru.taska.security.PasswordHashService;

@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(name = "taska.b2b.sessions.enabled", havingValue = "true")
public class EmailChangeConfiguration {
  @Bean
  AccountSecurityKeys accountSecurityKeys(
      @Value("${taska.b2b.account-security.keys:}") String keys,
      @Value("${taska.b2b.account-security.active-key:}") String active) {
    return new AccountSecurityKeys(keys, active);
  }

  @Bean
  EmailChangeStore emailChangeStore(
      DatabaseClient db,
      @Qualifier("transactionalOperator") TransactionalOperator tx,
      AccountSecurityKeys keys,
      PasswordHashService passwords) {
    return new EmailChangeStore(db, tx, keys, passwords, Clock.systemUTC());
  }

  @Bean
  EmailChangeRetention emailChangeRetention(EmailChangeStore store) {
    return new EmailChangeRetention(store);
  }

  static final class EmailChangeRetention {
    private final EmailChangeStore store;
    private final java.util.concurrent.atomic.AtomicBoolean running =
        new java.util.concurrent.atomic.AtomicBoolean();

    EmailChangeRetention(EmailChangeStore store) {
      this.store = store;
    }

    @org.springframework.scheduling.annotation.Scheduled(
        fixedDelayString = "${taska.b2b.account-security.cleanup-delay:3600000}")
    public void cleanup() {
      if (!running.compareAndSet(false, true)) return;
      store
          .cleanup()
          .timeout(java.time.Duration.ofSeconds(30))
          .doFinally(ignored -> running.set(false))
          .subscribe(
              ignored -> {},
              error ->
                  org.slf4j.LoggerFactory.getLogger(EmailChangeRetention.class)
                      .warn("Email change retention unavailable"));
    }
  }
}
