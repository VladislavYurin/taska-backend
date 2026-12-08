package ru.taska.security.account;

import java.time.Clock;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.*;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.transaction.reactive.TransactionalOperator;
import ru.taska.security.gateway.GatewayCredentialResolver;

@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(name = "taska.b2b.sessions.enabled", havingValue = "true")
public class AccountDeletionConfiguration {
  @Bean
  AccountDeletionStore accountDeletionStore(
      DatabaseClient db,
      @Qualifier("transactionalOperator") TransactionalOperator tx,
      AccountSecurityKeys keys,
      GatewayCredentialResolver credentials,
      AccountDeletionDependencies remote) {
    return new AccountDeletionStore(db, tx, keys, credentials, remote, Clock.systemUTC());
  }
}
