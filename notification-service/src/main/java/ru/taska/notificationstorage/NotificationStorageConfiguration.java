package ru.taska.notificationstorage;

import io.r2dbc.spi.ConnectionFactory;
import java.time.Clock;
import java.time.Duration;
import java.util.Map;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.*;
import org.springframework.r2dbc.core.DatabaseClient;
import ru.taska.capability.ManagedDomainReads;
import ru.taska.capability.TenantDecisionFacts;
import ru.taska.jobs.TenantWorkScheduler;
import ru.taska.r2dbc.TenantTransactionExecutor;
import ru.taska.security.tenant.RpcTrustBackend;

@Configuration(proxyBeanMethods = false)
@Profile("tenant-storage")
public class NotificationStorageConfiguration {
  @Bean
  public liquibase.integration.spring.SpringLiquibase notificationTenantLiquibase(
      @Value("${spring.liquibase.url}") String url,
      @Value("${spring.liquibase.user}") String user,
      @Value("${spring.liquibase.password}") String password) {
    var source =
        new org.springframework.jdbc.datasource.DriverManagerDataSource(url, user, password);
    var owner =
        new org.springframework.jdbc.datasource.DelegatingDataSource(source) {
          @Override
          public java.sql.Connection getConnection() throws java.sql.SQLException {
            var connection = super.getConnection();
            try (var statement = connection.createStatement()) {
              statement.execute("SET ROLE taska_notification_migrator");
              return connection;
            } catch (java.sql.SQLException error) {
              connection.close();
              throw error;
            }
          }
        };
    var migration = new liquibase.integration.spring.SpringLiquibase();
    migration.setDataSource(owner);
    migration.setChangeLog("classpath:db/notification-tenant/changelog.json");
    migration.setLiquibaseSchema("notification_liquibase");
    return migration;
  }

  @Bean
  @DependsOn("notificationTenantLiquibase")
  public org.springframework.beans.factory.InitializingBean safeNotificationRuntime(
      ConnectionFactory factory, @Value("${taska.rpc.context.enabled:false}") boolean trusted) {
    return () -> {
      if (!trusted)
        throw new IllegalStateException("Native notification requires current RPC authority");
      Boolean safe =
          DatabaseClient.create(factory)
              .sql(
                  """
                  SELECT current_user='taska_notification_app' AND NOT
                  (rolsuper OR rolinherit OR rolbypassrls OR rolcreatedb OR rolcreaterole OR rolreplication)
                  AND NOT EXISTS(SELECT 1 FROM pg_auth_members WHERE member=r.oid OR roleid=r.oid)
                  AND NOT EXISTS(SELECT 1 FROM pg_class WHERE relowner=r.oid AND relnamespace='taska'::regnamespace)
                  AS safe FROM pg_roles r WHERE rolname=current_user
                  """)
              .map((r, m) -> r.get("safe", Boolean.class))
              .one()
              .block(Duration.ofSeconds(10));
      if (!Boolean.TRUE.equals(safe))
        throw new IllegalStateException("Unsafe notification runtime role");
    };
  }

  @Bean
  TenantDecisionFacts notificationDecisionFacts(
      ConnectionFactory factory, ManagedDomainReads reads, RpcTrustBackend identity) {
    return new TenantDecisionFacts(
        new TenantTransactionExecutor(factory), reads, identity, Map.of(), Clock.systemUTC());
  }

  @Bean
  @DependsOn("safeNotificationRuntime")
  NativeNotificationStore nativeNotificationStore(
      ConnectionFactory factory,
      org.springframework.transaction.reactive.TransactionalOperator tx) {
    return new NativeNotificationStore(
        new TenantTransactionExecutor(factory),
        DatabaseClient.create(factory),
        tx,
        Clock.systemUTC());
  }

  @Bean
  @DependsOn("safeNotificationRuntime")
  TenantWorkScheduler notificationEmailWorkScheduler(ConnectionFactory factory) {
    return new TenantWorkScheduler(DatabaseClient.create(factory), "EMAIL");
  }

  @Bean
  @DependsOn("safeNotificationRuntime")
  NativeDeliveryStore nativeDeliveryStore(
      ConnectionFactory factory,
      org.springframework.transaction.reactive.TransactionalOperator tx) {
    return new NativeDeliveryStore(
        new TenantTransactionExecutor(factory), DatabaseClient.create(factory), tx);
  }
}
