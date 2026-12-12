package ru.taska.tenant;

import java.time.Duration;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.context.annotation.*;
import org.springframework.r2dbc.core.DatabaseClient;
import ru.taska.capability.ManagedDomainReads;
import ru.taska.r2dbc.TenantTransactionExecutor;
import ru.taska.security.tenant.*;

@Configuration(proxyBeanMethods = false)
@ConditionalOnExpression(
    "${taska.rpc.context.enabled:false} && '${taska.rpc.trust.snapshot:}' != ''")
class TenantExportConfiguration {
  @Bean
  WorkspaceSources exportSources(ManagedDomainReads reads) {
    return new WorkspaceSources(reads);
  }

  @Bean
  TenantExports tenantExports(
      TenantTransactionExecutor tx, WorkspaceSources sources, RpcTrustBackend authority) {
    return new TenantExports(tx, sources, authority);
  }

  @Bean
  TenantExportWorker tenantExportWorker(
      DatabaseClient db,
      TenantTransactionExecutor tx,
      ManagedServiceContexts contexts,
      TenantExports exports,
      WorkspaceSources sources,
      @Value("${taska.exports.ttl:PT24H}") Duration ttl,
      @Value("${taska.exports.max-bytes:67108864}") long limit) {
    return new TenantExportWorker(db, tx, contexts, exports, sources, ttl, limit);
  }
}
