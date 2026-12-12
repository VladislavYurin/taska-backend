package ru.taska.tenant;

import java.util.*;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.context.annotation.*;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.scheduling.annotation.Scheduled;
import reactor.core.publisher.Mono;
import ru.taska.capability.ManagedDomainReads;
import ru.taska.r2dbc.TenantTransactionExecutor;
import ru.taska.security.tenant.*;

@Configuration(proxyBeanMethods = false)
@ConditionalOnExpression(
    "${taska.rpc.context.enabled:false} && '${taska.rpc.trust.snapshot:}' != ''")
class TenantDeletionConfiguration {
  @Bean
  TenantDeletionSources deletionSources(ManagedDomainReads reads) {
    return new TenantDeletionSources(reads);
  }

  @Bean
  TenantDeletions tenantDeletions(
      TenantTransactionExecutor tx, TenantDeletionSources sources, RpcTrustBackend primary) {
    return new TenantDeletions(tx, sources, primary);
  }

  @Bean
  TenantCleanupCoordinator cleanupCoordinator(
      TenantTransactionExecutor tx,
      SeatQuotaStore seats,
      ManagedDomainReads reads,
      FreeEligibilityLedger free) {
    return new TenantCleanupCoordinator(tx, seats, free, TenantCleanupCoordinator.clients(reads));
  }

  @Bean
  TenantDeletionWorker deletionWorker(
      DatabaseClient db,
      TenantTransactionExecutor tx,
      ManagedServiceContexts contexts,
      TenantDeletionSources sources,TenantCleanupCoordinator cleanup) {
    return new TenantDeletionWorker(db,tx,contexts,sources,cleanup);
  }
}

final class TenantDeletionWorker {
  private final DatabaseClient routing;
  private final TenantTransactionExecutor tx;
  private final ManagedServiceContexts contexts;
  private final TenantDeletionSources remote;
  private final TenantCleanupCoordinator cleanup;

  private record Job(UUID tenant, UUID id) {}

  TenantDeletionWorker(
      DatabaseClient routing,
      TenantTransactionExecutor tx,
      ManagedServiceContexts contexts,
      TenantDeletionSources remote) {
    this(routing,tx,contexts,remote,null);
  }
  TenantDeletionWorker(DatabaseClient routing,TenantTransactionExecutor tx,ManagedServiceContexts contexts,
                       TenantDeletionSources remote,TenantCleanupCoordinator cleanup){
    this.cleanup=cleanup;
    this.routing = routing;
    this.tx = tx;
    this.contexts = contexts;
    this.remote = remote;
  }

  @Scheduled(fixedDelayString = "${taska.tenant.deletion-poll-ms:3000}")
  public Mono<Void> poll() {
    return Mono.defer(
        () ->
            routing
                .sql(
                    """
                    WITH due AS (SELECT tenant_id FROM taska.tenant_deletion_dispatch WHERE due_at<=clock_timestamp()
                      ORDER BY due_at LIMIT 8 FOR UPDATE SKIP LOCKED)
                    UPDATE taska.tenant_deletion_dispatch d SET due_at=clock_timestamp()+interval '60 seconds'
                    FROM due WHERE due.tenant_id=d.tenant_id RETURNING d.tenant_id,d.id
                    """)
                .map((r, m) -> new Job(r.get("tenant_id", UUID.class), r.get("id", UUID.class)))
                .all()
                .concatMap(
                    job ->
                        contexts
                            .authorize(
                                "TENANT_CLEANUP",
                                "tenant-service",
                                "ru.taska.b2b.v1.TenantDeletionLifecycle/Advance",
                                "advanceTenantDeletion",
                                job.tenant(),
                                Set.of("tenant:close"),
                                new RpcContextSecurity.Policy(true, true))
                            .flatMap(
                                c -> RpcContextBridge.install(advance(job.tenant(), job.id()), c))
                            .onErrorResume(
                                error -> {
                                  org.slf4j.LoggerFactory.getLogger(TenantDeletionWorker.class)
                                      .warn("Tenant deletion awaits retry");
                                  return Mono.empty();
                                }))
                .then());
  }

  Mono<Void> advance(UUID tenant, UUID id) {
    return tx.execute(
            db ->
                db.sql(
                        """
                        SELECT d.id FROM taska.tenant_deletions d JOIN taska.tenants t ON t.id=d.tenant_id
                        WHERE d.tenant_id=:t AND d.id=:id AND t.lifecycle='DELETING' AND d.state IN ('ACCEPTED','RUNNING')
                        """)
                    .bind("t", tenant)
                    .bind("id", id)
                    .fetch()
                    .one())
        .flatMap(
            row -> {
              if (cleanup == null) return remote.stop(tenant, id);
              // Keep the two obligations independent. Any missing receipt remains first on retry.
              return cleanup
                  .revokeAccess(tenant, id)
                  .onErrorResume(
                      error -> {
                        org.slf4j.LoggerFactory.getLogger(TenantDeletionWorker.class)
                            .warn("Tenant access revocation awaits retry");
                        return Mono.empty();
                      })
                  .then(Mono.defer(() -> remote.stop(tenant, id)));
            })
        .filter(r -> r.getRenewalStopped())
        .flatMap(
            result ->
                tx.execute(
                    db ->
                        db.sql(
                                """
                                UPDATE taska.tenant_deletions SET billing_stopped=true,pending_finance=:pending,state='RUNNING',
                                   updated_at=clock_timestamp() WHERE tenant_id=:t AND id=:id AND state IN ('ACCEPTED','RUNNING')
                                   AND (NOT billing_stopped OR pending_finance<>:pending)
                                """)
                            .bind("t", tenant)
                            .bind("id", id)
                            .bind("pending", result.getPendingFinance())
                            .fetch()
                            .rowsUpdated()))
        .flatMap(updated -> cleanup == null ? Mono.empty() : cleanup.advance(tenant, id))
        .then();
  }
}
