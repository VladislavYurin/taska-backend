package ru.taska.tenant;

import java.time.*;
import java.util.*;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.scheduling.annotation.Scheduled;
import reactor.core.publisher.Mono;
import ru.taska.jobs.TenantWorkScheduler;
import ru.taska.r2dbc.TenantTransactionExecutor;
import ru.taska.security.tenant.*;

final class TenantExportWorker {
  private static final String RPC = "ru.taska.b2b.v1.TenantExportLifecycle/Run";
  private final DatabaseClient routing;
  private final TenantTransactionExecutor tx;
  private final ManagedServiceContexts contexts;
  private final TenantExports service;
  private final WorkspaceSources sources;
  private final long ttl, limit;

  TenantExportWorker(
      DatabaseClient routing,
      TenantTransactionExecutor tx,
      ManagedServiceContexts contexts,
      TenantExports service,
      WorkspaceSources sources,
      Duration ttl,
      long limit) {
    this.routing = routing;
    this.tx = tx;
    this.contexts = contexts;
    this.service = service;
    this.sources = sources;
    if (ttl.toSeconds() < 1 || limit < 1024 || limit > 268435456)
      throw new IllegalArgumentException("Invalid export bounds");
    this.ttl = ttl.toSeconds();
    this.limit = limit;
  }

  @Scheduled(fixedDelayString = "${taska.exports.poll-ms:2000}")
  public Mono<Void> poll() {
    return Mono.defer(
            () ->
                new TenantWorkScheduler(routing, "EXPORT")
                    .run(
                        1,
                        lease ->
                            contexts
                                .authorize(
                                    "EXPORT_BUILD",
                                    "tenant-service",
                                    RPC,
                                    "runTenantExport",
                                    lease.tenantId(),
                                    Set.of("export:build"),
                                    new RpcContextSecurity.Policy(true, true))
                                .flatMap(c -> RpcContextBridge.install(dispatch(lease), c))))
        .then();
  }

  Mono<Void> dispatch(TenantWorkScheduler.Lease lease) {
    var tenant = lease.tenantId();
    return routing
        .sql(
            "SELECT id FROM taska.tenant_export_dispatch WHERE tenant_id=:t AND "
                + "due_at<=clock_timestamp() ORDER BY due_at,id LIMIT 1")
        .bind("t", tenant)
        .map((r, m) -> r.get("id", UUID.class))
        .one()
        .flatMap(id -> run(tenant, id, lease))
        .then(
            routing
                .sql(
                    "SELECT due_at FROM taska.tenant_export_dispatch WHERE tenant_id=:t "
                        + "ORDER BY due_at,id LIMIT 1")
                .bind("t", tenant)
                .map((r, m) -> r.get("due_at", OffsetDateTime.class).toInstant())
                .one()
                .doOnNext(lease::next))
        .then();
  }

  private <R> Mono<R> fenced(
      TenantWorkScheduler.Lease partition,
      java.util.function.Function<DatabaseClient, Mono<R>> work) {
    return tx.execute(db -> partition.fence(db).then(Mono.defer(() -> work.apply(db))));
  }

  private Mono<Void> run(UUID tenant, UUID id, TenantWorkScheduler.Lease partition) {
    UUID lease = UUID.randomUUID();
    return fenced(
            partition,
            db ->
                db.sql(
                        """
                        UPDATE taska.tenant_export_dispatch SET due_at=clock_timestamp()+interval '6 minutes'
                        WHERE tenant_id=:t AND id=:id AND due_at<=clock_timestamp() RETURNING id
                        """)
                    .bind("id", id)
                    .bind("t", tenant)
                    .fetch()
                    .one()
                    .flatMap(
                        claim ->
                            expire(db, tenant, id)
                                .flatMap(
                                    expired ->
                                        expired
                                            ? remove(db, tenant, id)
                                                .then(Mono.<TenantExports.Job>empty())
                                            : TenantExports.running(db, tenant, id, lease))))
        .flatMap(
            job ->
                service
                    .current(job)
                    .flatMap(
                        scope ->
                            new WorkspaceArchive(
                                    sources,
                                    tenant,
                                    limit,
                                    Mono.defer(() -> service.current(job).then()))
                                .build(scope, job.files()))
                    .flatMap(data -> service.current(job).thenReturn(data))
                    .timeout(Duration.ofMinutes(5))
                    .flatMap(data -> publish(tenant, id, lease, data, partition))
                    .onErrorResume(error -> retry(tenant, id, lease, partition)));
  }

  private Mono<Boolean> expire(DatabaseClient db, UUID tenant, UUID id) {
    return db.sql(
            """
            UPDATE taska.tenant_exports SET archive=NULL,state='EXPIRED'
            WHERE tenant_id=:t AND id=:id AND state='READY' AND expires_at<=clock_timestamp()
            """)
        .bind("id", id)
        .bind("t", tenant)
        .fetch()
        .rowsUpdated()
        .map(n -> n == 1);
  }

  private Mono<Void> remove(DatabaseClient db, UUID tenant, UUID id) {
    return db.sql("DELETE FROM taska.tenant_export_dispatch WHERE tenant_id=:t AND id=:id")
        .bind("id", id)
        .bind("t", tenant)
        .fetch()
        .rowsUpdated()
        .then();
  }

  Mono<Void> publish(
      UUID tenant, UUID id, UUID lease, byte[] data, TenantWorkScheduler.Lease partition) {
    return fenced(
        partition,
        db ->
            db.sql(
                    """
                    WITH moment AS (SELECT clock_timestamp() AS ready), saved AS (
                      UPDATE taska.tenant_exports SET state='READY',lease_id=NULL,archive=:bytes,checksum=:hash,
                        size_bytes=:length,ready_at=moment.ready,expires_at=moment.ready+:ttl * interval '1 second'
                      FROM moment WHERE tenant_id=:t AND id=:id AND lease_id=:lease AND state='RUNNING' AND ready_at IS NULL
                      RETURNING expires_at
                    )
                    UPDATE taska.tenant_export_dispatch d SET due_at=saved.expires_at FROM saved
                      WHERE d.tenant_id=:t AND d.id=:id
                    """)
                .bind("bytes", data)
                .bind("hash", TenantExports.checksum(data))
                .bind("length", (long) data.length)
                .bind("ttl", ttl)
                .bind("t", tenant)
                .bind("id", id)
                .bind("lease", lease)
                .fetch()
                .rowsUpdated()
                .then());
  }

  private Mono<Void> retry(UUID tenant, UUID id, UUID lease, TenantWorkScheduler.Lease partition) {
    return fenced(
        partition,
        db ->
            db.sql(
                    """
                    UPDATE taska.tenant_exports SET lease_id=NULL,state=CASE WHEN attempts>=5 THEN 'FAILED' ELSE 'QUEUED' END
                    WHERE tenant_id=:t AND id=:id AND lease_id=:lease AND state='RUNNING' RETURNING state
                    """)
                .bind("t", tenant)
                .bind("id", id)
                .bind("lease", lease)
                .fetch()
                .one()
                .flatMap(
                    row ->
                        "FAILED".equals(row.get("state"))
                            ? remove(db, tenant, id)
                            : db.sql(
                                    "UPDATE taska.tenant_export_dispatch SET"
                                        + " due_at=clock_timestamp()+interval '15 seconds' WHERE"
                                        + " tenant_id=:t AND id=:id")
                                .bind("id", id)
                                .bind("t", tenant)
                                .fetch()
                                .rowsUpdated()
                                .then()));
  }
}
