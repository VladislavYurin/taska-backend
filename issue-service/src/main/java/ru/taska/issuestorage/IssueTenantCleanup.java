package ru.taska.issuestorage;

import java.util.UUID;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.grpc.server.service.GrpcService;
import org.springframework.r2dbc.core.DatabaseClient;
import reactor.core.publisher.Mono;
import ru.taska.capability.ManagedDomainReads;
import ru.taska.r2dbc.TenantTransactionExecutor;
import ru.taska.security.tenant.TenantCleanupOwner;

@GrpcService
@org.springframework.context.annotation.Profile("tenant-storage")
public final class IssueTenantCleanup extends TenantCleanupOwner {
  private final TenantTransactionExecutor tx;

  public IssueTenantCleanup(
      ObjectProvider<ManagedDomainReads> clients, io.r2dbc.spi.ConnectionFactory factory) {
    super("issue-service", clients);
    tx = new TenantTransactionExecutor(factory);
  }

  @Override
  protected Mono<Boolean> clean(UUID t, UUID operation, UUID actor) {
    return tx.execute(db -> clean(db, t, operation, actor));
  }

  private Mono<Boolean> clean(DatabaseClient db, UUID t, UUID operation, UUID actor) {
    return db.sql(
            """
            SELECT NOT EXISTS(SELECT 1 FROM taska.issues WHERE tenant_id=:t)
                AND NOT EXISTS(SELECT 1 FROM taska.attachment_object_manifest WHERE tenant_id=:t AND state NOT IN ('DELETED','EXPIRED'))
                AND NOT EXISTS(SELECT 1 FROM taska.attachment_deletion_jobs WHERE tenant_id=:t AND state<>'COMPLETED')
                AND NOT EXISTS(SELECT 1 FROM taska.project_cleanup_receipts WHERE tenant_id=:t AND NOT completed) AS complete
            """)
        .bind("t", t)
        .map((r, m) -> r.get("complete", Boolean.class))
        .one();
  }
}
