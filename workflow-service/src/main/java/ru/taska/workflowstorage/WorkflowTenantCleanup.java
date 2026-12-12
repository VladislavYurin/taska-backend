package ru.taska.workflowstorage;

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
public final class WorkflowTenantCleanup extends TenantCleanupOwner {
  private final TenantTransactionExecutor tx;

  public WorkflowTenantCleanup(
      ObjectProvider<ManagedDomainReads> clients, io.r2dbc.spi.ConnectionFactory factory) {
    super("workflow-service", clients);
    tx = new TenantTransactionExecutor(factory);
  }

  @Override
  protected Mono<Boolean> clean(UUID t, UUID operation, UUID actor) {
    return tx.execute(db -> clean(db, t, operation, actor));
  }

  private Mono<Boolean> clean(DatabaseClient db, UUID t, UUID operation, UUID actor) {
    // Global templates and immutable resource identities remain as provenance for audit.
    return db.sql(
            """
            SELECT NOT EXISTS(SELECT 1 FROM taska.workflows WHERE tenant_id=:t)
              AND NOT EXISTS(SELECT 1 FROM taska.project_cleanup_receipts WHERE tenant_id=:t AND NOT completed) AS complete
            """)
        .bind("t", t)
        .map((r, m) -> r.get("complete", Boolean.class))
        .one()
        .filter(Boolean::booleanValue)
        .flatMap(
            done ->
                db.sql(
                        "INSERT INTO taska.tenant_cleanup_receipts(tenant_id,operation_id)"
                            + " VALUES(:t,:op) ON CONFLICT DO NOTHING")
                    .bind("t", t)
                    .bind("op", operation)
                    .fetch()
                    .rowsUpdated()
                    .then(
                        db.sql("DELETE FROM taska.workflow_template_instances WHERE tenant_id=:t")
                            .bind("t", t)
                            .fetch()
                            .rowsUpdated())
                    .then(
                        db.sql("DELETE FROM taska.tenant_workflow_templates WHERE tenant_id=:t")
                            .bind("t", t)
                            .fetch()
                            .rowsUpdated())
                    .thenReturn(true))
        .defaultIfEmpty(false);
  }
}
