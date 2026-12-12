package ru.taska.projectstorage;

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
public final class ProjectTenantCleanup extends TenantCleanupOwner {
  private final TenantTransactionExecutor tx;

  public ProjectTenantCleanup(
      ObjectProvider<ManagedDomainReads> clients, io.r2dbc.spi.ConnectionFactory factory) {
    super("project-service", clients);
    tx = new TenantTransactionExecutor(factory);
  }

  @Override
  protected Mono<Boolean> clean(UUID t, UUID operation, UUID actor) {
    return tx.execute(db -> clean(db, t, operation, actor));
  }

  private Mono<Boolean> clean(DatabaseClient db, UUID t, UUID operation, UUID actor) {
    return db.sql(
            """
            INSERT INTO taska.project_deletion_operations
             (tenant_id,id,project_id,actor_id,authority,credential_kind,actor_generation,membership_generation,
              policy_version,request_id,request_key,expected_version,confirmed_key)
            SELECT p.tenant_id,gen_random_uuid(),p.id,:actor,:authority,'CREDENTIAL_KIND_SERVICE','1','0',
              'tenant-deletion',:op,p.id,p.version,p.project_key FROM taska.projects p WHERE p.tenant_id=:t
              AND NOT EXISTS(SELECT 1 FROM taska.project_deletion_operations d
                             WHERE d.tenant_id=p.tenant_id AND d.project_id=p.id)
            ORDER BY p.id LIMIT 32 FOR UPDATE OF p
            ON CONFLICT(tenant_id,project_id) DO NOTHING
            """)
        .bind("t", t)
        .bind("actor", actor)
        .bind("authority", "tenant-deletion/" + operation)
        .bind("op", operation)
        .fetch()
        .rowsUpdated()
        .then(
            db.sql(
                    """
                    SELECT NOT EXISTS(SELECT 1 FROM taska.projects WHERE tenant_id=:t)
                      AND NOT EXISTS(SELECT 1 FROM taska.project_deletion_operations WHERE tenant_id=:t AND state<>'SUCCEEDED') AS complete
                    """)
                .bind("t", t)
                .map((r, m) -> r.get("complete", Boolean.class))
                .one());
  }
}
