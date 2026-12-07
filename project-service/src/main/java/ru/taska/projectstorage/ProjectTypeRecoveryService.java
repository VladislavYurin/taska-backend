package ru.taska.projectstorage;

import java.util.List;
import java.util.UUID;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import ru.taska.capability.TypeOperationAuthority;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.security.tenant.VerifiedTenantContext;

/** Общий ограниченный worklist создания и удаления: максимум 20 операций за проход компании. */
public final class ProjectTypeRecoveryService {
  public record Operation(UUID project, UUID operation, String kind) {}

  private final TenantProjectStore store;
  private final TenantProjectTypeLifecycle creation;
  private final TenantTypeDeletion deletion;

  public ProjectTypeRecoveryService(
      TenantProjectStore store, TenantProjectTypeLifecycle creation, TenantTypeDeletion deletion) {
    this.store = store;
    this.creation = creation;
    this.deletion = deletion;
  }

  public Mono<List<Operation>> recoveryWorklist() {
    return VerifiedTenantContext.current()
        .flatMap(
            c -> {
              TypeOperationAuthority.requireRecovery(c);
              UUID tenant = UUID.fromString(c.tenantId());
              return store.execute(
                  s ->
                      s.database()
                          .sql(
                              """
SELECT o.project_id,o.id,o.kind FROM taska.project_type_operations o
LEFT JOIN taska.issue_type_creations c ON c.tenant_id=o.tenant_id AND c.project_id=o.project_id AND c.id=o.id
LEFT JOIN taska.issue_type_deletions d ON d.tenant_id=o.tenant_id AND d.project_id=o.project_id AND d.id=o.id
WHERE o.tenant_id=:t AND ((o.kind='CREATE_TYPE' AND c.binding_released=false AND c.updated_at<now()-interval '60 seconds')
 OR (o.kind='DELETE_TYPE' AND d.reservation_released=false AND d.updated_at<now()-interval '60 seconds'))
ORDER BY COALESCE(c.updated_at,d.updated_at),o.id LIMIT 20
""")
                          .bind("t", tenant)
                          .map(
                              (r, m) ->
                                  new Operation(
                                      r.get("project_id", UUID.class),
                                      r.get("id", UUID.class),
                                      r.get("kind", String.class)))
                          .all()
                          .collectList()
                          .flatMap(
                              items ->
                                  Flux.fromIterable(items)
                                      .concatMap(
                                          item -> {
                                            String table =
                                                item.kind().equals("CREATE_TYPE")
                                                    ? "issue_type_creations"
                                                    : "issue_type_deletions";
                                            return s.database()
                                                .sql(
                                                    "UPDATE taska."
                                                        + table
                                                        + " SET updated_at=now() WHERE tenant_id=:t"
                                                        + " AND project_id=:p AND id=:o")
                                                .bind("t", tenant)
                                                .bind("p", item.project())
                                                .bind("o", item.operation())
                                                .then()
                                                .thenReturn(item);
                                          })
                                      .collectList()));
            });
  }

  public Mono<Void> recover(UUID project, UUID operation) {
    return VerifiedTenantContext.current()
        .flatMap(
            c -> {
              TypeOperationAuthority.requireRecovery(c);
              return store
                  .execute(s -> s.operations().find(project, operation))
                  .switchIfEmpty(
                      Mono.error(
                          new DomainException(DomainStatus.NOT_FOUND, "TYPE_OPERATION_NOT_FOUND")))
                  .flatMap(
                      gate ->
                          switch (gate.getKind()) {
                            case "CREATE_TYPE" -> creation.recoverCreation(project, operation);
                            case "DELETE_TYPE" -> deletion.recover(project, operation);
                            default ->
                                Mono.error(
                                    new DomainException(
                                        DomainStatus.PERMISSION_DENIED,
                                        "TYPE_RECOVERY_CANNOT_ADMIT"));
                          });
            });
  }
}
