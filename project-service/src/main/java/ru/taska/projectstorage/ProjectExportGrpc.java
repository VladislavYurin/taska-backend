package ru.taska.projectstorage;

import io.r2dbc.spi.ConnectionFactory;
import java.util.UUID;
import mapper.GrpcExceptionMapper;
import org.springframework.grpc.server.service.GrpcService;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.exception.*;
import ru.taska.r2dbc.TenantTransactionExecutor;
import ru.taska.security.tenant.*;

@GrpcService
public final class ProjectExportGrpc
    extends ReactorProjectExportServiceGrpc.ProjectExportServiceImplBase {
  private final TenantTransactionExecutor tx;

  public ProjectExportGrpc(ConnectionFactory factory) {
    tx = new TenantTransactionExecutor(factory);
  }

  @Override
  public Mono<ExportProjects> scope(Mono<ExportScopeQuery> request) {
    return RpcContextBridge.inbound(
            request.flatMap(
                q ->
                    ExportReadAuthority.tenant("readExportScope")
                        .flatMap(
                            t ->
                                tx.execute(
                                    db ->
                                        db.sql(
                                                """
                                                SELECT p.id,p.project_key,p.name,p.description,p.archived_at IS NOT NULL AS archived
                                                FROM taska.projects p WHERE p.tenant_id=:t AND p.admission_state='OPEN'
                                                AND NOT EXISTS (SELECT 1 FROM taska.project_deletion_operations d
                                                  WHERE d.tenant_id=p.tenant_id AND d.project_id=p.id)
                                                AND (:admin OR EXISTS (SELECT 1 FROM taska.project_members m WHERE m.tenant_id=p.tenant_id
                                                  AND m.project_id=p.id AND m.user_id=:actor AND m.root_membership_version=:generation))
                                                ORDER BY p.id
                                                """)
                                            .bind("t", t)
                                            .bind("admin", q.getTenantAdmin())
                                            .bind("actor", UUID.fromString(q.getActorId()))
                                            .bind("generation", q.getMembershipVersion())
                                            .fetch()
                                            .all()
                                            .map(
                                                row -> {
                                                  var p =
                                                      ExportProject.newBuilder()
                                                          .setProjectId(row.get("id").toString())
                                                          .setProjectKey(
                                                              row.get("project_key").toString())
                                                          .setName(row.get("name").toString())
                                                          .setArchived(
                                                              Boolean.TRUE.equals(
                                                                  row.get("archived")));
                                                  if (row.get("description") != null)
                                                    p.setDescription(
                                                        row.get("description").toString());
                                                  return p.build();
                                                })
                                            .collectList()
                                            .map(
                                                items ->
                                                    ExportProjects.newBuilder()
                                                        .addAllProjects(items)
                                                        .build())))))
        .onErrorMap(DomainException.class, GrpcExceptionMapper::toStatusRuntimeException)
        .onErrorMap(GrpcExceptionMapper::toGrpcStatus);
  }
}
