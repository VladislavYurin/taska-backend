package ru.taska.issuestorage;

import com.google.protobuf.Empty;
import io.r2dbc.spi.ConnectionFactory;
import java.util.Set;
import java.util.UUID;
import mapper.GrpcExceptionMapper;
import org.springframework.grpc.server.service.GrpcService;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.r2dbc.TenantTransactionExecutor;
import ru.taska.security.tenant.*;

@GrpcService
public final class AccountAssignmentCleanup
    extends ReactorAssignmentCleanupServiceGrpc.AssignmentCleanupServiceImplBase {
  private final TenantTransactionExecutor tx;

  public AccountAssignmentCleanup(ConnectionFactory factory) {
    tx = new TenantTransactionExecutor(factory);
  }

  @Override
  public Mono<Empty> clearAssignments(Mono<AccountCleanupRequest> request) {
    return RpcContextBridge.inbound(
            request.flatMap(
                q ->
                    VerifiedTenantContext.current()
                        .flatMap(
                            c -> {
                              var claims = RpcContextBridge.details(c).getContext();
                              if (c.actorId() != null
                                  || c.tenantId() == null
                                  || !c.action().equals("clearAccountAssignments")
                                  || !c.scopes().equals(Set.of("account-security:offboard"))
                                  || claims.getCredentialKind()
                                      != CredentialKind.CREDENTIAL_KIND_SERVICE
                                  || !"auth-service".equals(claims.getIssuerService())
                                  || !"auth-service".equals(claims.getServiceIdentity())
                                  || !"ACCOUNT_SECURITY".equals(claims.getServicePurpose())
                                  || q.hasAcknowledgedTenantId()
                                  || !q.getUnknownFields().asMap().isEmpty())
                                return Mono.error(
                                    new DomainException(
                                        DomainStatus.PERMISSION_DENIED, "SCOPE_DENIED"));
                              return clear(
                                      UUID.fromString(c.tenantId()),
                                      UUID.fromString(q.getUserId()),
                                      UUID.fromString(q.getOperationId()))
                                  .thenReturn(Empty.getDefaultInstance());
                            })))
        .onErrorMap(DomainException.class, GrpcExceptionMapper::toStatusRuntimeException)
        .onErrorMap(GrpcExceptionMapper::toGrpcStatus);
  }

  Mono<Long> clear(UUID tenant, UUID former, UUID operation) {
    return tx.execute(
        db ->
            db.sql(
                    """
                    WITH removed AS (
                      UPDATE taska.issues SET assignee_id=NULL,version=version+1,updated_at=clock_timestamp()
                      WHERE tenant_id=:tenant AND assignee_id=:former
                      RETURNING tenant_id,id,version,project_id,updated_at
                    ), history AS (
                      INSERT INTO taska.issue_history(tenant_id,issue_id,event_type,actor_user_id,occurred_at,payload)
                      SELECT tenant_id,id,'UPDATED',:former,updated_at,
                        jsonb_build_object('action','ACCOUNT_REMOVED','previousAssigneeId',:former::text)
                      FROM removed
                    )
                    INSERT INTO taska.outbox_events(tenant_id,aggregate_type,aggregate_id,event_type,payload,
                      scope_kind,aggregate_version,schema_version,request_id)
                    SELECT tenant_id,'ISSUE',id,'UPDATED',
                      jsonb_build_object('issueId',id,'projectId',project_id,'version',version,'action','ACCOUNT_REMOVED'),
                      'TENANT',version,1,:request FROM removed
                    """)
                .bind("tenant", tenant)
                .bind("former", former)
                .bind("request", operation.toString())
                .fetch()
                .rowsUpdated());
  }
}
