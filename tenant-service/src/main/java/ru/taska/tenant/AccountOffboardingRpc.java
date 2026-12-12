package ru.taska.tenant;

import io.r2dbc.spi.ConnectionFactory;
import java.util.UUID;
import mapper.GrpcExceptionMapper;
import org.springframework.grpc.server.service.GrpcService;
import org.springframework.r2dbc.connection.R2dbcTransactionManager;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.security.tenant.*;

@GrpcService
public class AccountOffboardingRpc
    extends ReactorAccountOffboardingServiceGrpc.AccountOffboardingServiceImplBase {
  private final DatabaseClient db;
  private final TransactionalOperator tx;

  private final SeatQuotaStore seats;
  private final FreeEligibilityLedger free;

  public AccountOffboardingRpc(
      ConnectionFactory factory, SeatQuotaStore seats, FreeEligibilityLedger free) {
    this.seats = seats;
    this.free = free;
    db = DatabaseClient.create(factory);
    tx = TransactionalOperator.create(new R2dbcTransactionManager(factory));
  }

  private Mono<AccountDeletionPrerequisites> run(
      AccountOffboardingRequest q, String action, String function) {
    UUID user = TenantRegistryService.uuid(q.getUserId());
    boolean read = function.equals("account_deletion_prerequisites");
    UUID operation = read ? null : TenantRegistryService.uuid(q.getOperationId());
    if (!q.getUnknownFields().asMap().isEmpty())
      return Mono.error(
          TenantRegistryService.fail(
              ru.taska.exception.DomainStatus.INVALID_ARGUMENT, "VALIDATION_FAILED"));
    return AccountSecurityAuthority.require("auth-service", action, "account-security:offboard")
        .then(
            tx.transactional(
                db.sql("SELECT set_config('app.account_deletion_actor',:u,true)")
                    .bind("u", user.toString())
                    .fetch()
                    .one()
                    .then(
                        Mono.defer(
                            () -> {
                              var s =
                                  db.sql(
                                          "SELECT taska."
                                              + function
                                              + "(:u"
                                              + (read ? "" : ",:o")
                                              + ")::text AS result")
                                      .bind("u", user);
                              if (!read) s = s.bind("o", operation);
                              return s.map(
                                      (r, m) ->
                                          AccountDeletionPrerequisites.newBuilder()
                                              .setJson(
                                                  function.equals("release_account_admission")
                                                      ? "{}"
                                                      : r.get("result", String.class))
                                              .build())
                                  .one();
                            }))));
  }

  @Override
  public Mono<AccountCleanupResult> advanceCleanup(Mono<AccountCleanupRequest> request) {
    return safe(
        request.flatMap(
            q ->
                AccountSecurityAuthority.require(
                        "auth-service", "advanceAccountCleanup", "account-security:offboard")
                    .then(
                        Mono.defer(
                            () -> {
                              if (!q.getUnknownFields().asMap().isEmpty())
                                throw TenantRegistryService.fail(
                                    ru.taska.exception.DomainStatus.INVALID_ARGUMENT,
                                    "VALIDATION_FAILED");
                              return advance(
                                  TenantRegistryService.uuid(q.getUserId()),
                                  TenantRegistryService.uuid(q.getOperationId()),
                                  q.hasAcknowledgedTenantId()
                                      ? TenantRegistryService.uuid(q.getAcknowledgedTenantId())
                                      : null);
                            }))));
  }

  private Mono<Void> bindActor(UUID user) {
    return db.sql("SELECT set_config('app.account_deletion_actor',:u,true)")
        .bind("u", user.toString())
        .then();
  }

  Mono<AccountCleanupResult> advance(UUID user, UUID operation, UUID ack) {
    var query =
        db.sql("SELECT * FROM taska.next_account_cleanup(:u,:o,:ack)")
            .bind("u", user)
            .bind("o", operation);
    var next = ack == null ? query.bindNull("ack", UUID.class) : query.bind("ack", ack);
    return tx.transactional(
            bindActor(user)
                .then(next.fetch().one())
                .flatMap(
                    row -> {
                      UUID company = (UUID) row.get("company");
                      if (company == null)
                        return Mono.just(
                            AccountCleanupResult.newBuilder()
                                .setCompleted(Boolean.TRUE.equals(row.get("completed")))
                                .build());
                      return detach(user, operation, company)
                          .thenReturn(
                              AccountCleanupResult.newBuilder()
                                  .setPendingTenantId(company.toString())
                                  .build());
                    }))
        .flatMap(
            step -> {
              if (step.getCompleted() || step.hasPendingTenantId()) return Mono.just(step);
              // KMS and identity reads happen outside the membership transaction.
              return free.minimizeClosedAccount(user, operation)
                  .then(
                      tx.transactional(
                          bindActor(user)
                              .then(
                                  db.sql("SELECT taska.complete_account_cleanup(:u,:o)")
                                      .bind("u", user)
                                      .bind("o", operation)
                                      .then())))
                  .thenReturn(AccountCleanupResult.newBuilder().setCompleted(true).build());
            });
  }

  private Mono<Void> detach(UUID user, UUID operation, UUID company) {
    return db.sql("SELECT set_config('app.tenant_id',:tenant,true)")
        .bind("tenant", company.toString())
        .then()
        .then(
            db.sql(
                    "SELECT id FROM taska.tenants WHERE id=:t AND (owner_id<>:u OR lifecycle IN"
                        + " ('DELETED','OWNER_CANCELLED')) FOR UPDATE")
                .bind("t", company)
                .bind("u", user)
                .fetch()
                .one()
                .switchIfEmpty(
                    Mono.error(
                        TenantRegistryService.fail(
                            ru.taska.exception.DomainStatus.FAILED_PRECONDITION,
                            "OWNER_MEMBERSHIP_PROTECTED"))))
        .then(
            db.sql(
                    """
                    WITH prior AS (
                      SELECT * FROM taska.tenant_memberships WHERE tenant_id=:t AND user_id=:u
                        AND status IN ('ACTIVE','SUSPENDED') FOR UPDATE
                    ), removed AS (
                      UPDATE taska.tenant_memberships m SET status='REMOVED',removed_at=now(),version=m.version+1
                      FROM prior p WHERE m.user_id=p.user_id AND m.tenant_id=p.tenant_id
                      RETURNING m.role,m.version,p.status AS previous
                    ), changed AS (
                      UPDATE taska.tenants SET membership_version=membership_version+1,updated_at=now()
                      WHERE id=:t AND EXISTS(SELECT 1 FROM removed)
                    ), logged AS (
                      INSERT INTO taska.membership_audit(id,tenant_id,actor_id,target_user_id,action,result,old_role,
                        new_role,old_status,new_status,membership_version,operation_id,created_at)
                      SELECT gen_random_uuid(),:t,:u,:u,'removeTenantMember','SUCCEEDED',role,role,previous,'REMOVED',version,:o,now()
                      FROM removed
                    )
                    INSERT INTO taska.outbox_events(id,tenant_id,aggregate_type,aggregate_id,aggregate_version,
                      event_type,schema_version,payload,operation_id,status,created_at)
                    SELECT gen_random_uuid(),:t,'MEMBERSHIP',:u,version,'TenantMembershipChanged',2,
                      jsonb_build_object('tenantId',:t::text,'userId',:u::text,'actorId',:u::text,'role',role,
                        'status','REMOVED','result','SUCCEEDED','previousVersion',version-1,'revokedAt',now(),
                        'cleanupScopes',jsonb_build_array('PROJECT_GRANTS','ISSUE_ASSIGNMENTS','PENDING_INVITATIONS')),
                      :o,'NEW',now() FROM removed
                    """)
                .bind("t", company)
                .bind("u", user)
                .bind("o", operation)
                .then())
        .then(PendingInvitations.revokeForClosedAccount(db, company, user))
        .then(seats.refreshAfterOffboarding(db, company));
  }

  private <T> Mono<T> safe(Mono<T> m) {
    return RpcContextBridge.inbound(m)
        .onErrorMap(
            ru.taska.exception.DomainException.class, GrpcExceptionMapper::toStatusRuntimeException)
        .onErrorMap(GrpcExceptionMapper::toGrpcStatus);
  }

  public Mono<AccountDeletionPrerequisites> prerequisites(Mono<AccountOffboardingRequest> q) {
    return safe(
        q.flatMap(
            r -> run(r, "getAccountOffboardingPrerequisites", "account_deletion_prerequisites")));
  }

  public Mono<AccountDeletionPrerequisites> closeAdmission(Mono<AccountOffboardingRequest> q) {
    return safe(q.flatMap(r -> run(r, "closeAccountAdmission", "close_account_admission")));
  }

  public Mono<com.google.protobuf.Empty> releaseAdmission(Mono<AccountOffboardingRequest> q) {
    return safe(
        q.flatMap(r -> run(r, "releaseAccountAdmission", "release_account_admission"))
            .thenReturn(com.google.protobuf.Empty.getDefaultInstance()));
  }
}
