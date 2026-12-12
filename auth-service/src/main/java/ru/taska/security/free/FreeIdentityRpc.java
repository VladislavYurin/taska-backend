package ru.taska.security.free;

import java.util.UUID;
import mapper.GrpcExceptionMapper;
import org.springframework.context.annotation.Profile;
import org.springframework.grpc.server.service.GrpcService;
import org.springframework.r2dbc.core.DatabaseClient;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.exception.*;
import ru.taska.security.tenant.*;
import ru.taska.util.DirectoryInput;

@GrpcService
@Profile("tenant-storage")
public class FreeIdentityRpc extends ReactorFreeIdentityServiceGrpc.FreeIdentityServiceImplBase {
  private final DatabaseClient db;
  private final DirectoryInput input;

  public FreeIdentityRpc(DatabaseClient db, DirectoryInput input) {
    this.db = db;
    this.input = input;
  }

  static boolean minimization(TrustedTenantContext claim) {
    boolean cleanup = "FREE_MINIMIZATION".equals(claim.getServicePurpose());
    if (claim.hasActorUserId()
        || claim.hasTenantId()
        || claim.getCredentialKind() != CredentialKind.CREDENTIAL_KIND_SERVICE
        || !"auth-service".equals(claim.getAudienceService())
        || !"tenant-service".equals(claim.getIssuerService())
        || !"tenant-service".equals(claim.getServiceIdentity())
        || !(cleanup || "FREE_ELIGIBILITY".equals(claim.getServicePurpose()))
        || !"readFreeIdentity".equals(claim.getAction())
        || !claim
            .getScopesList()
            .equals(java.util.List.of(cleanup ? "free:minimize" : "free:identity")))
      throw new DomainException(DomainStatus.PERMISSION_DENIED, "SCOPE_DENIED");
    return cleanup;
  }

  @Override
  public Mono<FreeIdentityProof> readFreeIdentity(Mono<FreeIdentityRequest> request) {
    return RpcContextBridge.inbound(
            request.flatMap(
                q ->
                    VerifiedTenantContext.current()
                        .flatMap(
                            c -> {
                              if (!q.getUnknownFields().asMap().isEmpty()
                                  || !q.getContext().equals(RpcContextBridge.details(c)))
                                return Mono.error(
                                    new DomainException(
                                        DomainStatus.PERMISSION_DENIED, "SCOPE_DENIED"));
                              boolean cleanup =
                                  minimization(RpcContextBridge.details(c).getContext());
                              UUID user;
                              try {
                                user = UUID.fromString(q.getUserId());
                                if (!user.toString().equals(q.getUserId()))
                                  throw new IllegalArgumentException();
                              } catch (IllegalArgumentException error) {
                                return Mono.error(
                                    new DomainException(
                                        DomainStatus.INVALID_ARGUMENT, "VALIDATION_FAILED"));
                              }
                              return load(user, cleanup);
                            })))
        .onErrorMap(DomainException.class, GrpcExceptionMapper::toStatusRuntimeException)
        .onErrorMap(GrpcExceptionMapper::toGrpcStatus);
  }

  Mono<FreeIdentityProof> load(UUID user, boolean cleanup) {
    return db.sql(
            """
            SELECT u.email FROM taska.users u WHERE u.id=:user
              AND ((u.global_role='GLOBAL_ADMIN' AND u.email_verified_at<=statement_timestamp())
                OR (u.global_role='USER' AND u.free_verified_contact_version=u.contact_version))
              AND (
                (NOT :cleanup AND u.status='ACTIVE' AND u.account_deleted_at IS NULL)
                OR (:cleanup AND u.status='BLOCKED' AND u.account_deleted_at IS NOT NULL
                    AND EXISTS (SELECT 1 FROM taska.account_deletion_operations o WHERE o.user_id=u.id
                     AND o.state='REMOVING_MEMBERSHIPS' AND o.access_closed_at=u.account_deleted_at
                     AND o.fence_released_at IS NULL)))
            """)
        .bind("user", user)
        .bind("cleanup", cleanup)
        .map(
            (r, m) ->
                FreeIdentityProof.newBuilder()
                    .setUserId(user.toString())
                    .setCanonicalEmail(input.email(r.get("email", String.class)))
                    .setCanonicalizationVersion("AUTH_EMAIL_V1")
                    .build())
        .one()
        .switchIfEmpty(
            Mono.error(
                new DomainException(DomainStatus.FAILED_PRECONDITION, "CONFIRMATION_REQUIRED")));
  }
}
