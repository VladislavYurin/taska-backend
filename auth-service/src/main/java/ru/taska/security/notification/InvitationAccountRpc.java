package ru.taska.security.notification;

import java.util.Set;
import java.util.UUID;
import mapper.GrpcExceptionMapper;
import org.springframework.context.annotation.Profile;
import org.springframework.grpc.server.service.GrpcService;
import org.springframework.r2dbc.core.DatabaseClient;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.AdministrativeInviterState;
import ru.taska.api.b2b.v1.CheckAdministrativeInviterRequest;
import ru.taska.api.b2b.v1.CredentialKind;
import ru.taska.api.b2b.v1.FindInvitationAccountRequest;
import ru.taska.api.b2b.v1.FindInvitationAccountResponse;
import ru.taska.api.b2b.v1.ReactorInvitationAccountServiceGrpc;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.security.tenant.RpcContextBridge;
import ru.taska.security.tenant.VerifiedTenantContext;
import ru.taska.util.DirectoryInput;

@GrpcService
@Profile("tenant-storage")
public class InvitationAccountRpc
    extends ReactorInvitationAccountServiceGrpc.InvitationAccountServiceImplBase {
  private final DatabaseClient db;
  private final DirectoryInput input;

  public InvitationAccountRpc(DatabaseClient db, DirectoryInput input) {
    this.db = db;
    this.input = input;
  }

  @Override
  public Mono<AdministrativeInviterState> checkAdministrativeInviter(
      Mono<CheckAdministrativeInviterRequest> request) {
    return RpcContextBridge.inbound(request.flatMap(q -> VerifiedTenantContext.current()
        .flatMap(c -> {
          var claim = RpcContextBridge.details(c).getContext();
          if (c.actorId() != null || c.tenantId() == null
              || !"checkAdministrativeInviter".equals(c.action())
              || !Set.of("invitation:issuer").equals(c.scopes())
              || claim.getCredentialKind() != CredentialKind.CREDENTIAL_KIND_SERVICE
              || !"tenant-service".equals(claim.getIssuerService())
              || !"tenant-service".equals(claim.getServiceIdentity())
              || !"membership".equals(claim.getServicePurpose()))
            return Mono.error(new DomainException(DomainStatus.PERMISSION_DENIED,
                "INVITATION_AUTHORITY_REQUIRED"));
          UUID inviter;
          try {
            inviter = UUID.fromString(q.getInviterId());
            if (!inviter.toString().equals(q.getInviterId()) || q.getAccountGeneration() < 1)
              throw new IllegalArgumentException();
          } catch (IllegalArgumentException error) {
            return Mono.error(new DomainException(DomainStatus.INVALID_ARGUMENT, "INVALID_INVITER"));
          }
          return db.sql("""
              SELECT EXISTS (SELECT 1 FROM taska.users WHERE id=:actor AND auth_version=:generation
                AND status='ACTIVE' AND global_role='GLOBAL_ADMIN' AND account_deleted_at IS NULL) AS active
              """).bind("actor", inviter).bind("generation", q.getAccountGeneration())
              .map((r, m) -> AdministrativeInviterState.newBuilder()
                  .setActive(r.get("active", Boolean.class)).build()).one();
        }))).onErrorMap(DomainException.class, GrpcExceptionMapper::toStatusRuntimeException)
        .onErrorMap(GrpcExceptionMapper::toGrpcStatus);
  }

  @Override
  public Mono<FindInvitationAccountResponse> find(Mono<FindInvitationAccountRequest> request) {
    return RpcContextBridge.inbound(request.flatMap(q -> VerifiedTenantContext.current()
        .flatMap(c -> {
          var claim = RpcContextBridge.details(c).getContext();
          if (c.actorId() != null || c.tenantId() == null
              || !"findInvitationAccount".equals(c.action())
              || !Set.of("invitation:resolve").equals(c.scopes())
              || claim.getCredentialKind() != CredentialKind.CREDENTIAL_KIND_SERVICE
              || !"tenant-service".equals(claim.getIssuerService())
              || !"tenant-service".equals(claim.getServiceIdentity())
              || !"membership".equals(claim.getServicePurpose()))
            return Mono.error(new DomainException(DomainStatus.PERMISSION_DENIED,
                "INVITATION_AUTHORITY_REQUIRED"));
          var lookup = db.sql("SELECT id FROM taska.users WHERE lower(btrim(email))=:email AND status<>'DELETED'");
          if (q.hasInvitationId() && q.hasTokenVersion()) {
            lookup = db.sql("""
                SELECT u.id FROM taska.users u WHERE lower(btrim(u.email))=:email AND u.status<>'DELETED'
                  AND NOT (u.status='INVITED' AND u.created_via='INVITATION'
                    AND u.account_deleted_at IS NULL AND EXISTS (
                      SELECT 1 FROM taska.tenant_invitation_registration_grants g
                      WHERE g.used_user_id=u.id AND g.email=:email AND g.activated_at IS NULL))
                """);
          }
          return lookup
              .bind("email", input.email(q.getEmail()))
              .map((row, metadata) -> FindInvitationAccountResponse.newBuilder()
                  .setUserId(row.get("id", UUID.class).toString()).build())
              .one().defaultIfEmpty(FindInvitationAccountResponse.getDefaultInstance());
        }))).onErrorMap(DomainException.class, GrpcExceptionMapper::toStatusRuntimeException)
        .onErrorMap(GrpcExceptionMapper::toGrpcStatus);
  }
}
