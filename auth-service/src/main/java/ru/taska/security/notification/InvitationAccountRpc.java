package ru.taska.security.notification;

import java.util.Set;
import java.util.UUID;
import mapper.GrpcExceptionMapper;
import org.springframework.context.annotation.Profile;
import org.springframework.grpc.server.service.GrpcService;
import org.springframework.r2dbc.core.DatabaseClient;
import reactor.core.publisher.Mono;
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
          return db.sql("SELECT id FROM taska.users WHERE lower(email)=:email AND status<>'DELETED'")
              .bind("email", input.email(q.getEmail()))
              .map((row, metadata) -> FindInvitationAccountResponse.newBuilder()
                  .setUserId(row.get("id", UUID.class).toString()).build())
              .one().defaultIfEmpty(FindInvitationAccountResponse.getDefaultInstance());
        }))).onErrorMap(DomainException.class, GrpcExceptionMapper::toStatusRuntimeException)
        .onErrorMap(GrpcExceptionMapper::toGrpcStatus);
  }
}
