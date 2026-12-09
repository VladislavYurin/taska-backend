package ru.taska.projectstorage;

import java.util.List;
import java.util.Set;
import java.util.UUID;
import mapper.GrpcExceptionMapper;
import org.springframework.context.annotation.Profile;
import org.springframework.grpc.server.service.GrpcService;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.CredentialKind;
import ru.taska.api.b2b.v1.ReactorInvitationProjectServiceGrpc;
import ru.taska.api.b2b.v1.ValidateInvitationProjectsRequest;
import ru.taska.api.b2b.v1.ValidateInvitationProjectsResponse;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.security.tenant.RpcContextBridge;
import ru.taska.security.tenant.VerifiedTenantContext;

@GrpcService
@Profile("tenant-storage")
public class InvitationProjectRpc
    extends ReactorInvitationProjectServiceGrpc.InvitationProjectServiceImplBase {
  private final TenantProjectStore projects;

  public InvitationProjectRpc(TenantProjectStore projects) {
    this.projects = projects;
  }

  @Override
  public Mono<ValidateInvitationProjectsResponse> validate(
      Mono<ValidateInvitationProjectsRequest> request) {
    return RpcContextBridge.inbound(request.flatMap(q -> VerifiedTenantContext.current()
        .flatMap(c -> {
          var claim = RpcContextBridge.details(c).getContext();
          if (c.actorId() != null || c.tenantId() == null
              || !"validateInvitationProjects".equals(c.action())
              || !Set.of("invitation:projects").equals(c.scopes())
              || claim.getCredentialKind() != CredentialKind.CREDENTIAL_KIND_SERVICE
              || !"tenant-service".equals(claim.getIssuerService())
              || !"tenant-service".equals(claim.getServiceIdentity())
              || !"membership".equals(claim.getServicePurpose()))
            return Mono.error(new DomainException(DomainStatus.PERMISSION_DENIED,
                "INVITATION_AUTHORITY_REQUIRED"));
          if (q.getProjectIdsCount() < 1 || q.getProjectIdsCount() > 100)
            return Mono.error(invalid());
          List<UUID> ids;
          try {
            ids = q.getProjectIdsList().stream().map(UUID::fromString).distinct().toList();
          } catch (IllegalArgumentException error) {
            return Mono.error(invalid());
          }
          return projects.execute(session -> session.database().sql("""
                  SELECT id FROM taska.projects
                  WHERE tenant_id=:tenant AND id IN (:ids) AND archived_at IS NULL AND admission_state='OPEN'
                  """).bind("tenant", UUID.fromString(c.tenantId())).bind("ids", ids)
              .map((row, metadata) -> row.get("id", UUID.class).toString()).all().collectList()
              .map(found -> ValidateInvitationProjectsResponse.newBuilder().addAllProjectIds(found)
                  .build()));
        }))).onErrorMap(DomainException.class, GrpcExceptionMapper::toStatusRuntimeException)
        .onErrorMap(GrpcExceptionMapper::toGrpcStatus);
  }

  private static DomainException invalid() {
    return new DomainException(DomainStatus.INVALID_ARGUMENT, "INVALID_PROJECT_IDS");
  }
}
