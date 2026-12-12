package ru.taska.projectstorage;

import java.util.List;
import java.util.Set;
import java.util.UUID;
import mapper.GrpcExceptionMapper;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.annotation.Profile;
import org.springframework.grpc.server.service.GrpcService;
import org.springframework.r2dbc.core.DatabaseClient;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.ApplyInvitationProjectGrantRequest;
import ru.taska.api.b2b.v1.ApplyInvitationProjectGrantResult;
import ru.taska.api.b2b.v1.CredentialKind;
import ru.taska.api.b2b.v1.GrantedInvitationProject;
import ru.taska.api.b2b.v1.Membership;
import ru.taska.api.b2b.v1.ProjectGrant;
import ru.taska.api.b2b.v1.ReactorInvitationProjectServiceGrpc;
import ru.taska.api.b2b.v1.SkippedProjectGrant;
import ru.taska.api.b2b.v1.ValidateInvitationProjectsRequest;
import ru.taska.api.b2b.v1.ValidateInvitationProjectsResponse;
import ru.taska.capability.ManagedDomainReads;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.security.tenant.RpcContextBridge;
import ru.taska.security.tenant.VerifiedTenantContext;

@GrpcService
@Profile("tenant-storage")
public class InvitationProjectRpc
    extends ReactorInvitationProjectServiceGrpc.InvitationProjectServiceImplBase {
  private final TenantProjectStore projects;
  private final ObjectProvider<ManagedDomainReads> domain;

  public InvitationProjectRpc(TenantProjectStore projects, ObjectProvider<ManagedDomainReads> domain) {
    this.projects = projects;
    this.domain = domain;
  }

  @Override
  public Mono<ApplyInvitationProjectGrantResult> applyGrant(
      Mono<ApplyInvitationProjectGrantRequest> request) {
    return RpcContextBridge.inbound(request.flatMap(q -> VerifiedTenantContext.current()
        .flatMap(context -> {
          var claim = RpcContextBridge.details(context).getContext();
          if (context.actorId() != null || context.tenantId() == null
              || !"applyInvitationProjectGrant".equals(context.action())
              || !Set.of("invitation:accept").equals(context.scopes())
              || claim.getCredentialKind() != CredentialKind.CREDENTIAL_KIND_SERVICE
              || !"tenant-service".equals(claim.getIssuerService())
              || !"tenant-service".equals(claim.getServiceIdentity())
              || !"INVITATION_ACCEPTANCE".equals(claim.getServicePurpose())) {
            return Mono.error(new DomainException(DomainStatus.PERMISSION_DENIED,
                "INVITATION_AUTHORITY_REQUIRED"));
          }
          var grant = Grant.from(UUID.fromString(context.tenantId()), q);
          var reader = domain.getIfAvailable();
          if (reader == null) {
            return Mono.error(new DomainException(DomainStatus.UNAVAILABLE, "DEPENDENCY_UNAVAILABLE"));
          }
          return reader.memberships(grant.tenant(), List.of(grant.user())).flatMap(batch -> {
            boolean current = batch.getItemsList().stream().anyMatch(item -> {
              var member = item.getMembership();
              return item.getFound()
                  && member.getState() == Membership.StateValue.STATE_ACTIVE
                  && member.getUserId().equals(grant.user().toString())
                  && member.getTenantId().equals(grant.tenant().toString())
                  && member.getVersion().equals(Long.toString(grant.version()));
            });
            if (!current) return Mono.just(grant.skipped("PROJECT_UNAVAILABLE"));
            return projects.execute(session -> apply(session.database(), grant));
          });
        }))).onErrorMap(DomainException.class, GrpcExceptionMapper::toStatusRuntimeException)
        .onErrorMap(GrpcExceptionMapper::toGrpcStatus);
  }

  private static Mono<ApplyInvitationProjectGrantResult> apply(DatabaseClient db, Grant grant) {
    return db.sql("""
        SELECT name, archived_at IS NULL AND admission_state='OPEN' AS available
        FROM taska.projects WHERE tenant_id=:tenant AND id=:project FOR UPDATE
        """).bind("tenant", grant.tenant()).bind("project", grant.project())
        .map((row, metadata) -> new ProjectState(row.get("name", String.class),
            Boolean.TRUE.equals(row.get("available", Boolean.class)))).one()
        .defaultIfEmpty(new ProjectState(null, false))
        .flatMap(project -> receipt(db, grant)
            .flatMap(outcome -> result(db, grant, project, outcome))
            .switchIfEmpty(Mono.defer(() -> createGrant(db, grant, project)
                .flatMap(outcome -> saveReceipt(db, grant, outcome))
                .flatMap(outcome -> result(db, grant, project, outcome)))));
  }

  private static Mono<String> createGrant(DatabaseClient db, Grant grant, ProjectState project) {
    if (project.name() == null) return Mono.just("PROJECT_REMOVED");
    if (!project.available()) return Mono.just("PROJECT_UNAVAILABLE");
    return db.sql("""
        INSERT INTO taska.project_members
            (tenant_id,project_id,user_id,role,added_by,root_membership_version)
        VALUES (:tenant,:project,:user,:role,:inviter,:version)
        ON CONFLICT (tenant_id,project_id,user_id) DO UPDATE
        SET role=EXCLUDED.role,added_by=EXCLUDED.added_by,added_at=now(),
            root_membership_version=EXCLUDED.root_membership_version
        WHERE taska.project_members.root_membership_version < EXCLUDED.root_membership_version
        """).bind("tenant", grant.tenant()).bind("project", grant.project())
        .bind("user", grant.user()).bind("inviter", grant.inviter()).bind("role", grant.roleName())
        .bind("version", grant.version()).fetch().rowsUpdated()
        .then(hasGrant(db, grant))
        .map(found -> found ? "APPLIED" : "PROJECT_UNAVAILABLE");
  }

  private static Mono<Boolean> hasGrant(DatabaseClient db, Grant grant) {
    return db.sql("""
        SELECT 1 FROM taska.project_members WHERE tenant_id=:tenant AND project_id=:project
            AND user_id=:user AND role=:role AND root_membership_version=:version
        """).bind("tenant", grant.tenant()).bind("project", grant.project()).bind("user", grant.user())
        .bind("role", grant.roleName()).bind("version", grant.version())
        .map((row, metadata) -> true).one().defaultIfEmpty(false);
  }

  private static Mono<String> receipt(DatabaseClient db, Grant grant) {
    return db.sql("""
        SELECT user_id,membership_version,role,outcome FROM taska.invitation_grant_receipts
        WHERE tenant_id=:tenant AND invitation_id=:invitation AND project_id=:project
        """).bind("tenant", grant.tenant()).bind("invitation", grant.invitation())
        .bind("project", grant.project()).map((row, metadata) -> {
          if (!grant.user().equals(row.get("user_id", UUID.class))
              || !Long.valueOf(grant.version()).equals(row.get("membership_version", Long.class))
              || !grant.roleName().equals(row.get("role", String.class))) {
            throw new DomainException(DomainStatus.FAILED_PRECONDITION, "INVITATION_GRANT_CONFLICT");
          }
          return row.get("outcome", String.class);
        }).one();
  }

  private static Mono<String> saveReceipt(DatabaseClient db, Grant grant, String outcome) {
    return db.sql("""
        INSERT INTO taska.invitation_grant_receipts
            (tenant_id,invitation_id,project_id,user_id,membership_version,role,outcome)
        VALUES (:tenant,:invitation,:project,:user,:version,:role,:outcome)
        ON CONFLICT (tenant_id,invitation_id,project_id) DO NOTHING
        """).bind("tenant", grant.tenant()).bind("invitation", grant.invitation())
        .bind("project", grant.project()).bind("user", grant.user()).bind("version", grant.version())
        .bind("role", grant.roleName()).bind("outcome", outcome)
        .fetch().rowsUpdated().then(receipt(db, grant));
  }

  private static Mono<ApplyInvitationProjectGrantResult> result(
      DatabaseClient db, Grant grant, ProjectState project, String outcome) {
    if (!"APPLIED".equals(outcome)) return Mono.just(grant.skipped(outcome));
    if (project.name() == null) return Mono.just(grant.skipped("PROJECT_REMOVED"));
    if (!project.available()) return Mono.just(grant.skipped("PROJECT_UNAVAILABLE"));
    return hasGrant(db, grant).map(found -> found
        ? ApplyInvitationProjectGrantResult.newBuilder().setGranted(GrantedInvitationProject.newBuilder()
            .setProjectId(grant.project().toString()).setProjectName(project.name()).setRole(grant.role()))
            .build()
        : grant.skipped("PROJECT_UNAVAILABLE"));
  }

  private record ProjectState(String name, boolean available) {}

  private record Grant(UUID tenant, UUID invitation, UUID project, UUID user, UUID inviter,
                       long version, ProjectGrant.RoleValue role) {
    private static Grant from(UUID tenant, ApplyInvitationProjectGrantRequest request) {
      try {
        long version = Long.parseLong(request.getMembershipVersion());
        var role = request.getGrant().getRole();
        if (version < 1 || !Set.of(ProjectGrant.RoleValue.ROLE_ADMIN, ProjectGrant.RoleValue.ROLE_MEMBER,
            ProjectGrant.RoleValue.ROLE_VIEWER).contains(role)) throw invalid();
        return new Grant(tenant, UUID.fromString(request.getInvitationId()),
            UUID.fromString(request.getGrant().getProjectId()), UUID.fromString(request.getUserId()),
            UUID.fromString(request.getInviterId()), version, role);
      } catch (IllegalArgumentException error) {
        throw invalid();
      }
    }

    private String roleName() {
      return role.name().substring("ROLE_".length());
    }

    private ApplyInvitationProjectGrantResult skipped(String reason) {
      return ApplyInvitationProjectGrantResult.newBuilder()
          .setSkipped(SkippedProjectGrant.newBuilder().setProjectId(project.toString())
              .setReason(SkippedProjectGrant.ReasonValue.valueOf("REASON_" + reason))).build();
    }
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
