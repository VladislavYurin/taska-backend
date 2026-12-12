package ru.taska.projectstorage;

import com.google.protobuf.Empty;
import mapper.GrpcExceptionMapper;
import org.springframework.grpc.server.service.GrpcService;
import reactor.core.publisher.Mono;
import ru.taska.api.project.v1.AddProjectMemberRequest;
import ru.taska.api.project.v1.AddProjectMemberResponse;
import ru.taska.api.project.v1.ArchiveProjectRequest;
import ru.taska.api.project.v1.ChangeProjectIssueTypeRequest;
import ru.taska.api.project.v1.ChangeProjectMemberRoleRequest;
import ru.taska.api.project.v1.ChangeProjectMemberRoleResponse;
import ru.taska.api.project.v1.CheckProjectMemberRoleRequest;
import ru.taska.api.project.v1.CheckProjectMemberRoleResponse;
import ru.taska.api.project.v1.CreateProjectIssueTypeWithWorkflowResult;
import ru.taska.api.project.v1.CreateProjectRequest;
import ru.taska.api.project.v1.DeleteProjectIssueTypeResult;
import ru.taska.api.project.v1.GetListProjectMemberRequest;
import ru.taska.api.project.v1.GetProjectContextRequest;
import ru.taska.api.project.v1.GetProjectInfoBatchInternalRequest;
import ru.taska.api.project.v1.GetProjectInfoBatchInternalResponse;
import ru.taska.api.project.v1.GetProjectKeyInternalRequest;
import ru.taska.api.project.v1.GetProjectMemberStatsBatchRequest;
import ru.taska.api.project.v1.GetProjectMemberStatsBatchResponse;
import ru.taska.api.project.v1.GetProjectRequest;
import ru.taska.api.project.v1.HasProjectMembershipInternalRequest;
import ru.taska.api.project.v1.HasProjectMembershipInternalResponse;
import ru.taska.api.project.v1.ListMyProjectsRequest;
import ru.taska.api.project.v1.ListMyProjectsResponse;
import ru.taska.api.project.v1.ListProjectIssueTypesResponse;
import ru.taska.api.project.v1.ListProjectMemberResponse;
import ru.taska.api.project.v1.ProjectContextResponse;
import ru.taska.api.project.v1.ProjectIssueTypeResponse;
import ru.taska.api.project.v1.ProjectIssueTypesRequest;
import ru.taska.api.project.v1.ProjectKeyResponse;
import ru.taska.api.project.v1.ProjectResponse;
import ru.taska.api.project.v1.ProjectRole;
import ru.taska.api.project.v1.ReactorProjectServiceGrpc;
import ru.taska.api.project.v1.ReorderProjectIssueTypesRequest;
import ru.taska.api.project.v1.RestoreProjectRequest;
import ru.taska.api.project.v1.RmProjectMemberRequest;
import ru.taska.api.project.v1.RmProjectMemberResponse;
import ru.taska.api.project.v1.UpdateProjectRequest;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.security.tenant.RpcContextBridge;

@GrpcService
public class TenantProjectGrpc extends ReactorProjectServiceGrpc.ProjectServiceImplBase {
  private final TenantProjectApi api;
  private final ProjectCreation creation;
  private final TenantProjectTypes types;
  private final TenantProjectTypeLifecycle typeLifecycle;
  private final TenantTypeDeletion typeDeletion;

  public TenantProjectGrpc(
      TenantProjectApi api,
      ProjectCreation creation,
      TenantProjectTypes types,
      TenantProjectTypeLifecycle typeLifecycle,
      TenantTypeDeletion typeDeletion) {
    this.api = api;
    this.creation = creation;
    this.types = types;
    this.typeLifecycle = typeLifecycle;
    this.typeDeletion = typeDeletion;
  }

  @Override
  public Mono<Empty> deleteProjectIssueType(Mono<ChangeProjectIssueTypeRequest> q) {
    return call(
        q.flatMap(
                r ->
                    r.hasMoveIssuesTo()
                        ? Mono.error(
                            new DomainException(
                                DomainStatus.INVALID_ARGUMENT, "MIGRATION_RPC_REQUIRED"))
                        : typeDeletion.delete(r))
            .thenReturn(Empty.getDefaultInstance()));
  }

  @Override
  public Mono<DeleteProjectIssueTypeResult> deleteProjectIssueTypeWithMigration(
      Mono<ChangeProjectIssueTypeRequest> q) {
    return call(
        q.flatMap(typeDeletion::delete)
            .thenReturn(DeleteProjectIssueTypeResult.newBuilder().setCompleted(true).build())
            .onErrorResume(
                DomainException.class,
                e ->
                    Mono.just(
                        DeleteProjectIssueTypeResult.newBuilder()
                            .setRejectionStatus(e.getStatus().name())
                            .setRejectionMessage(e.getMessage())
                            .putAllRejectionDetails(e.getDetails())
                            .build())));
  }

  @Override
  public Mono<ProjectIssueTypeResponse> createProjectIssueType(
      Mono<ChangeProjectIssueTypeRequest> q) {
    return call(q.flatMap(typeLifecycle::create));
  }

  @Override
  public Mono<CreateProjectIssueTypeWithWorkflowResult> createProjectIssueTypeWithWorkflow(
      Mono<ChangeProjectIssueTypeRequest> q) {
    return call(q.flatMap(typeLifecycle::createWithWorkflow));
  }

  private static <T> Mono<T> call(Mono<T> work) {
    return RpcContextBridge.inbound(work)
        .onErrorMap(
            ru.taska.exception.DomainException.class, GrpcExceptionMapper::toStatusRuntimeException)
        .onErrorMap(GrpcExceptionMapper::toGrpcStatus);
  }

  @Override
  public Mono<ProjectResponse> createProject(Mono<CreateProjectRequest> q) {
    return call(q.flatMap(creation::create));
  }

  @Override
  public Mono<ProjectResponse> getProject(Mono<GetProjectRequest> q) {
    return call(q.flatMap(v -> api.get(v.getBody().getProjectId(), v.getBody().getActorUserId())));
  }

  @Override
  public Mono<ProjectResponse> archiveProject(Mono<ArchiveProjectRequest> q) {
    return call(
        q.flatMap(
            v ->
                api.lifecycle(
                    v.getProjectId(),
                    v.getActorUserId(),
                    true,
                    v.hasExpectedVersion() ? v.getExpectedVersion() : null,
                    v.hasIdempotencyKey() ? v.getIdempotencyKey() : null)));
  }

  @Override
  public Mono<ProjectResponse> restoreProject(Mono<RestoreProjectRequest> q) {
    return call(
        q.flatMap(
            v ->
                api.lifecycle(
                    v.getProjectId(),
                    v.getActorUserId(),
                    false,
                    v.hasExpectedVersion() ? v.getExpectedVersion() : null,
                    v.hasIdempotencyKey() ? v.getIdempotencyKey() : null)));
  }

  @Override
  public Mono<ProjectResponse> updateProject(Mono<UpdateProjectRequest> q) {
    return call(q.flatMap(v -> api.update(v.getBody())));
  }

  @Override
  public Mono<ProjectContextResponse> getProjectContext(Mono<GetProjectContextRequest> q) {
    return call(
        q.flatMap(v -> api.context(v.getBody().getProjectId(), v.getBody().getActorUserId())));
  }

  @Override
  public Mono<ListMyProjectsResponse> listMyProjects(Mono<ListMyProjectsRequest> q) {
    return call(
        q.flatMap(
            v -> api.list(
                v.getBody().getUserId(),
                v.getBody().getIncludeArchived(),
                v.getBody().getIncludeDeletions())));
  }

  @Override
  public Mono<CheckProjectMemberRoleResponse> checkProjectMemberRole(
      Mono<CheckProjectMemberRoleRequest> q) {
    return call(q.flatMap(v -> api.check(v.getBody().getProjectId(), v.getBody().getUserId())));
  }

  @Override
  public Mono<ProjectKeyResponse> getProjectKeyInternal(Mono<GetProjectKeyInternalRequest> q) {
    return call(q.flatMap(v -> api.key(v.getBody().getProjectId())));
  }

  @Override
  public Mono<GetProjectInfoBatchInternalResponse> getProjectInfoBatchInternal(
      Mono<GetProjectInfoBatchInternalRequest> q) {
    return call(q.flatMap(v -> api.batch(v.getBody().getProjectIdsList())));
  }

  @Override
  public Mono<ListProjectMemberResponse> getProjectMembers(Mono<GetListProjectMemberRequest> q) {
    return call(
        q.flatMap(v -> api.members(v.getBody().getProjectId(), v.getBody().getActorUserId())));
  }

  @Override
  public Mono<GetProjectMemberStatsBatchResponse> getProjectMemberStatsBatch(
      Mono<GetProjectMemberStatsBatchRequest> q) {
    return call(q.flatMap(v -> api.stats(v.getProjectIdsList(), v.getActorUserId())));
  }

  @Override
  public Mono<ListProjectIssueTypesResponse> listProjectIssueTypes(
      Mono<ProjectIssueTypesRequest> q) {
    return call(q.flatMap(v -> api.types(v.getProjectId(), v.getActorUserId())));
  }

  @Override
  public Mono<ProjectIssueTypeResponse> updateProjectIssueType(
      Mono<ChangeProjectIssueTypeRequest> q) {
    return call(q.flatMap(types::update));
  }

  @Override
  public Mono<ListProjectIssueTypesResponse> reorderProjectIssueTypes(
      Mono<ReorderProjectIssueTypesRequest> q) {
    return call(q.flatMap(types::reorder));
  }

  @Override
  public Mono<HasProjectMembershipInternalResponse> hasProjectMembershipInternal(
      Mono<HasProjectMembershipInternalRequest> q) {
    return call(
        q.flatMap(v -> api.list(v.getUserId()))
            .map(
                v ->
                    HasProjectMembershipInternalResponse.newBuilder()
                        .setMember(v.getProjectResponseCount() > 0)
                        .build()));
  }

  @Override
  public Mono<AddProjectMemberResponse> addProjectMember(Mono<AddProjectMemberRequest> q) {
    return call(
        q.flatMap(
            v -> {
              var b = v.getBody();
              return api.change(
                      b.getProjectId(),
                      b.getActorUserId(),
                      b.getAddedMemberId(),
                      b.getRole(),
                      "ADD")
                  .thenReturn(
                      AddProjectMemberResponse.newBuilder()
                          .setProjectId(b.getProjectId())
                          .setAddedMemberId(b.getAddedMemberId())
                          .setRole(b.getRole())
                          .build());
            }));
  }

  @Override
  public Mono<RmProjectMemberResponse> rmProjectMember(Mono<RmProjectMemberRequest> q) {
    return call(
        q.flatMap(
            v -> {
              var b = v.getBody();
              return api.change(
                      b.getProjectId(),
                      b.getActorUserId(),
                      b.getDeletedMemberId(),
                      ProjectRole.PROJECT_ROLE_UNSPECIFIED,
                      "REMOVE")
                  .thenReturn(
                      RmProjectMemberResponse.newBuilder()
                          .setProjectId(b.getProjectId())
                          .setDeletedMemberId(b.getDeletedMemberId())
                          .build());
            }));
  }

  @Override
  public Mono<ChangeProjectMemberRoleResponse> changeProjectMemberRole(
      Mono<ChangeProjectMemberRoleRequest> q) {
    return call(
        q.flatMap(
            v -> {
              var b = v.getBody();
              return api.change(
                      b.getProjectId(),
                      b.getActorUserId(),
                      b.getChangedMemberId(),
                      b.getRole(),
                      "CHANGE")
                  .thenReturn(
                      ChangeProjectMemberRoleResponse.newBuilder()
                          .setProjectId(b.getProjectId())
                          .setChangedMemberId(b.getChangedMemberId())
                          .setRole(b.getRole())
                          .build());
            }));
  }
}
