package ru.taska.transport.grpc;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

import org.springframework.stereotype.Component;

import reactor.core.publisher.Mono;

import ru.taska.api.common.v1.Header;
import ru.taska.api.project.v1.AddProjectMemberRequest;
import ru.taska.api.project.v1.AddProjectMemberRequestBody;
import ru.taska.api.project.v1.ChangeProjectMemberRoleRequest;
import ru.taska.api.project.v1.ChangeProjectMemberRoleRequestBody;
import ru.taska.api.project.v1.CreateProjectRequest;
import ru.taska.api.project.v1.CreateProjectRequestBody;
import ru.taska.api.project.v1.GetListProjectMemberRequest;
import ru.taska.api.project.v1.GetListProjectMemberRequestBody;
import ru.taska.api.project.v1.GetProjectContextRequest;
import ru.taska.api.project.v1.GetProjectContextRequestBody;
import ru.taska.api.project.v1.GetProjectRequest;
import ru.taska.api.project.v1.GetProjectRequestBody;
import ru.taska.api.project.v1.ListMyProjectsRequest;
import ru.taska.api.project.v1.ListMyProjectsRequestBody;
import ru.taska.api.project.v1.ReactorProjectServiceGrpc;
import ru.taska.api.project.v1.RmProjectMemberRequest;
import ru.taska.api.project.v1.RmProjectMemberRequestBody;
import ru.taska.api.project.v1.UpdateProjectRequest;
import ru.taska.api.project.v1.UpdateProjectRequestBody;
import ru.taska.config.props.GrpcClientProperties;
import ru.taska.domain.GatewayContext;
import ru.taska.domain.dto.AddProjectMemberRequestDto;
import ru.taska.domain.dto.ChangeProjectMemberRoleRequestDto;
import ru.taska.domain.dto.CreateProjectRequestDto;
import ru.taska.domain.dto.ListMyProjectResponseDto;
import ru.taska.domain.dto.ListProjectMemberDetailsDto;
import ru.taska.domain.dto.ProjectContextResponseDto;
import ru.taska.domain.dto.ProjectMemberResponseDto;
import ru.taska.domain.dto.ProjectResponseDto;
import ru.taska.domain.dto.UpdateProjectRequestDto;
import ru.taska.mapper.ProjectMapper;

import java.util.concurrent.TimeUnit;

/**
 * gRPC-клиент для взаимодействия с project-service.
 * Преобразует REST request в gRPC request.
 * Формирует protobuf-запросы, вызывает gRPC-методы и преобразует ответы в REST DTO.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class GrpcProjectServiceClient {

    private final ReactorProjectServiceGrpc.ReactorProjectServiceStub projectServiceStub;
    private final ProjectMapper projectMapper;
    private final GrpcClientProperties properties;

    // Creation coordinates quota and workflow primaries; keep its budget independently
    // configurable.
    @org.springframework.beans.factory.annotation.Value("${taska.projects.creation-deadline:15s}")
    private java.time.Duration creationDeadline = java.time.Duration.ofSeconds(15);

    @org.springframework.beans.factory.annotation.Value("${taska.projects.context-deadline:10s}")
    private java.time.Duration contextDeadline = java.time.Duration.ofSeconds(10);

    /**
     * Вызов создания нового проекта из Rest request
     *
     * @param request параметры создаваемого проекта (projectKey, name)
     * @param context контекст запроса (содержит userId из JWT)
     * @return Rest DTO созданного проекта
     */
    public Mono<ProjectResponseDto> createProject(
            Mono<CreateProjectRequestDto> request, GatewayContext context) {
        return createProject(request, context, null);
    }

    public Mono<ProjectResponseDto> createProject(
            Mono<CreateProjectRequestDto> request, GatewayContext context, String idempotencyKey) {
        log.info("[{}] Calling createProject", context.requestId());

        return request.flatMap(
                        requestDto -> {
                            CreateProjectRequestBody.Builder body =
                                    CreateProjectRequestBody.newBuilder()
                                            .setProjectKey(requestDto.getProjectKey())
                                            .setName(requestDto.getName())
                                            .setUserId(context.userContext().userId());
                            if (requestDto.getDescription() != null) {
                                body.setDescription(requestDto.getDescription());
                            }
                            if (requestDto.getColor() != null) {
                                body.setColor(requestDto.getColor());
                            }

                            var command =
                                    CreateProjectRequest.newBuilder()
                                            .setHeader(buildGrpcHeader(context))
                                            .setBody(body);
                            if (idempotencyKey != null) command.setIdempotencyKey(idempotencyKey);
                            return ru.taska.security.tenant.RpcContextBridge.outbound(
                                    () ->
                                            projectServiceStub
                                                    .withDeadlineAfter(
                                                            Math.max(
                                                                    properties
                                                                            .projectService()
                                                                            .deadlineDuration()
                                                                            .toMillis(),
                                                                    creationDeadline.toMillis()),
                                                            TimeUnit.MILLISECONDS)
                                                    .createProject(command.build()));
                        })
                .map(projectMapper::toRestProjectResponse);
    }

    /**
     * Вызов обновления проекта (PATCH-семантика)
     *
     * @param projectId идентификатор проекта
     * @param request поля для обновления (name/description/color, все опциональны)
     * @param clearColor если true — явный сброс color в null (независимо от request.getColor())
     * @param clearDescription если true — явный сброс description в null (независимо от
     *     request.getDescription())
     * @param context контекст запроса
     * @return Rest DTO обновлённого проекта
     */
    public Mono<ProjectResponseDto> updateProject(
            String projectId,
            Mono<UpdateProjectRequestDto> request,
            boolean clearColor,
            boolean clearDescription,
            GatewayContext context) {
        log.info("[{}] Calling updateProject", context.requestId());

        return request.flatMap(requestDto -> {
                    UpdateProjectRequestBody.Builder body = projectMapper.toGrpcUpdateProjectRequestBody(
                            projectId, requestDto, clearColor, clearDescription, context.userContext().userId());

                    return ru.taska.security.tenant.RpcContextBridge.outbound(() -> dynamicStub().updateProject(
                            UpdateProjectRequest.newBuilder()
                                    .setHeader(buildGrpcHeader(context))
                                    .setBody(body)
                                    .build()
                    ));
                }
        ).map(projectMapper::toRestProjectResponse);
    }

    /**
     * Вызов получения проекта
     * @param projectId идентификатор проекта
     * @param context контекст запроса
     *
     * @return Rest DTO полученного проекта
     */
    public Mono<ProjectResponseDto> getProject(
            String projectId,
            GatewayContext context
    ){
        log.info("[{}] Calling getProject",context.requestId());

        return ru.taska.security.tenant.RpcContextBridge.outbound(() -> dynamicStub().getProject(
                GetProjectRequest.newBuilder()
                        .setHeader(buildGrpcHeader(context))
                        .setBody(
                                GetProjectRequestBody.newBuilder()
                                        .setProjectId(projectId)
                                        .setActorUserId(context.userContext().userId())
                                        .build()
                        )
                        .build()
        )).map(projectMapper::toRestProjectResponse);
    }

    /**
     * Вызов получения контекста проекта
     *
     * @param projectId идентификатор проекта
     * @param context контекст запроса
     * @return Rest DTO полученного контекста проекта
     */
    public Mono<ProjectContextResponseDto> getProjectContext(
            String projectId, GatewayContext context) {
        return ru.taska.security.tenant.RpcContextBridge.outbound(
                        () ->
                                projectServiceStub
                                        .withDeadlineAfter(
                                                Math.max(
                                                        properties
                                                                .projectService()
                                                                .deadlineDuration()
                                                                .toMillis(),
                                                        contextDeadline.toMillis()),
                                                TimeUnit.MILLISECONDS)
                                        .getProjectContext(
                                                GetProjectContextRequest.newBuilder()
                                                        .setHeader(buildGrpcHeader(context))
                                                        .setBody(
                                                                GetProjectContextRequestBody
                                                                        .newBuilder()
                                                                        .setProjectId(projectId)
                                                                        .setActorUserId(
                                                                                context.userContext()
                                                                                        .userId())
                                                                        .setGlobalRole(
                                                                                projectMapper
                                                                                        .toGlobalRoleProto(
                                                                                                context.userContext()
                                                                                                        .globalRole()))
                                                                        .build())
                                                        .build()))
                .map(projectMapper::toRestProjectContextResponse);
    }

    /**
     * Вызов получения списка проектов пользователя
     * @param context контекст запроса
     * @return Rest DTO списка проектов
     */

    public Mono<ListMyProjectResponseDto> listMyProjects(GatewayContext context) {
        return listMyProjects(context, false);
    }

    public Mono<ListMyProjectResponseDto> listMyProjects(GatewayContext context, boolean includeArchived) {
        log.info("[{}] Calling listUserProject",context.requestId());

        return ru.taska.security.tenant.RpcContextBridge.outbound(() -> dynamicStub().listMyProjects(
                ListMyProjectsRequest.newBuilder()
                        .setHeader(buildGrpcHeader(context))
                        .setBody(
                                ListMyProjectsRequestBody.newBuilder()
                                        .setUserId(context.userContext().userId())
                                        .setIncludeArchived(includeArchived)
                                        .setIncludeDeletions(true)
                                        .build()
                        )
                        .build()
        )).map(response -> {
            if (includeArchived && !response.getIncludesArchived()) {
                throw io.grpc.Status.UNAVAILABLE.asRuntimeException();
            }
            return projectMapper.toRestListMyProjectsResponse(response);
        });
    }


    /**
     * Вызов добавления участника в проект
     * @param projectId идентификатор проекта
     * @param request параметры создаваемого проекта
     * @param context контекст запроса
     * @return Rest DTO добавленного нового участника проекта
     */
    public Mono<ProjectMemberResponseDto> addProjectMember(
            String projectId,
            Mono<AddProjectMemberRequestDto> request,
            GatewayContext context
    ){
        log.info("[{}] Calling addProjectMember",context.requestId());

        return request.flatMap(requestDto -> ru.taska.security.tenant.RpcContextBridge.outbound(() -> dynamicStub().addProjectMember(
                AddProjectMemberRequest.newBuilder()
                        .setHeader(buildGrpcHeader(context))
                        .setBody(
                                AddProjectMemberRequestBody.newBuilder()
                                        .setProjectId(projectId)
                                        .setRole(projectMapper.toGrpcProjectRole(requestDto.getRole()))
                                        .setAddedMemberId(requestDto.getUserId())
                                        .setActorUserId(context.userContext().userId())
                                        .build())
                        .build()
                ))
        ).map(projectMapper::toRestAddProjectMemberResponse);
    }

    /**
     * Вызов изменения роли участника в проекте
     * @param projectId идентификатор проекта
     * @param userId идентификатор участника
     * @param request параметры создаваемого проекта
     * @param context контекст запроса
     * @return Rest DTO изменения участника проекта
     */
    public Mono<ProjectMemberResponseDto> changeProjectMemberRole(
            String projectId,
            String userId,
            Mono<ChangeProjectMemberRoleRequestDto> request,
            GatewayContext context
    ) {
        log.info("[{}] Calling changeProjectMemberRole", context.requestId());

        return request.flatMap(requestDto-> ru.taska.security.tenant.RpcContextBridge.outbound(() -> dynamicStub().changeProjectMemberRole(
                ChangeProjectMemberRoleRequest.newBuilder()
                        .setHeader(buildGrpcHeader(context))
                        .setBody(
                                ChangeProjectMemberRoleRequestBody.newBuilder()

                                        .setProjectId(projectId)
                                        .setChangedMemberId(userId)
                                        .setActorUserId(context.userContext().userId())
                                        .setRole(projectMapper.toGrpcProjectRole(requestDto.getRole()))
                                        .build()
                        )
                        .build()
                ))
        ).map(projectMapper::toRestChangeProjectMemberRoleResponse);
    }

    /**
     * Вызов удаления участника проекта
     * @param projectId идентификатор проекта
     * @param userId идентификатор участника
     * @param context контекст запроса
     * @return
     */
    public Mono<Void> removeProjectMember(
            String projectId,
            String userId,
            GatewayContext context
    ){
        return ru.taska.security.tenant.RpcContextBridge.outbound(() -> dynamicStub().rmProjectMember(
                RmProjectMemberRequest.newBuilder()
                        .setHeader(buildGrpcHeader(context))
                        .setBody(RmProjectMemberRequestBody.newBuilder()
                                .setProjectId(projectId)
                                .setDeletedMemberId(userId)
                                .setActorUserId(context.userContext().userId())
                                .build())
                        .build()
        )).then();
    }


    /**
     * Вызов получения списка участников проекта
     * @param projectId идентификатор проекта
     * @param context контекст запроса
     *
     * @return Rest DTO участников проекта
     */
    public Mono<ListProjectMemberDetailsDto> getProjectMembers(
            String projectId,
            GatewayContext context
    ) {
        log.info("[{}] Calling getProjectMembers",context.requestId());
        return ru.taska.security.tenant.RpcContextBridge.outbound(() -> dynamicStub().getProjectMembers(
                    GetListProjectMemberRequest.newBuilder()
                        .setHeader(buildGrpcHeader(context))
                        .setBody(GetListProjectMemberRequestBody.newBuilder()
                                .setProjectId(projectId)
                                .setActorUserId(context.userContext().userId())
                                .build())
                        .build()))
                .map(projectMapper::toListProjectMemberDetailsDto);
    }

    /**
     * Возвращает gRPC stub с динамически настроенным временем ожидания (deadline).
     */
    private ReactorProjectServiceGrpc.ReactorProjectServiceStub dynamicStub() {
        return projectServiceStub.withDeadlineAfter(properties.projectService().deadlineDuration().toMillis(), TimeUnit.MILLISECONDS);
    }
    private Header buildGrpcHeader(GatewayContext context) {
        return ru.taska.mapper.MappingUtils.buildGrpcHeader(context);
    }
}
