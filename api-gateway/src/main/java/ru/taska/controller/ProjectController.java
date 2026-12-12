package ru.taska.controller;

import jakarta.validation.ConstraintViolation;
import jakarta.validation.ConstraintViolationException;
import jakarta.validation.Validator;

import lombok.RequiredArgsConstructor;

import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.ServerWebInputException;

import reactor.core.publisher.Mono;

import ru.taska.api.ProjectApi;
import ru.taska.domain.EndpointSecurity;
import ru.taska.domain.dto.AddProjectMemberRequestDto;
import ru.taska.domain.dto.ChangeProjectMemberRoleRequestDto;
import ru.taska.domain.dto.CreateProjectRequestDto;
import ru.taska.domain.dto.ListMyProjectResponseDto;
import ru.taska.domain.dto.ListProjectMemberDetailsDto;
import ru.taska.domain.dto.ProjectContextResponseDto;
import ru.taska.domain.dto.ProjectMemberResponseDto;
import ru.taska.domain.dto.ProjectResponseDto;
import ru.taska.domain.dto.UpdateProjectRequestDto;
import ru.taska.filter.GatewayRequestExecutor;
import ru.taska.transport.grpc.GrpcProjectServiceClient;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.util.Set;
import java.util.UUID;

/**
 * REST-контроллер для работы с проектами
 * Делегирует обработку запросов {@link GatewayRequestExecutor}
 * и взаимодействие с project-сервисом через {@link GrpcProjectServiceClient}.
 */
@RestController
@RequiredArgsConstructor
public class ProjectController implements ProjectApi {
    private final ru.taska.transport.grpc.TaskQuotaClient taskQuotas;


    private final GatewayRequestExecutor executor;
    private final GrpcProjectServiceClient projectClient;
    private final ObjectMapper objectMapper;
    private final Validator validator;

    /** POST /api/v1/projects Создает проект → 201 CREATED */
    // Source-compatible convenience overload for existing callers.
    public Mono<ResponseEntity<ProjectResponseDto>> createProject(
            Mono<CreateProjectRequestDto> body, ServerWebExchange exchange) {
        return createProjectBody(body, null, exchange);
    }

    @Override
    public Mono<ResponseEntity<ProjectResponseDto>> createProject(
            Mono<CreateProjectRequestDto> body, UUID idempotencyKey, ServerWebExchange exchange) {
        var values = exchange.getRequest().getHeaders().get("Idempotency-Key");
        if (values != null
                && (idempotencyKey == null
                        || values.size() != 1
                        || !idempotencyKey.toString().equals(values.getFirst())))
            return Mono.error(
                    new ServerWebInputException("Idempotency-Key must be a single canonical UUID"));
        return createProjectBody(body, idempotencyKey, exchange);
    }

    private Mono<ResponseEntity<ProjectResponseDto>> createProjectBody(
            Mono<CreateProjectRequestDto> body, UUID idempotencyKey, ServerWebExchange exchange) {
        return body.flatMap(
                request ->
                        executor.execute(
                                        exchange,
                                        EndpointSecurity.PROTECTED,
                                        context ->
                                                idempotencyKey == null
                                                        ? projectClient.createProject(
                                                                Mono.just(request), context)
                                                        : projectClient.createProject(
                                                                Mono.just(request),
                                                                context,
                                                                idempotencyKey.toString()))
                                .map(
                                        response ->
                                                ResponseEntity.status(HttpStatus.CREATED)
                                                        .body(response)));
    }

    /** GET /api/v1/projects/{projectId} Получает проект по ID → 200 OK */
    @Override
    public Mono<ResponseEntity<ProjectResponseDto>> getProject(
            String projectId, ServerWebExchange exchange) {
        return executor.execute(
                        exchange,
                        EndpointSecurity.PROTECTED,
                        context -> projectClient.getProject(projectId, context))
                .map(ResponseEntity::ok);
    }

    /**
     * GET /api/v1/projects/{projectId}/context
     * Получает контекст проекта по ID → 200 OK
     */
    @Override
    public Mono<ResponseEntity<ProjectContextResponseDto>> getProjectContext(
            UUID projectId,
            ServerWebExchange exchange
    ) {
        return executor.execute(exchange, EndpointSecurity.PROTECTED, context ->
                        projectClient.getProjectContext(String.valueOf(projectId), context)
                            .flatMap(dto -> taskQuotas.read(java.util.List.of(projectId.toString()), context)
                                    .map(quotas -> {
                                        dto.setTaskQuota(quotas.get(projectId.toString()));
                                        return dto;
                                    })))
                .map(ResponseEntity::ok);
    }

    /**
     * PATCH /api/v1/projects/{projectId}
     * Обновляет проект (имя/описание/цвет, PATCH-семантика) → 200 OK
     * <ul>
     *     <li>Тело запроса читается вручную (через {@link JsonNode}), а не через стандартный
     *     {@code @RequestBody}-декодер, потому что Jackson-десериализация в POJO не различает
     *     "поле отсутствует в JSON" и "поле явно передано как null" — оба дают null в DTO.</li>
     *     <li>Явный null у color/description трактуется как сброс значения в null; отсутствие поля —
     *     как "не менять" (см. {@link ru.taska.domain.dto.UpdateProjectRequestDto}).</li>
     *     <li>Явный null у name, в отличие от color/description, недопустим и приводит к 400 —
     *     "имя = null" бизнес-логически бессмысленно, как и пустая строка (которая уже отклоняется
     *     через {@code @Size(min = 1)}).</li>
     *     <li>Bean Validation не видит разницы между "null" и "не передано" на уровне DTO-поля,
     *     поэтому эта проверка сделана вручную, до вызова {@link #validate}.</li>
     *     <li>Параметр {@code updateProjectRequestDto}, инжектируемый сгенерированным {@link ProjectApi},
     *     намеренно не используется — тело запроса имеет ровно одного подписчика (ниже), чтобы не
     *     читать реактивный body-поток дважды.</li>
     * </ul>
     */
    @Override
    public Mono<ResponseEntity<ProjectResponseDto>> updateProject(
            String projectId,
            Mono<UpdateProjectRequestDto> updateProjectRequestDto,
            ServerWebExchange exchange
    ) {
        return executor.execute(
                        exchange,
                        EndpointSecurity.PROTECTED,
                        context ->
                                readBodyAsJsonNode(exchange)
                                        .flatMap(
                                                bodyNode -> {
                                                    if (isExplicitNull(bodyNode, "name")) {
                                                        return Mono.error(
                                                                new ServerWebInputException(
                                                                        "Field 'name' must not be"
                                                                            + " null"));
                                                    }

                                                    boolean clearColor =
                                                            isExplicitNull(bodyNode, "color");
                                                    boolean clearDescription =
                                                            isExplicitNull(bodyNode, "description");

                                                    UpdateProjectRequestDto dto;
                                                    try {
                                                        dto =
                                                                objectMapper.treeToValue(
                                                                        bodyNode,
                                                                        UpdateProjectRequestDto
                                                                                .class);
                                                    } catch (RuntimeException error) {
                                                        return Mono.error(
                                                                new ServerWebInputException(
                                                                        "Invalid project fields",
                                                                        null,
                                                                        error));
                                                    }
                                                    validate(dto);
                                                    return projectClient.updateProject(
                                                            projectId,
                                                            Mono.just(dto),
                                                            clearColor,
                                                            clearDescription,
                                                            context);
                                                }))
                .map(ResponseEntity::ok);
    }

    /**
     * GET /api/v1/projects
     * Получает проекты текущего пользователя → 200 OK
     */
    @Override
    public Mono<ResponseEntity<ListMyProjectResponseDto>> listMyProjects(
            Boolean includeArchived, ServerWebExchange exchange) {
        exchange.getResponse().getHeaders().setCacheControl("private, no-store");
        return executor.execute(exchange, EndpointSecurity.PROTECTED,
                        context -> Boolean.TRUE.equals(includeArchived)
                                ? projectClient.listMyProjects(context, true)
                                : projectClient.listMyProjects(context))
                .map(ResponseEntity::ok);
    }

    /**
     * POST /api/v1/projects/{projectId}/members
     * Добавляет участника → 201 CREATED
     */
    @Override
    public Mono<ResponseEntity<ProjectMemberResponseDto>> addProjectMember(
            String projectId,
            Mono<AddProjectMemberRequestDto> addProjectMemberRequestDto,
            ServerWebExchange exchange
    ) {
        return executor.execute(exchange, EndpointSecurity.PROTECTED, context ->
                projectClient.addProjectMember(projectId,addProjectMemberRequestDto,context))
                        .map(response -> ResponseEntity.status(HttpStatus.CREATED).body(response));
    }

    /**
     * PATCH /api/v1/projects/{projectId}/members/{userId}
     * Меняет роль участника → 200 OK
     */
    @Override
    public Mono<ResponseEntity<ProjectMemberResponseDto>> changeProjectMemberRole(
            String projectId,
            String userId,
            Mono<ChangeProjectMemberRoleRequestDto> changeProjectMemberRoleRequestDto,
            ServerWebExchange exchange
    ) {
        return executor.execute(exchange, EndpointSecurity.PROTECTED,context ->
                projectClient.changeProjectMemberRole(projectId,userId,changeProjectMemberRoleRequestDto,context))
                        .map(ResponseEntity::ok);
    }

    /**
     * DELETE /api/v1/projects/{projectId}/members/{userId}
     * Удаляет участника → 204 NO CONTENT
     */
    @Override
    public Mono<ResponseEntity<Void>> removeProjectMember(
            String projectId,
            String userId,
            ServerWebExchange exchange
    ) {
        return executor.execute(exchange, EndpointSecurity.PROTECTED,context ->
                projectClient.removeProjectMember(projectId,userId,context))
                        .thenReturn(ResponseEntity.noContent().build());
    }

    /**
     * GET /api/v1/projects/{projectId}/members
     * Возвращает список участников проекта → 200 OK
     */
    @Override
    public Mono<ResponseEntity<ListProjectMemberDetailsDto>> getProjectMembers(
            String projectId,
            ServerWebExchange exchange
    ) {
        return executor.execute(exchange, EndpointSecurity.PROTECTED, context ->
                        projectClient.getProjectMembers(projectId, context))
                .map(ResponseEntity::ok);
    }

    ///=================== Utils ======================

    private Mono<JsonNode> readBodyAsJsonNode(ServerWebExchange exchange) {
        return DataBufferUtils.join(exchange.getRequest().getBody(), 16 * 1024)
                .onErrorMap(
                        org.springframework.core.io.buffer.DataBufferLimitException.class,
                        error ->
                                new org.springframework.web.server.ResponseStatusException(
                                        HttpStatus.PAYLOAD_TOO_LARGE,
                                        "Project request is too large"))
                .map(this::parseJsonNode)
                .switchIfEmpty(Mono.error(new ServerWebInputException("Request body is required")));
    }

    private JsonNode parseJsonNode(DataBuffer dataBuffer) {
        try {
            byte[] bytes = new byte[dataBuffer.readableByteCount()];
            dataBuffer.read(bytes);
            JsonNode node = objectMapper.readTree(bytes);
            if (node == null || !node.isObject())
                throw new ServerWebInputException("Project patch must be a JSON object");
            for (String field : node.propertyNames()) {
                if (!Set.of("name", "description", "color").contains(field))
                    throw new ServerWebInputException(
                            "Unknown or immutable project field: " + field);
                if (!node.get(field).isNull() && !node.get(field).isTextual())
                    throw new ServerWebInputException("Project fields must be strings");
            }
            if (node.hasNonNull("name") && node.get("name").asString().isBlank())
                throw new ServerWebInputException("name must be nonblank");
            return node;
        } catch (ServerWebInputException e) {
            throw e;
        } catch (Exception e) {
            throw new ServerWebInputException("Malformed JSON request body", null, e);
        } finally {
            DataBufferUtils.release(dataBuffer);
        }
    }

    private boolean isExplicitNull(JsonNode bodyNode, String fieldName) {
        return bodyNode.has(fieldName) && bodyNode.get(fieldName).isNull();
    }

    private void validate(UpdateProjectRequestDto dto) {
        Set<ConstraintViolation<UpdateProjectRequestDto>> violations = validator.validate(dto);
        if (!violations.isEmpty()) {
            throw new ConstraintViolationException(violations);
        }
    }
}
