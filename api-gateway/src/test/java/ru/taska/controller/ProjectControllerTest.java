package ru.taska.controller;

import io.grpc.Status;

import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webflux.test.autoconfigure.WebFluxTest;
import org.springframework.context.annotation.Import;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.test.web.reactive.server.WebTestClient;
import org.springframework.web.server.ResponseStatusException;

import reactor.core.publisher.Mono;

import ru.taska.api.auth.v1.ValidateAccessTokenResponse;
import ru.taska.api.common.v1.UserContext;
import ru.taska.domain.GatewayUserContext;
import ru.taska.domain.GatewayUserStatus;
import ru.taska.domain.GlobalRole;
import ru.taska.domain.dto.AddProjectMemberRequestDto;
import ru.taska.domain.dto.AvatarDto;
import ru.taska.domain.dto.ChangeProjectMemberRoleRequestDto;
import ru.taska.domain.dto.CreateProjectRequestDto;
import ru.taska.domain.dto.ListMyProjectResponseDto;
import ru.taska.domain.dto.ListProjectMemberDetailsDto;
import ru.taska.domain.dto.ProjectContextResponseDto;
import ru.taska.domain.dto.ProjectMemberDetailsDto;
import ru.taska.domain.dto.ProjectMemberResponseDto;
import ru.taska.domain.dto.ProjectMemberRoleDto;
import ru.taska.domain.dto.ProjectResponseDto;
import ru.taska.domain.dto.UpdateProjectRequestDto;
import ru.taska.error.GatewayErrorHandler;
import ru.taska.error.RestErrorMapper;
import ru.taska.filter.BearerTokenExtractor;
import ru.taska.filter.GatewayContextFactory;
import ru.taska.filter.GatewayRequestExecutor;
import ru.taska.filter.RequestIdProvider;
import ru.taska.mapper.ContextMapper;
import ru.taska.transport.grpc.GrpcAuthServiceClient;
import ru.taska.transport.grpc.GrpcProjectServiceClient;

import java.util.List;
import java.util.UUID;

@WebFluxTest(controllers = ProjectController.class)
@Import({
        GatewayRequestExecutor.class,
        GatewayContextFactory.class,
        RequestIdProvider.class,
        BearerTokenExtractor.class,
        GatewayErrorHandler.class,
        RestErrorMapper.class
})
public class ProjectControllerTest {

    private static final String TOKEN = "Bearer JWT-token";
    private static final String USER_ID = "d221b01d-9c5b-4c3b-b3be-b5502f9d1a12";
    private static final String PROJECT_ID = "6d774efa-57d8-4ae0-a27e-2984d1dfbbf6";
    private static final String MEMBER_ID = "7adceb90-d1ea-4e32-bda7-9c9bd8aa8ef5";
    private static final String PROJECT_KEY = "TASKA";
    private static final String PROJECT_NAME = "Taska Platform";

    @Autowired
    private WebTestClient webTestClient;

    @Autowired
    private GatewayContextFactory contextFactory;

    @MockitoBean
    private GrpcAuthServiceClient authClient;

    @MockitoBean
    private GrpcProjectServiceClient projectClient;

    @MockitoBean
    private ru.taska.transport.grpc.TaskQuotaClient taskQuotas;

    @MockitoBean
    private ContextMapper contextMapper;

    @BeforeEach
    void setUp() {
        ReflectionTestUtils.setField(contextFactory, "nodeId", "gateway-test-node");
        Mockito.lenient().when(taskQuotas.read(Mockito.anyList(), Mockito.any()))
                .thenReturn(Mono.just(java.util.Map.of()));
    }

    // ========== CREATE PROJECT ==========

    @Test
    @DisplayName("Должен успешно создать проект и вернуть 201 Created")
    void createProject_shouldReturn201Created() {
        // given
        mockAuthenticatedUser();

        var request = new CreateProjectRequestDto();
        request.setProjectKey(PROJECT_KEY);
        request.setName(PROJECT_NAME);

        var response = new ProjectResponseDto();
        response.setId(PROJECT_ID);
        response.setProjectKey(PROJECT_KEY);
        response.setName(PROJECT_NAME);

        Mockito.when(projectClient.createProject(Mockito.any(), Mockito.any()))
                .thenReturn(Mono.just(response));

        // when & then
        webTestClient.post()
                .uri("/api/v1/projects")
                .header(HttpHeaders.AUTHORIZATION, TOKEN)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(request)
                .exchange()
                .expectStatus().isCreated()
                .expectHeader().exists("X-Request-Id")
                .expectHeader().contentType(MediaType.APPLICATION_JSON)
                .expectBody(ProjectResponseDto.class).isEqualTo(response);

        Mockito.verify(projectClient).createProject(Mockito.any(), Mockito.any());
    }

    @Test
    void creationForwardsOneCanonicalRetryKey() {
        mockAuthenticatedUser();
        var key = UUID.randomUUID().toString();
        var request = new CreateProjectRequestDto();
        request.setProjectKey(PROJECT_KEY);
        request.setName(PROJECT_NAME);
        var response = new ProjectResponseDto();
        response.setId(PROJECT_ID);
        response.setProjectKey(PROJECT_KEY);
        response.setName(PROJECT_NAME);
        Mockito.when(projectClient.createProject(Mockito.any(), Mockito.any(), Mockito.eq(key)))
                .thenReturn(Mono.just(response));
        webTestClient
                .post()
                .uri("/api/v1/projects")
                .header(HttpHeaders.AUTHORIZATION, TOKEN)
                .header("Idempotency-Key", key)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(request)
                .exchange()
                .expectStatus()
                .isCreated();
        Mockito.verify(projectClient).createProject(Mockito.any(), Mockito.any(), Mockito.eq(key));
        Mockito.verify(projectClient, Mockito.never()).createProject(Mockito.any(), Mockito.any());
    }

    @Test
    void creationRejectsAmbiguousAndNoncanonicalRetryKeys() {
        mockAuthenticatedUser();
        var request = new CreateProjectRequestDto();
        request.setProjectKey(PROJECT_KEY);
        request.setName(PROJECT_NAME);
        for (var headers :
                List.of(
                        new String[] {"AAAAAAAA-AAAA-AAAA-AAAA-AAAAAAAAAAAA"},
                        new String[] {"1-1-1-1-1"},
                        new String[] {""},
                        new String[] {UUID.randomUUID().toString(), UUID.randomUUID().toString()}))
            webTestClient
                    .post()
                    .uri("/api/v1/projects")
                    .header(HttpHeaders.AUTHORIZATION, TOKEN)
                    .header("Idempotency-Key", headers)
                    .contentType(MediaType.APPLICATION_JSON)
                    .bodyValue(request)
                    .exchange()
                    .expectStatus()
                    .isBadRequest();
        Mockito.verifyNoInteractions(projectClient);
    }

    @Test
    @DisplayName("Должен вернуть 400 Bad Request при пустом projectKey")
    void createProject_shouldReturn400_whenProjectKeyIsEmpty() {
        // given
        mockAuthenticatedUser();

        var request = new CreateProjectRequestDto();
        request.setProjectKey("");
        request.setName(PROJECT_NAME);

        // when & then
        webTestClient.post()
                .uri("/api/v1/projects")
                .header(HttpHeaders.AUTHORIZATION, TOKEN)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(request)
                .exchange()
                .expectStatus().isBadRequest()
                .expectHeader().exists("X-Request-Id")
                .expectBody()
                .jsonPath("$.code").exists()
                .jsonPath("$.message").exists();

        Mockito.verify(projectClient, Mockito.never()).createProject(Mockito.any(), Mockito.any());
    }

    @Test
    @DisplayName("Должен вернуть 400 Bad Request при пустом name")
    void createProject_shouldReturn400_whenNameIsEmpty() {
        // given
        mockAuthenticatedUser();

        var request = new CreateProjectRequestDto();
            request.setProjectKey(PROJECT_KEY);
            request.setName(null);

        // when & then
        webTestClient.post()
                .uri("/api/v1/projects")
                .header(HttpHeaders.AUTHORIZATION, TOKEN)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(request)
                .exchange()
                .expectStatus().isBadRequest()
                .expectHeader().exists("X-Request-Id");
    }

    @Test
    @DisplayName("Должен вернуть 409 Conflict при существующем projectKey")
    void createProject_shouldReturn409_whenProjectKeyExists() {
        // given
        mockAuthenticatedUser();

        var request = new CreateProjectRequestDto();
                request.setProjectKey(PROJECT_KEY);
                request.setName(PROJECT_NAME);

        Mockito.when(projectClient.createProject(Mockito.any(), Mockito.any()))
                .thenReturn(
                        Mono.error(
                                new ResponseStatusException(
                                        HttpStatus.CONFLICT, "Project key already exists")));

        // when & then
        webTestClient.post()
                .uri("/api/v1/projects")
                .header(HttpHeaders.AUTHORIZATION, TOKEN)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(request)
                .exchange()
                .expectStatus().isEqualTo(HttpStatus.CONFLICT)
                .expectHeader().exists("X-Request-Id")
                .expectBody()
                .jsonPath("$.code").exists()
                .jsonPath("$.message").exists();
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(
            strings = {
                "",
                " ",
                "null",
                "[]",
                "42",
                "{",
                "{\"name\":123}",
                "{\"color\":{}}",
                "{\"projectKey\":\"NEW\"}",
                "{\"name\":\"   \"}"
            })
    void updateProjectRejectsInvalidBodyWithoutCallingBackend(String body) {
        mockAuthenticatedUser();
        var call = webTestClient.patch().uri("/api/v1/projects/{projectId}", PROJECT_ID)
                .header(HttpHeaders.AUTHORIZATION, TOKEN).contentType(MediaType.APPLICATION_JSON);
        call.bodyValue(body).exchange().expectStatus().isBadRequest();
        Mockito.verify(projectClient, Mockito.never()).updateProject(Mockito.any(), Mockito.any(), Mockito.anyBoolean(), Mockito.anyBoolean(), Mockito.any());
    }

    // ========== UPDATE PROJECT ==========

    @Test
    @DisplayName("Должен успешно обновить проект и вернуть 200 OK")
    void updateProject_shouldReturn200OK() {
        // given
        mockAuthenticatedUser();

        var request = new UpdateProjectRequestDto();
        request.setName("New name");
        request.setDescription("New description");
        request.setColor("#0052CC");

        var response = new ProjectResponseDto();
        response.setId(PROJECT_ID);
        response.setProjectKey(PROJECT_KEY);
        response.setName("New name");
        response.setDescription("New description");
        response.setColor("#0052CC");

        Mockito.when(projectClient.updateProject(Mockito.any(), Mockito.any(), Mockito.anyBoolean(), Mockito.anyBoolean(), Mockito.any()))
                .thenReturn(Mono.just(response));

        // when & then
        webTestClient.patch()
                .uri("/api/v1/projects/{projectId}", PROJECT_ID)
                .header(HttpHeaders.AUTHORIZATION, TOKEN)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(request)
                .exchange()
                .expectStatus().isOk()
                .expectHeader().exists("X-Request-Id")
                .expectBody(ProjectResponseDto.class).isEqualTo(response);

        Mockito.verify(projectClient).updateProject(
                Mockito.eq(PROJECT_ID), Mockito.any(), Mockito.eq(false), Mockito.eq(false), Mockito.any());
    }

    @Test
    @DisplayName("Должен вернуть 400 Bad Request при невалидном HEX-формате color")
    void updateProject_shouldReturn400_whenColorIsInvalid() {
        // given
        mockAuthenticatedUser();

        var request = new UpdateProjectRequestDto();
        request.setColor("not-a-hex-color");

        // when & then
        webTestClient.patch()
                .uri("/api/v1/projects/{projectId}", PROJECT_ID)
                .header(HttpHeaders.AUTHORIZATION, TOKEN)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(request)
                .exchange()
                .expectStatus().isBadRequest()
                .expectHeader().exists("X-Request-Id")
                .expectBody()
                .jsonPath("$.code").exists()
                .jsonPath("$.message").exists();
    }

    @Test
    @DisplayName("Должен вернуть 400 Bad Request при слишком длинном name")
    void updateProject_shouldReturn400_whenNameTooLong() {
        // given
        mockAuthenticatedUser();

        var request = new UpdateProjectRequestDto();
        request.setName("a".repeat(256));

        // when & then
        webTestClient.patch()
                .uri("/api/v1/projects/{projectId}", PROJECT_ID)
                .header(HttpHeaders.AUTHORIZATION, TOKEN)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(request)
                .exchange()
                .expectStatus().isBadRequest()
                .expectHeader().exists("X-Request-Id")
                .expectBody()
                .jsonPath("$.code").exists()
                .jsonPath("$.message").exists();
    }

    @Test
    @DisplayName("Должен вернуть 400 Bad Request при слишком длинном description")
    void updateProject_shouldReturn400_whenDescriptionTooLong() {
        // given
        mockAuthenticatedUser();

        var request = new UpdateProjectRequestDto();
        request.setDescription("a".repeat(2001));

        // when & then
        webTestClient.patch()
                .uri("/api/v1/projects/{projectId}", PROJECT_ID)
                .header(HttpHeaders.AUTHORIZATION, TOKEN)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(request)
                .exchange()
                .expectStatus().isBadRequest()
                .expectHeader().exists("X-Request-Id")
                .expectBody()
                .jsonPath("$.code").exists()
                .jsonPath("$.message").exists();
    }

    @Test
    @DisplayName(
            "PATCH с {\"color\": null} должен смаппиться в clearColor=true (явный сброс, а не \"не"
                + " менять\")")
    void updateProject_shouldMapExplicitNullColorToClearColorTrue() {
        // given
        mockAuthenticatedUser();

        var response = new ProjectResponseDto();
        response.setId(PROJECT_ID);

        Mockito.when(projectClient.updateProject(Mockito.any(), Mockito.any(), Mockito.anyBoolean(), Mockito.anyBoolean(), Mockito.any()))
                .thenReturn(Mono.just(response));

        // when & then: поле color присутствует в теле и явно равно null
        webTestClient.patch()
                .uri("/api/v1/projects/{projectId}", PROJECT_ID)
                .header(HttpHeaders.AUTHORIZATION, TOKEN)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"color\": null}")
                .exchange()
                .expectStatus().isOk();

        Mockito.verify(projectClient).updateProject(
                Mockito.eq(PROJECT_ID), Mockito.any(), Mockito.eq(true), Mockito.eq(false), Mockito.any());
    }

    @Test
    @DisplayName(
            "PATCH без поля color вообще должен смаппиться в clearColor=false (\"не менять\", а не"
                + " сброс)")
    void updateProject_shouldNotClearColor_whenColorFieldAbsent() {
        // given
        mockAuthenticatedUser();

        var response = new ProjectResponseDto();
        response.setId(PROJECT_ID);

        Mockito.when(projectClient.updateProject(Mockito.any(), Mockito.any(), Mockito.anyBoolean(), Mockito.anyBoolean(), Mockito.any()))
                .thenReturn(Mono.just(response));

        // when & then: поле color вообще отсутствует в теле (не null, а именно отсутствует)
        webTestClient.patch()
                .uri("/api/v1/projects/{projectId}", PROJECT_ID)
                .header(HttpHeaders.AUTHORIZATION, TOKEN)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"name\": \"Just a rename\"}")
                .exchange()
                .expectStatus().isOk();

        Mockito.verify(projectClient).updateProject(
                Mockito.eq(PROJECT_ID), Mockito.any(), Mockito.eq(false), Mockito.eq(false), Mockito.any());
    }

    @Test
    @DisplayName("PATCH с {\"name\": null} должен вернуть 400 Bad Request, а не no-op 200")
    void updateProject_shouldReturn400_whenNameIsExplicitNull() {
        // given
        mockAuthenticatedUser();

        // when & then: поле name присутствует в теле и явно равно null
        webTestClient.patch()
                .uri("/api/v1/projects/{projectId}", PROJECT_ID)
                .header(HttpHeaders.AUTHORIZATION, TOKEN)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"name\": null}")
                .exchange()
                .expectStatus().isBadRequest()
                .expectHeader().exists("X-Request-Id")
                .expectBody()
                .jsonPath("$.code").exists()
                .jsonPath("$.message").exists();

        Mockito.verify(projectClient, Mockito.never()).updateProject(
                Mockito.any(), Mockito.any(), Mockito.anyBoolean(), Mockito.anyBoolean(), Mockito.any());
    }

    @Test
    @DisplayName("PATCH с {\"description\": null} должен смаппиться в clearDescription=true")
    void updateProject_shouldMapExplicitNullDescriptionToClearDescriptionTrue() {
        // given
        mockAuthenticatedUser();

        var response = new ProjectResponseDto();
        response.setId(PROJECT_ID);

        Mockito.when(projectClient.updateProject(Mockito.any(), Mockito.any(), Mockito.anyBoolean(), Mockito.anyBoolean(), Mockito.any()))
                .thenReturn(Mono.just(response));

        // when & then
        webTestClient.patch()
                .uri("/api/v1/projects/{projectId}", PROJECT_ID)
                .header(HttpHeaders.AUTHORIZATION, TOKEN)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"description\": null}")
                .exchange()
                .expectStatus().isOk();

        Mockito.verify(projectClient).updateProject(
                Mockito.eq(PROJECT_ID), Mockito.any(), Mockito.eq(false), Mockito.eq(true), Mockito.any());
    }

    @Test
    @DisplayName("PATCH без поля description вообще должен смаппиться в clearDescription=false")
    void updateProject_shouldNotClearDescription_whenDescriptionFieldAbsent() {
        // given
        mockAuthenticatedUser();

        var response = new ProjectResponseDto();
        response.setId(PROJECT_ID);

        Mockito.when(projectClient.updateProject(Mockito.any(), Mockito.any(), Mockito.anyBoolean(), Mockito.anyBoolean(), Mockito.any()))
                .thenReturn(Mono.just(response));

        // when & then
        webTestClient.patch()
                .uri("/api/v1/projects/{projectId}", PROJECT_ID)
                .header(HttpHeaders.AUTHORIZATION, TOKEN)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"name\": \"Just a rename\"}")
                .exchange()
                .expectStatus().isOk();

        Mockito.verify(projectClient).updateProject(
                Mockito.eq(PROJECT_ID), Mockito.any(), Mockito.eq(false), Mockito.eq(false), Mockito.any());
    }

    // ========== LIST PROJECTS ==========

    @Test
    void includeArchivedReachesTheProjectClient() {
        mockAuthenticatedUser();
        Mockito.when(projectClient.listMyProjects(Mockito.any(), Mockito.eq(true)))
                .thenReturn(Mono.just(new ListMyProjectResponseDto()));
        webTestClient.get().uri("/api/v1/projects?includeArchived=true")
                .header(HttpHeaders.AUTHORIZATION, TOKEN).exchange().expectStatus().isOk();
        Mockito.verify(projectClient).listMyProjects(Mockito.any(), Mockito.eq(true));
    }

    @Test
    @DisplayName("Должен вернуть список проектов с кодом 200 OK")
    void listMyProjects_shouldReturn200OK() {
        // given
        mockAuthenticatedUser();

        var response = new ListMyProjectResponseDto();
        response.setItems(java.util.Collections.emptyList());

        Mockito.when(projectClient.listMyProjects(Mockito.any()))
                .thenReturn(Mono.just(response));

        // when & then
        webTestClient.get()
                .uri("/api/v1/projects")
                .header(HttpHeaders.AUTHORIZATION, TOKEN)
                .exchange()
                .expectStatus().isOk()
                .expectHeader().exists("X-Request-Id")
                .expectHeader().contentType(MediaType.APPLICATION_JSON)
                .expectBody(ListMyProjectResponseDto.class).isEqualTo(response);

        Mockito.verify(projectClient).listMyProjects(Mockito.any());
    }

    @Test
    @DisplayName("Должен вернуть пустой список с кодом 200 OK")
    void listMyProjects_shouldReturnEmptyList() {
        // given
        mockAuthenticatedUser();

        var response = new ListMyProjectResponseDto();
        response.setItems(java.util.Collections.emptyList());

        Mockito.when(projectClient.listMyProjects(Mockito.any()))
                .thenReturn(Mono.just(response));

        // when & then
        webTestClient.get()
                .uri("/api/v1/projects")
                .header(HttpHeaders.AUTHORIZATION, TOKEN)
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.items").isEmpty();
    }

    // ========== GET PROJECT ==========

    @Test
    @DisplayName("Должен вернуть проект с кодом 200 OK")
    void getProject_shouldReturn200OK() {
        // given
        mockAuthenticatedUser();

        var response = new ProjectResponseDto();
        response.setId(PROJECT_ID);
        response.setProjectKey(PROJECT_KEY);
        response.setName(PROJECT_NAME);

        Mockito.when(projectClient.getProject(Mockito.any(), Mockito.any()))
                .thenReturn(Mono.just(response));

        // when & then
        webTestClient.get()
                .uri("/api/v1/projects/{projectId}", PROJECT_ID)
                .header(HttpHeaders.AUTHORIZATION, TOKEN)
                .exchange()
                .expectStatus().isOk()
                .expectHeader().exists("X-Request-Id")
                .expectBody(ProjectResponseDto.class).isEqualTo(response);

        Mockito.verify(projectClient).getProject(Mockito.eq(PROJECT_ID), Mockito.any());
    }

    @Test
    @DisplayName("Должен вернуть 403 Forbidden при отсутствии доступа к проекту")
    void getProject_shouldReturn403_whenAccessDenied() {
        // given
        mockAuthenticatedUser();

        Mockito.when(projectClient.getProject(Mockito.any(), Mockito.any()))
                .thenReturn(
                        Mono.error(
                                new ResponseStatusException(
                                        HttpStatus.FORBIDDEN, "Access Denied")));

        // when & then
        webTestClient.get()
                .uri("/api/v1/projects/{projectId}", PROJECT_ID)
                .header(HttpHeaders.AUTHORIZATION, TOKEN)
                .exchange()
                .expectStatus().isForbidden()
                .expectHeader().exists("X-Request-Id")
                .expectBody()
                .jsonPath("$.code").exists()
                .jsonPath("$.message").exists();
    }

    // ========== ADD MEMBER ==========

    @Test
    @DisplayName("Должен успешно добавить участника с кодом 201 Created")
    void addProjectMember_shouldReturn201Created() {
        // given
        mockAuthenticatedUser();

        var request = new AddProjectMemberRequestDto();
        request.setUserId(MEMBER_ID);
        request.setRole(ProjectMemberRoleDto.MEMBER);

        var response = new ProjectMemberResponseDto();
        response.setProjectId(PROJECT_ID);
        response.setUserId(MEMBER_ID);
        response.setRole("MEMBER");

        Mockito.when(projectClient.addProjectMember(Mockito.any(), Mockito.any(), Mockito.any()))
                .thenReturn(Mono.just(response));

        // when & then
        webTestClient.post()
                .uri("/api/v1/projects/{projectId}/members", PROJECT_ID)
                .header(HttpHeaders.AUTHORIZATION, TOKEN)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(request)
                .exchange()
                .expectStatus().isCreated()
                .expectHeader().exists("X-Request-Id")
                .expectBody(ProjectMemberResponseDto.class).isEqualTo(response);

        Mockito.verify(projectClient).addProjectMember(Mockito.eq(PROJECT_ID), Mockito.any(), Mockito.any());
    }

    @Test
    @DisplayName("Должен вернуть 409 Conflict при повторном добавлении участника")
    void addProjectMember_shouldReturn409_whenDuplicateMember() {
        // given
        mockAuthenticatedUser();

        var request = new AddProjectMemberRequestDto();
        request.setUserId(MEMBER_ID);
        request.setRole(ProjectMemberRoleDto.MEMBER);

        Mockito.when(projectClient.addProjectMember(Mockito.any(), Mockito.any(), Mockito.any()))
                .thenReturn(
                        Mono.error(
                                new ResponseStatusException(
                                        HttpStatus.CONFLICT, "User already a member")));

        // when & then
        webTestClient.post()
                .uri("/api/v1/projects/{projectId}/members", PROJECT_ID)
                .header(HttpHeaders.AUTHORIZATION, TOKEN)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(request)
                .exchange()
                .expectStatus().isEqualTo(HttpStatus.CONFLICT)
                .expectHeader().exists("X-Request-Id");
    }

    // ========== CHANGE MEMBER ROLE ==========

    @Test
    @DisplayName("Должен успешно изменить роль с кодом 200 OK")
    void changeProjectMemberRole_shouldReturn200OK() {
        // given
        mockAuthenticatedUser();

        var request = new ChangeProjectMemberRoleRequestDto();
        request.setRole(ProjectMemberRoleDto.VIEWER);

        var response = new ProjectMemberResponseDto();
        response.setProjectId(PROJECT_ID);
        response.setUserId(MEMBER_ID);
        response.setRole("VIEWER");

        Mockito.when(projectClient.changeProjectMemberRole(Mockito.any(), Mockito.any(), Mockito.any(), Mockito.any()))
                .thenReturn(Mono.just(response));

        // when & then
        webTestClient.patch()
                .uri("/api/v1/projects/{projectId}/members/{userId}", PROJECT_ID, MEMBER_ID)
                .header(HttpHeaders.AUTHORIZATION, TOKEN)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(request)
                .exchange()
                .expectStatus().isOk()
                .expectHeader().exists("X-Request-Id")
                .expectBody(ProjectMemberResponseDto.class).isEqualTo(response);

        Mockito.verify(projectClient).changeProjectMemberRole(Mockito.eq(PROJECT_ID), Mockito.eq(MEMBER_ID), Mockito.any(), Mockito.any());
    }

    // ========== REMOVE MEMBER ==========

    @Test
    @DisplayName("Должен успешно удалить участника с кодом 204 No Content")
    void removeProjectMember_shouldReturn204NoContent() {
        // given
        mockAuthenticatedUser();

        Mockito.when(projectClient.removeProjectMember(Mockito.any(), Mockito.any(), Mockito.any()))
                .thenReturn(Mono.empty());

        // when & then
        webTestClient.delete()
                .uri("/api/v1/projects/{projectId}/members/{userId}", PROJECT_ID, MEMBER_ID)
                .header(HttpHeaders.AUTHORIZATION, TOKEN)
                .exchange()
                .expectStatus().isNoContent()
                .expectHeader().exists("X-Request-Id")
                .expectBody().isEmpty();

        Mockito.verify(projectClient).removeProjectMember(Mockito.eq(PROJECT_ID), Mockito.eq(MEMBER_ID), Mockito.any());
    }

    // ========== ADMIN RULES ==========

    @Test
    @DisplayName("Должен вернуть 400 Bad Request при попытке удалить последнего ADMIN")
    void removeLastAdmin_shouldReturn400() {
        // given
        mockAuthenticatedUser();

        // Мокаем ошибку от project-service: нельзя удалить последнего админа
        Mockito.when(projectClient.removeProjectMember(Mockito.any(), Mockito.any(), Mockito.any()))
                .thenReturn(Mono.error(new ResponseStatusException(
                        HttpStatus.BAD_REQUEST,
                        "Cannot remove the last admin from the project"
                )));

        // when & then
        webTestClient.delete()
                .uri("/api/v1/projects/{projectId}/members/{userId}", PROJECT_ID, MEMBER_ID)
                .header(HttpHeaders.AUTHORIZATION, TOKEN)
                .exchange()
                .expectStatus().isBadRequest()
                .expectHeader().exists("X-Request-Id")
                .expectBody()
                .jsonPath("$.code").exists()
                .jsonPath("$.message").exists()
                .jsonPath("$.message").isEqualTo("Cannot remove the last admin from the project");

        Mockito.verify(projectClient).removeProjectMember(
                Mockito.eq(PROJECT_ID),
                Mockito.eq(MEMBER_ID),
                Mockito.any()
        );
    }

    @Test
    @DisplayName("Должен вернуть 400 Bad Request при попытке понизить последнего ADMIN")
    void changeLastAdminRole_shouldReturn400() {
        // given
        mockAuthenticatedUser();

        var request = new ChangeProjectMemberRoleRequestDto();
        request.setRole(ProjectMemberRoleDto.MEMBER);

        Mockito.when(projectClient.changeProjectMemberRole(
                        Mockito.any(),
                        Mockito.any(),
                        Mockito.any(),
                        Mockito.any())
                )
                .thenReturn(Mono.error(new ResponseStatusException(
                        HttpStatus.BAD_REQUEST,
                        "Can't modify last admin: " + MEMBER_ID + " in project: " + PROJECT_ID))
                );

        // when & then
        webTestClient
                .patch()
                .uri("/api/v1/projects/{projectId}/members/{userId}", PROJECT_ID, MEMBER_ID)
                .header(HttpHeaders.AUTHORIZATION, TOKEN)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(request)
                .exchange()
                .expectStatus()
                .isBadRequest()
                .expectHeader()
                .exists("X-Request-Id")
                .expectBody()
                .jsonPath("$.code")
                .exists()
                .jsonPath("$.message")
                .exists()
                .jsonPath("$.message")
                .isEqualTo("Can't modify last admin: " + MEMBER_ID + " in project: " + PROJECT_ID);

        Mockito.verify(projectClient).changeProjectMemberRole(
                Mockito.eq(PROJECT_ID),
                Mockito.eq(MEMBER_ID),
                Mockito.any(),
                Mockito.any()
        );
    }

    // ========== AUTHENTICATION ==========

    @Test
    @DisplayName("Должен вернуть 401 Unauthorized без Bearer токена")
    void shouldReturn401_whenNoBearerToken() {
        // when & then
        webTestClient.get()
                .uri("/api/v1/projects")
                .exchange()
                .expectStatus().isUnauthorized()
                .expectHeader().exists("X-Request-Id")
                .expectBody()
                .jsonPath("$.code").exists()
                .jsonPath("$.message").exists();

        Mockito.verify(projectClient, Mockito.never()).listMyProjects(Mockito.any());
    }

    @Test
    @DisplayName("Должен вернуть корректный X-Request-Id в ответе")
    void shouldReturnXRequestIdInResponse() {
        // given
        mockAuthenticatedUser();

        var response = new ListMyProjectResponseDto();
        response.setItems(java.util.Collections.emptyList());

        Mockito.when(projectClient.listMyProjects(Mockito.any()))
                .thenReturn(Mono.just(response));

        // when & then
        webTestClient.get()
                .uri("/api/v1/projects")
                .header(HttpHeaders.AUTHORIZATION, TOKEN)
                .exchange()
                .expectStatus().isOk()
                .expectHeader().exists("X-Request-Id")
                .expectHeader().valueMatches("X-Request-Id", ".+");
    }

    // ========== DOWNSTREAM ERRORS ==========

    @Test
    @DisplayName("Должен вернуть 503 Service Unavailable при недоступном downstream")
    void shouldReturn503_whenDownstreamUnavailable() {
        // given
        mockAuthenticatedUser();

        Mockito.when(projectClient.listMyProjects(Mockito.any()))
                .thenReturn(
                        Mono.error(
                                Status.UNAVAILABLE
                                        .withDescription("Service Unavailable")
                                        .asRuntimeException()));

        // when & then
        webTestClient.get()
                .uri("/api/v1/projects")
                .header(HttpHeaders.AUTHORIZATION, TOKEN)
                .exchange()
                .expectStatus().isEqualTo(HttpStatus.SERVICE_UNAVAILABLE)
                .expectHeader().exists("X-Request-Id");
    }

    @Test
    @DisplayName("Должен вернуть 504 Gateway Timeout при превышении deadline")
    void shouldReturn504_whenDeadlineExceeded() {
        // given
        mockAuthenticatedUser();

        Mockito.when(projectClient.listMyProjects(Mockito.any()))
                .thenReturn(
                        Mono.error(
                                Status.DEADLINE_EXCEEDED
                                        .withDescription("Timeout Exceeded")
                                        .asRuntimeException()));

        // when & then
        webTestClient.get()
                .uri("/api/v1/projects")
                .header(HttpHeaders.AUTHORIZATION, TOKEN)
                .exchange()
                .expectStatus().isEqualTo(HttpStatus.GATEWAY_TIMEOUT)
                .expectHeader().exists("X-Request-Id");
    }

    // ========== HELPER METHODS ==========

    private void mockAuthenticatedUser() {
        var accessToken = ValidateAccessTokenResponse.newBuilder()
                .setUserContext(
                        UserContext.newBuilder()
                                .setUserId(USER_ID)
                                .build()
                )
                .build();

        var userContext = GatewayUserContext.builder()
                .userId(USER_ID)
                .email("test@example.com")
                .displayName("Test User")
                .status(GatewayUserStatus.ACTIVE)
                .globalRole(GlobalRole.USER)
                .build();

        Mockito.when(authClient.validateAccessToken(Mockito.anyString(), Mockito.anyString(), Mockito.anyString()))
                .thenReturn(Mono.just(accessToken));

        Mockito.when(contextMapper.mapToGatewayUserContext(Mockito.any(UserContext.class)))
                .thenReturn(userContext);

    }

    @Nested
    @DisplayName("Tests for GET /api/v1/projects/{projectId}/members endpoint")
    class GetProjectMembersEndpointTests {
        private final String getMembersUri = "/api/v1/projects/{projectId}/members";

        private ListProjectMemberDetailsDto responseDto;
        private AvatarDto avatarDto;

        @BeforeEach
        void setUpTestData() {
            avatarDto = new AvatarDto();
            avatarDto.setId(UUID.randomUUID().toString());
            avatarDto.setObjectKey("avatars/john.jpg");
            avatarDto.setFileName("john.jpg");
            avatarDto.setContentType("image/jpeg");
            avatarDto.setSizeBytes(1024L);
            avatarDto.setDownloadUrl("https://storage.example.com/avatars/john.jpg");

            ProjectMemberDetailsDto memberDto = new ProjectMemberDetailsDto();
            memberDto.setUserId(MEMBER_ID);
            memberDto.setRole("MEMBER");
            memberDto.setDisplayName("John Doe");
            memberDto.setEmail("john.doe@example.com");
            memberDto.setAvatar(avatarDto);

            responseDto = new ListProjectMemberDetailsDto();
            responseDto.setMembers(List.of(memberDto));
        }

        @Test
        @DisplayName("Should return 200 OK and project members list when request is valid")
        void getProjectMembers_whenRequestIsValid_thenReturns200AndMembersList() {
            mockAuthenticatedUser();
            Mockito.when(projectClient.getProjectMembers(Mockito.eq(PROJECT_ID), Mockito.any()))
                    .thenReturn(Mono.just(responseDto));

            webTestClient
                    .get()
                    .uri(getMembersUri, PROJECT_ID)
                    .header(HttpHeaders.AUTHORIZATION, TOKEN)
                    .accept(MediaType.APPLICATION_JSON)
                    .exchange()
                    .expectStatus()
                    .isOk()
                    .expectBody(ListProjectMemberDetailsDto.class)
                    .value(
                            actualResponse -> {
                                Assertions.assertThat(actualResponse).isNotNull();
                                Assertions.assertThat(actualResponse.getMembers()).hasSize(1);

                                ProjectMemberDetailsDto actualMember =
                                        actualResponse.getMembers().getFirst();
                                Assertions.assertThat(actualMember.getUserId())
                                        .isEqualTo(MEMBER_ID);
                                Assertions.assertThat(actualMember.getRole()).isEqualTo("MEMBER");
                                Assertions.assertThat(actualMember.getDisplayName())
                                        .isEqualTo("John Doe");
                                Assertions.assertThat(actualMember.getEmail())
                                        .isEqualTo("john.doe@example.com");
                                Assertions.assertThat(actualMember.getAvatar().getId())
                                        .isEqualTo(avatarDto.getId());
                            });

            Mockito.verify(projectClient, Mockito.times(1))
                    .getProjectMembers(Mockito.eq(PROJECT_ID), Mockito.any());
        }

        @Test
        @DisplayName("Should return error status when projectClient throws exception")
        void getProjectMembers_whenClientFails_thenReturnsErrorStatus() {
            mockAuthenticatedUser();
            RuntimeException serviceException =
                    new RuntimeException("Service temporarily unavailable");

            Mockito.when(projectClient.getProjectMembers(Mockito.eq(PROJECT_ID), Mockito.any()))
                    .thenReturn(Mono.error(serviceException));

            webTestClient.get()
                    .uri(getMembersUri, PROJECT_ID)
                    .header(HttpHeaders.AUTHORIZATION, TOKEN)
                    .accept(MediaType.APPLICATION_JSON)
                    .exchange()
                    .expectStatus().is5xxServerError();

            Mockito.verify(projectClient, Mockito.times(1))
                    .getProjectMembers(Mockito.eq(PROJECT_ID), Mockito.any());
        }
    }
    @Nested
    @DisplayName("Tests for GET /api/v1/projects/{projectId}/context endpoint")
    class GetProjectContextEndpointTests {

        private final String contextUri = "/api/v1/projects/{projectId}/context";

        private ProjectContextResponseDto contextResponse;

        @BeforeEach
        void setUpContextData() {
            contextResponse = new ProjectContextResponseDto();

            var project = new ProjectResponseDto();
            project.setId(PROJECT_ID);
            project.setProjectKey(PROJECT_KEY);
            project.setName(PROJECT_NAME);
            project.setCurrentUserRole("ADMIN");
            contextResponse.setProject(project);

            contextResponse.setMembers(List.of());
            contextResponse.setLabels(List.of());
            contextResponse.setWorkflows(List.of());
        }

        @Test
        @DisplayName("Should return 200 OK and project context when request is valid")
        void getProjectContext_whenRequestIsValid_thenReturns200AndContext() {
            mockAuthenticatedUser();

            Mockito.when(projectClient.getProjectContext(Mockito.eq(PROJECT_ID), Mockito.any()))
                    .thenReturn(Mono.just(contextResponse));

            webTestClient
                    .get()
                    .uri(contextUri, PROJECT_ID)
                    .header(HttpHeaders.AUTHORIZATION, TOKEN)
                    .accept(MediaType.APPLICATION_JSON)
                    .exchange()
                    .expectStatus()
                    .isOk()
                    .expectHeader()
                    .exists("X-Request-Id")
                    .expectBody(ProjectContextResponseDto.class)
                    .value(
                            actual -> {
                                Assertions.assertThat(actual).isNotNull();
                                Assertions.assertThat(actual.getProject()).isNotNull();
                                Assertions.assertThat(actual.getProject().getId())
                                        .isEqualTo(PROJECT_ID);
                                Assertions.assertThat(actual.getProject().getCurrentUserRole())
                                        .isEqualTo("ADMIN");
                                Assertions.assertThat(actual.getMembers()).isEmpty();
                                Assertions.assertThat(actual.getLabels()).isEmpty();
                                Assertions.assertThat(actual.getWorkflows()).isEmpty();
                            });

            Mockito.verify(projectClient, Mockito.times(1))
                    .getProjectContext(Mockito.eq(PROJECT_ID), Mockito.any());
        }

        @Test
        @DisplayName("Should return 403 Forbidden when access denied")
        void getProjectContext_whenAccessDenied_thenReturns403() {
            mockAuthenticatedUser();

            Mockito.when(projectClient.getProjectContext(Mockito.eq(PROJECT_ID), Mockito.any()))
                    .thenReturn(Mono.error(new ResponseStatusException(
                            HttpStatus.FORBIDDEN, "You don't have access to this project")));

            webTestClient.get()
                    .uri(contextUri, PROJECT_ID)
                    .header(HttpHeaders.AUTHORIZATION, TOKEN)
                    .accept(MediaType.APPLICATION_JSON)
                    .exchange()
                    .expectStatus().isForbidden()
                    .expectHeader().exists("X-Request-Id")
                    .expectBody()
                    .jsonPath("$.code").exists()
                    .jsonPath("$.message").exists();
        }

        @Test
        @DisplayName("Should return 404 Not Found when project does not exist")
        void getProjectContext_whenProjectNotFound_thenReturns404() {
            mockAuthenticatedUser();

            Mockito.when(projectClient.getProjectContext(Mockito.eq(PROJECT_ID), Mockito.any()))
                    .thenReturn(Mono.error(new ResponseStatusException(
                            HttpStatus.NOT_FOUND, "Project not found")));

            webTestClient.get()
                    .uri(contextUri, PROJECT_ID)
                    .header(HttpHeaders.AUTHORIZATION, TOKEN)
                    .accept(MediaType.APPLICATION_JSON)
                    .exchange()
                    .expectStatus().isNotFound()
                    .expectHeader().exists("X-Request-Id")
                    .expectBody()
                    .jsonPath("$.code").exists()
                    .jsonPath("$.message").exists();
        }

        @Test
        @DisplayName("Should return 401 Unauthorized without Bearer token")
        void getProjectContext_whenNoToken_thenReturns401() {
            webTestClient.get()
                    .uri(contextUri, PROJECT_ID)
                    .accept(MediaType.APPLICATION_JSON)
                    .exchange()
                    .expectStatus().isUnauthorized()
                    .expectHeader().exists("X-Request-Id");

            Mockito.verify(projectClient, Mockito.never())
                    .getProjectContext(Mockito.any(), Mockito.any());
        }

        @Test
        @DisplayName("Should return 400 Bad Request when projectId is not a valid UUID")
        void getProjectContext_whenProjectIdInvalid_thenReturns400() {
            mockAuthenticatedUser();

            webTestClient.get()
                    .uri("/api/v1/projects/not-a-uuid/context")
                    .header(HttpHeaders.AUTHORIZATION, TOKEN)
                    .accept(MediaType.APPLICATION_JSON)
                    .exchange()
                    .expectStatus().isBadRequest();

            Mockito.verify(projectClient, Mockito.never())
                    .getProjectContext(Mockito.any(), Mockito.any());
        }

        @Test
        @DisplayName("Should return 503 Service Unavailable when downstream unavailable")
        void getProjectContext_whenDownstreamUnavailable_thenReturns503() {
            mockAuthenticatedUser();

            Mockito.when(projectClient.getProjectContext(Mockito.eq(PROJECT_ID), Mockito.any()))
                    .thenReturn(
                            Mono.error(
                                    Status.UNAVAILABLE
                                            .withDescription("Service Unavailable")
                                            .asRuntimeException()));

            webTestClient.get()
                    .uri(contextUri, PROJECT_ID)
                    .header(HttpHeaders.AUTHORIZATION, TOKEN)
                    .accept(MediaType.APPLICATION_JSON)
                    .exchange()
                    .expectStatus().isEqualTo(HttpStatus.SERVICE_UNAVAILABLE)
                    .expectHeader().exists("X-Request-Id");
        }
    }

}
