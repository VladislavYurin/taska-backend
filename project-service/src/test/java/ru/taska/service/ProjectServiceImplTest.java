package ru.taska.service;

import static ru.taska.integration.TenantTestContext.withTenant;

import io.grpc.Status;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.ArgumentCaptor;
import org.mockito.ArgumentMatchers;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.Spy;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.dao.OptimisticLockingFailureException;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;
import ru.taska.domain.GlobalRole;
import ru.taska.domain.OutboxEvent;
import ru.taska.domain.Project;
import ru.taska.domain.ProjectMember;
import ru.taska.domain.ProjectRole;
import ru.taska.domain.ProjectSetting;
import ru.taska.domain.dto.ProjectCheckMembershipDto;
import ru.taska.domain.dto.ProjectMemberDetailsDto;
import ru.taska.domain.dto.projectContext.ProjectLabelDto;
import ru.taska.domain.dto.projectContext.ProjectWorkflowDto;
import ru.taska.domain.dto.projectContext.WorkflowDto;
import ru.taska.domain.projection.ProjectInfo;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.mapper.ProjectMapper;
import ru.taska.repository.ProjectMemberRepository;
import ru.taska.repository.ProjectRepository;
import ru.taska.repository.ProjectSettingRepository;
import ru.taska.service.impl.ProjectServiceImpl;
import ru.taska.transport.grpc.client.GrpcIssueServiceClient;
import ru.taska.transport.grpc.client.GrpcWorkFlowServiceClient;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;

import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@ExtendWith(MockitoExtension.class)
class ProjectServiceImplTest {

    @Mock
    private ProjectRepository projectRepository;

    @Mock
    private ProjectMemberRepository projectMemberRepository;

    @Mock
    private ProjectSettingRepository projectSettingRepository;

    @Mock
    private ru.taska.repository.ProjectIssueTypeRepository issueTypeRepository;

    @Mock
    private OutboxEventService outboxEventService;

    @Spy
    private ObjectMapper objectMapper = new ObjectMapper();

    @Mock
    private ProjectMapper projectMapper;

    @Mock
    private GrpcIssueServiceClient issueServiceClient;

    @Mock
    private GrpcWorkFlowServiceClient workflowServiceClient;

    @Mock
    private ProjectMemberService projectMemberService;

    @InjectMocks
    private ProjectServiceImpl projectService;

    private final String requestId = "req-123";
    private final String nodeId = "node-1";
    private final String projectKey = "PROJ";
    private final String projectName = "New Project";
    private final UUID userId = UUID.randomUUID();
    private final UUID projectId = UUID.randomUUID();
    private final UUID actorUserId = UUID.randomUUID();

    private Project mockProject;
    private ProjectCheckMembershipDto projectCheckMembershipDto;

    @BeforeEach
    void setUp() {
        Mockito.lenient().when(issueTypeRepository.seedDefaults(Mockito.any())).thenReturn(Mono.empty());
        mockProject = Project.builder()
                .id(projectId)
                .projectKey(projectKey)
                .name(projectName)
                .createdBy(userId)
                .build();

        projectCheckMembershipDto = ProjectCheckMembershipDto.builder()
                .project_id(projectId)
                .project_key(projectKey)
                .role(ProjectRole.ADMIN)
                .name(projectName)
                .created_by(userId)
                .user_id(actorUserId)
                .build();
    }

    @Test
    void creationRequiresCompanyBeforeLookingUpEvenAnOccupiedKey() {
        var create = projectService.createProject(requestId, nodeId, projectKey, projectName, userId,
                Optional.empty(), Optional.empty());
        assertTenantRequired(create);
        for (String tenant : List.of("", "   ", "invalid")) {
            var verified = Mockito.mock(ru.taska.security.tenant.VerifiedTenantContext.class);
            Mockito.when(verified.tenantId()).thenReturn(tenant);
            assertTenantRequired(create.contextWrite(context ->
                    context.put(ru.taska.security.tenant.VerifiedTenantContext.class, verified)));
        }
        Mockito.verifyNoInteractions(projectRepository, projectMemberRepository, projectSettingRepository,
                issueTypeRepository, outboxEventService);
    }

    @Test
    void classicAdminCanReadUnchangedPatchButCannotSaveAnEdit() {
        var member = ProjectMember.builder().role(ProjectRole.ADMIN).build();
        Mockito.when(projectRepository.findByIdForUpdate(projectId)).thenReturn(Mono.just(mockProject));
        Mockito.when(projectMemberRepository.findByUserIdAndProjectIdForShare(actorUserId, projectId))
                .thenReturn(Mono.just(member));
        StepVerifier.create(projectService.updateProject(requestId, nodeId, projectId, actorUserId,
                Optional.of(projectName), Optional.empty(), false, Optional.empty(), false))
                .expectNextMatches(value -> value.project() == mockProject).verifyComplete();
        assertTenantRequired(projectService.updateProject(requestId, nodeId, projectId, actorUserId,
                Optional.of("Changed"), Optional.empty(), false, Optional.empty(), false));
        Mockito.verify(projectRepository, Mockito.never()).save(ArgumentMatchers.any());
        Mockito.verifyNoInteractions(outboxEventService);
    }

    private static void assertTenantRequired(Mono<?> command) {
        StepVerifier.create(command).expectErrorSatisfies(error -> {
            var failure = Assertions.assertInstanceOf(DomainException.class, error);
            Assertions.assertEquals(DomainStatus.FAILED_PRECONDITION, failure.getStatus());
            Assertions.assertEquals("TENANT_REQUIRED", failure.getDetails().get("code"));
        }).verify();
    }

    @Test
    void createProject_Success() {
        Mockito.when(projectRepository.findByProjectKey(projectKey)).thenReturn(Mono.empty());
        Mockito.when(issueTypeRepository.seedDefaults(projectId)).thenReturn(Mono.empty());
        Mockito.when(projectRepository.save(ArgumentMatchers.any(Project.class))).thenReturn(Mono.just(mockProject));

        Mockito.when(projectMemberRepository.save(ArgumentMatchers.any(ProjectMember.class)))
                .thenReturn(Mono.just(new ProjectMember()));
        Mockito.when(projectSettingRepository.insertSetting(
                        ArgumentMatchers.eq(projectId),
                        ArgumentMatchers.anyString(),
                        ArgumentMatchers.any(Instant.class),
                        ArgumentMatchers.eq(userId)))
                .thenReturn(Mono.empty());
        Mockito.when(outboxEventService.saveProjectCreated(
                        ArgumentMatchers.eq(requestId), ArgumentMatchers.eq(nodeId), ArgumentMatchers.any(Project.class)))
                .thenReturn(Mono.just(new OutboxEvent()));

        StepVerifier.create(withTenant(projectService.createProject(requestId, nodeId, projectKey, projectName, userId, Optional.empty(), Optional.empty())))
                .expectNext(mockProject)
                .verifyComplete();

        Mockito.verify(projectSettingRepository).insertSetting(
                ArgumentMatchers.eq(projectId),
                ArgumentMatchers.contains("allowedIssueTypes"),
                ArgumentMatchers.any(Instant.class),
                ArgumentMatchers.eq(userId));

        Mockito.verify(issueTypeRepository).seedDefaults(projectId);
        Mockito.verify(projectSettingRepository, Mockito.never()).save(ArgumentMatchers.any());
    }

    @Test
    void createProject_Success_BlankDescriptionNormalizedToNull() {
        Mockito.when(projectRepository.findByProjectKey(projectKey)).thenReturn(Mono.empty());
        Mockito.when(projectRepository.save(ArgumentMatchers.any(Project.class))).thenReturn(Mono.just(mockProject));

        Mockito.when(projectMemberRepository.save(ArgumentMatchers.any(ProjectMember.class)))
                .thenReturn(Mono.just(new ProjectMember()));
        Mockito.when(projectSettingRepository.insertSetting(
                        ArgumentMatchers.eq(projectId),
                        ArgumentMatchers.anyString(),
                        ArgumentMatchers.any(Instant.class),
                        ArgumentMatchers.eq(userId)))
                .thenReturn(Mono.empty());
        Mockito.when(outboxEventService.saveProjectCreated(
                        ArgumentMatchers.eq(requestId), ArgumentMatchers.eq(nodeId), ArgumentMatchers.any(Project.class)))
                .thenReturn(Mono.just(new OutboxEvent()));

        StepVerifier.create(withTenant(projectService.createProject(requestId, nodeId, projectKey, projectName, userId,
                        Optional.of(""), Optional.empty())))
                .expectNext(mockProject)
                .verifyComplete();

        ArgumentCaptor<Project> savedProject = ArgumentCaptor.forClass(Project.class);
        Mockito.verify(projectRepository).save(savedProject.capture());
        Assertions.assertNull(savedProject.getValue().getDescription());
    }

    @Test
    void createProject_ThrowsAlreadyExistsException_WhenProjectExists() {
        Mockito.when(projectRepository.findByProjectKey(projectKey)).thenReturn(Mono.just(mockProject));

        StepVerifier.create(withTenant(projectService.createProject(requestId, nodeId, projectKey, projectName, userId, Optional.empty(), Optional.empty())))
                .expectErrorSatisfies(throwable -> {
                    Assertions.assertTrue(throwable instanceof DomainException);
                    DomainException exception = (DomainException) throwable;
                    Assertions.assertEquals(DomainStatus.ALREADY_EXISTS, exception.getStatus());
                    Assertions.assertEquals("Project with key " + projectKey + " already exists", exception.getMessage());
                })
                .verify();

        Mockito.verify(projectRepository).findByProjectKey(projectKey);
        Mockito.verify(projectRepository, Mockito.never()).save(ArgumentMatchers.any(Project.class));
        Mockito.verify(projectMemberRepository, Mockito.never()).save(ArgumentMatchers.any(ProjectMember.class));
        Mockito.verify(projectSettingRepository, Mockito.never()).save(ArgumentMatchers.any(ProjectSetting.class));
    }

    @Test
    void getProject_Success() {
        ProjectCheckMembershipDto dto = ProjectCheckMembershipDto.builder()
                .project_id(projectId)
                .project_key(projectKey)
                .name(projectName)
                .created_by(userId)
                .created_at(null)
                .updated_at(null)
                .archived_at(null)
                .user_id(actorUserId)
                .role(ProjectRole.ADMIN)
                .build();

        Mockito.when(projectRepository.findProjectMemberShipDtoByProjectIdAndUserId(projectId, actorUserId))
                .thenReturn(Mono.just(dto)
                );

        StepVerifier.create(projectService.getProject(requestId, nodeId, projectId, actorUserId))
                .expectNext(projectCheckMembershipDto)
                .verifyComplete();

        Mockito.verify(projectRepository).findProjectMemberShipDtoByProjectIdAndUserId(projectId, actorUserId);
    }

    @Test
    void getProject_ThrowsNotFoundException_WhenProjectDoesNotExist() {
        Mockito.when(projectRepository.findProjectMemberShipDtoByProjectIdAndUserId(projectId, actorUserId)).thenReturn(Mono.empty());

        StepVerifier.create(projectService.getProject(requestId, nodeId, projectId, actorUserId))
                .expectErrorSatisfies(throwable -> {
                    Assertions.assertTrue(throwable instanceof DomainException);
                    DomainException exception = (DomainException) throwable;
                    Assertions.assertEquals(DomainStatus.NOT_FOUND, exception.getStatus());
                    Assertions.assertEquals("Project not found", exception.getMessage());
                })
                .verify();

        Mockito.verify(projectRepository).findProjectMemberShipDtoByProjectIdAndUserId(projectId, actorUserId);
        Mockito.verify(projectMapper, Mockito.never()).toProject(ArgumentMatchers.any());
    }

    @Test
    void getProject_ThrowsPermissionDenied_WhenUserIsNotMember() {
        ProjectCheckMembershipDto dto = ProjectCheckMembershipDto.builder()
                .project_id(projectId)
                .project_key(projectKey)
                .name(projectName)
                .created_by(userId)
                .created_at(null)
                .updated_at(null)
                .archived_at(null)
                .user_id(null)
                .build();

        Mockito.when(projectRepository.findProjectMemberShipDtoByProjectIdAndUserId(projectId, actorUserId)).thenReturn(Mono.just(dto));

        StepVerifier.create(projectService.getProject(requestId, nodeId, projectId, actorUserId))
                .expectErrorSatisfies(throwable -> {
                    Assertions.assertTrue(throwable instanceof DomainException);
                    DomainException exception = (DomainException) throwable;
                    Assertions.assertEquals(DomainStatus.PERMISSION_DENIED, exception.getStatus());
                    Assertions.assertEquals("You don't have access to this project", exception.getMessage());
                })
                .verify();

        Mockito.verify(projectRepository).findProjectMemberShipDtoByProjectIdAndUserId(projectId, actorUserId);
        Mockito.verify(projectMapper, Mockito.never()).toProject(ArgumentMatchers.any());
    }

    @Test
    void listMyProjects_Success() {

        Mockito.when(projectRepository.findAllByMemberUserId(userId))
                .thenReturn(Flux.just(projectCheckMembershipDto, projectCheckMembershipDto));

        StepVerifier.create(projectService.listMyProjects(requestId, nodeId, userId))
                .expectNext(projectCheckMembershipDto)
                .expectNext(projectCheckMembershipDto)
                .verifyComplete();

        Mockito.verify(projectRepository).findAllByMemberUserId(userId);
    }

    @Test
    void listMyProjects_Success_EmptyList() {
        Mockito.when(projectRepository.findAllByMemberUserId(userId)).thenReturn(Flux.empty());

        StepVerifier.create(projectService.listMyProjects(requestId, nodeId, userId))
                .expectNextCount(0)
                .verifyComplete();

        Mockito.verify(projectRepository).findAllByMemberUserId(userId);
    }

    @Test
    void getProjectKeyByIdInternal_Success() {
        String expectedProjectKey = "TEST";
        Mockito.when(projectRepository.findProjectKeyById(projectId))
                .thenReturn(Mono.just(expectedProjectKey));

        StepVerifier.create(projectService.getProjectKeyByIdInternal(projectId))
                .expectNext(expectedProjectKey)
                .verifyComplete();

        Mockito.verify(projectRepository).findProjectKeyById(projectId);
    }

    @Test
    void updateProject_ThrowsAbortedException_WhenConcurrentlyModified() {
        ProjectMember adminMember = ProjectMember.builder()
                .projectId(projectId)
                .userId(actorUserId)
                .role(ProjectRole.ADMIN)
                .build();

        Mockito.when(projectRepository.findByIdForUpdate(projectId)).thenReturn(Mono.just(mockProject));
        Mockito.when(projectMemberRepository.findByUserIdAndProjectIdForShare(actorUserId, projectId)).thenReturn(Mono.just(adminMember));
        Mockito.when(projectRepository.save(ArgumentMatchers.any(Project.class)))
                .thenReturn(Mono.error(new OptimisticLockingFailureException("Project was concurrently modified")));

        StepVerifier.create(withTenant(projectService.updateProject(requestId, nodeId, projectId, actorUserId,
                        Optional.of("New name"), Optional.empty(), false, Optional.empty(), false)))
                .expectErrorSatisfies(throwable -> {
                    Assertions.assertInstanceOf(DomainException.class, throwable);
                    DomainException exception = (DomainException) throwable;
                    Assertions.assertEquals(DomainStatus.ABORTED, exception.getStatus());
                })
                .verify();

        Mockito.verify(outboxEventService, Mockito.never())
                .saveProjectUpdated(ArgumentMatchers.any(), ArgumentMatchers.any(), ArgumentMatchers.any(), ArgumentMatchers.any());
    }

    @Test
    void updateProject_Success_BlankDescriptionNormalizedToNull() {
        Project projectWithDescription = mockProject.toBuilder().description("Initial description").build();
        ProjectMember adminMember = ProjectMember.builder()
                .projectId(projectId)
                .userId(actorUserId)
                .role(ProjectRole.ADMIN)
                .build();

        Mockito.when(projectRepository.findByIdForUpdate(projectId)).thenReturn(Mono.just(projectWithDescription));
        Mockito.when(projectMemberRepository.findByUserIdAndProjectIdForShare(actorUserId, projectId)).thenReturn(Mono.just(adminMember));
        Mockito.when(projectRepository.save(ArgumentMatchers.any(Project.class)))
                .thenAnswer(invocation -> Mono.just(invocation.getArgument(0)));
        Mockito.when(outboxEventService.saveProjectUpdated(
                        ArgumentMatchers.any(), ArgumentMatchers.any(), ArgumentMatchers.any(), ArgumentMatchers.any()))
                .thenReturn(Mono.just(new OutboxEvent()));

        StepVerifier.create(withTenant(projectService.updateProject(requestId, nodeId, projectId, actorUserId,
                        Optional.empty(), Optional.of(""), false, Optional.empty(), false)))
                .assertNext(updated -> Assertions.assertNull(updated.project().getDescription()))
                .verifyComplete();

        ArgumentCaptor<Project> savedProject = ArgumentCaptor.forClass(Project.class);
        Mockito.verify(projectRepository).save(savedProject.capture());
        Assertions.assertNull(savedProject.getValue().getDescription());
    }

    @Test
    void updateProject_Success_ReturnsActorRole() {
        ProjectMember adminMember = ProjectMember.builder()
                .projectId(projectId)
                .userId(actorUserId)
                .role(ProjectRole.ADMIN)
                .build();

        Mockito.when(projectRepository.findByIdForUpdate(projectId)).thenReturn(Mono.just(mockProject));
        Mockito.when(projectMemberRepository.findByUserIdAndProjectIdForShare(actorUserId, projectId)).thenReturn(Mono.just(adminMember));
        Mockito.when(projectRepository.save(ArgumentMatchers.any(Project.class)))
                .thenAnswer(invocation -> Mono.just(invocation.getArgument(0)));
        Mockito.when(outboxEventService.saveProjectUpdated(
                        ArgumentMatchers.any(), ArgumentMatchers.any(), ArgumentMatchers.any(), ArgumentMatchers.any()))
                .thenReturn(Mono.just(new OutboxEvent()));

        StepVerifier.create(withTenant(projectService.updateProject(requestId, nodeId, projectId, actorUserId,
                        Optional.of("New name"), Optional.empty(), false, Optional.empty(), false)))
                .assertNext(updated -> {
                    Assertions.assertEquals(ProjectRole.ADMIN, updated.actorRole());
                    Assertions.assertEquals("New name", updated.project().getName());
                })
                .verifyComplete();
    }

    @Test
    void getProjectKeyByIdInternal_ThrowsNotFoundException_WhenProjectDoesNotExist() {
        Mockito.when(projectRepository.findProjectKeyById(projectId))
                .thenReturn(Mono.empty());

        StepVerifier.create(projectService.getProjectKeyByIdInternal(projectId))
                .expectErrorSatisfies(throwable -> {
                    Assertions.assertInstanceOf(DomainException.class, throwable);
                    DomainException exception = (DomainException) throwable;
                    Assertions.assertEquals(DomainStatus.NOT_FOUND, exception.getStatus());
                    Assertions.assertEquals("Project not found", exception.getMessage());
                })
                .verify();

        Mockito.verify(projectRepository).findProjectKeyById(projectId);
    }

    @Test
    void getProjectInfoByIds_ReturnsEmptyMap_WhenProjectsDoNotExistInDb() {
        // Arrange
        UUID projectId1 = UUID.randomUUID();
        UUID projectId2 = UUID.randomUUID();
        List<UUID> projectIds = List.of(projectId1, projectId2);

        Mockito.when(projectRepository.findProjectInfoByIds(Mockito.anyCollection()))
                .thenReturn(Flux.empty());

        // Act & Assert
        StepVerifier.create(projectService.getProjectInfoByIds(projectIds))
                .assertNext(resultMap -> {
                    Assertions.assertNotNull(resultMap);
                    Assertions.assertTrue(resultMap.isEmpty());
                })
                .verifyComplete();

        Mockito.verify(projectRepository).findProjectInfoByIds(Mockito.argThat(ids ->
                ids.containsAll(projectIds) && ids.size() == projectIds.size()
        ));
    }

    @Test
    void getProjectInfoByIds_ReturnsMapWithFoundProjects_WhenSomeProjectsExist() {
        // Arrange
        UUID projectId1 = UUID.randomUUID();
        UUID projectId2 = UUID.randomUUID();
        List<UUID> projectIds = List.of(projectId1, projectId2);

        ProjectInfo projectInfo1 = new ProjectInfo(projectId1, "PRJ1", "Project 1");

        Mockito.when(projectRepository.findProjectInfoByIds(Mockito.anyCollection()))
                .thenReturn(Flux.just(projectInfo1));

        // Act & Assert
        StepVerifier.create(projectService.getProjectInfoByIds(projectIds))
                .assertNext(resultMap -> {
                    Assertions.assertNotNull(resultMap);
                    Assertions.assertEquals(1, resultMap.size());
                    Assertions.assertTrue(resultMap.containsKey(projectId1));
                    Assertions.assertFalse(resultMap.containsKey(projectId2));

                    ProjectInfo actualInfo = resultMap.get(projectId1);
                    Assertions.assertEquals("PRJ1", actualInfo.key());
                    Assertions.assertEquals("Project 1", actualInfo.name());
                })
                .verifyComplete();

        Mockito.verify(projectRepository).findProjectInfoByIds(Mockito.anyCollection());
    }

    @Test
    void getProjectInfoByIds_ReturnsEmptyMap_WithoutCallingRepository_WhenInputIsEmptyOrNull() {
        // Act & Assert для null и пустого списка
        StepVerifier.create(projectService.getProjectInfoByIds(Collections.emptyList()))
                .assertNext(resultMap -> Assertions.assertTrue(resultMap.isEmpty()))
                .verifyComplete();

        StepVerifier.create(projectService.getProjectInfoByIds(null))
                .assertNext(resultMap -> Assertions.assertTrue(resultMap.isEmpty()))
                .verifyComplete();

        Mockito.verifyNoInteractions(projectRepository);
    }

    @Nested
    @DisplayName("getProjectContext")
    class GetProjectContextTests {

        private ProjectMemberDetailsDto memberDetails;
        private ProjectLabelDto label;
        private ProjectWorkflowDto workflow;
        private ProjectCheckMembershipDto memberProjectDto;
        private ProjectCheckMembershipDto nonMemberProjectDto;

        @BeforeEach
        void setUpContextData() {
            memberDetails = ProjectMemberDetailsDto.builder()
                    .userId(actorUserId)
                    .role(ProjectRole.ADMIN)
                    .displayName("Test User")
                    .email("test@example.com")
                    .avatar(null)
                    .addedAt(Instant.now())
                    .build();

            label = ProjectLabelDto.builder()
                    .id(UUID.randomUUID())
                    .name("backend")
                    .color("#3B82F6")
                    .build();

            workflow = new ProjectWorkflowDto(
                    "TASK",
                    WorkflowDto.builder()
                            .id(UUID.randomUUID().toString())
                            .name("Default")
                            .version(1)
                            .statuses(List.of())
                            .transitions(List.of())
                            .build());

            memberProjectDto = ProjectCheckMembershipDto.builder()
                    .project_id(projectId).project_key(projectKey).name(projectName)
                    .created_by(userId).user_id(actorUserId).role(ProjectRole.ADMIN).build();

            // Не участник проекта (в т.ч. GLOBAL_ADMIN без членства): user_id == null, role == null
            nonMemberProjectDto = ProjectCheckMembershipDto.builder()
                    .project_id(projectId).project_key(projectKey).name(projectName)
                    .created_by(userId).user_id(null).role(null).build();
        }

        @Test
        void asMember_returnsFullContext() {
            Mockito.when(projectRepository.findProjectMemberShipDtoByProjectIdAndUserId(projectId, actorUserId))
                    .thenReturn(Mono.just(memberProjectDto));

            Mockito.when(projectMemberService.getProjectMembers(requestId, nodeId, projectId, actorUserId))
                    .thenReturn(Flux.just(memberDetails));

            Mockito.when(issueServiceClient.listProjectLabels(projectId, actorUserId, requestId, nodeId))
                    .thenReturn(Mono.just(List.of(label)));

            // Registry drives workflow selection and type metadata.
            mockWorkflowLoad();
            Mockito.when(issueTypeRepository.list(projectId)).thenReturn(Flux.just(
                    new ru.taska.domain.ProjectIssueType(projectId, "TASK", "Task", "blue", null, "square", 10, null, null),
                    new ru.taska.domain.ProjectIssueType(projectId, "REQUEST", "Request", "teal", "headset", "square", 20, null, null)));
            Mockito.when(workflowServiceClient.getWorkflowForProject(projectId, "REQUEST", actorUserId, requestId, nodeId))
                    .thenReturn(Mono.just(new ProjectWorkflowDto("REQUEST", workflow.workflow())));

            StepVerifier.create(projectService.getProjectContext(
                            requestId, nodeId, projectId, actorUserId, GlobalRole.USER))
                    .assertNext(ctx -> {
                        Assertions.assertEquals(memberProjectDto, ctx.project());
                        Assertions.assertEquals(1, ctx.members().size());
                        Assertions.assertEquals(1, ctx.labels().size());
                        Assertions.assertEquals(2, ctx.workflows().size());
                        Assertions.assertTrue(ctx.workflows().stream().anyMatch(w -> w.issueType().equals("REQUEST")));
                        Assertions.assertEquals("TASK", ctx.issueTypes().getFirst().code());
                    })
                    .verifyComplete();
        }

        @ParameterizedTest
        @EnumSource(GlobalRole.class)
        @DisplayName("не участник проекта → PERMISSION_DENIED независимо от глобальной роли, источники не опрашиваются")
        void asNonMember_returnsPermissionDenied(GlobalRole globalRole) {
            Mockito.when(projectRepository.findProjectMemberShipDtoByProjectIdAndUserId(projectId, actorUserId))
                    .thenReturn(Mono.just(nonMemberProjectDto));

            StepVerifier.create(projectService.getProjectContext(
                            requestId, nodeId, projectId, actorUserId, globalRole))
                    .expectErrorSatisfies(throwable -> {
                        DomainException e = (DomainException) throwable;
                        Assertions.assertEquals(DomainStatus.PERMISSION_DENIED, e.getStatus());
                    })
                    .verify();

            // Никаких вызовов в members/labels/workflows не было
            Mockito.verifyNoInteractions(projectMemberService);
            Mockito.verifyNoInteractions(issueServiceClient);
            Mockito.verifyNoInteractions(workflowServiceClient);
        }

        @Test
        @DisplayName("участник потерял доступ во время запроса: отказ members не маскируется пустым списком")
        void asMember_permissionDeniedInMembers_propagates() {
            Mockito.when(projectRepository.findProjectMemberShipDtoByProjectIdAndUserId(projectId, actorUserId))
                    .thenReturn(Mono.just(memberProjectDto));
            Mockito.when(projectMemberService.getProjectMembers(requestId, nodeId, projectId, actorUserId))
                    .thenReturn(Flux.error(new DomainException(
                            DomainStatus.PERMISSION_DENIED, "User has no access to project")));
            Mockito.when(issueServiceClient.listProjectLabels(projectId, actorUserId, requestId, nodeId))
                    .thenReturn(Mono.just(List.of(label)));
            mockWorkflowLoad();

            StepVerifier.create(projectService.getProjectContext(
                            requestId, nodeId, projectId, actorUserId, GlobalRole.USER))
                    .expectErrorSatisfies(throwable -> {
                        DomainException e = (DomainException) throwable;
                        Assertions.assertEquals(DomainStatus.PERMISSION_DENIED, e.getStatus());
                    })
                    .verify();
        }

        @Test
        @DisplayName("UNAVAILABLE в members не гасится, контекст падает")
        void asMember_unavailableInMembers_propagates() {
            Mockito.when(projectRepository.findProjectMemberShipDtoByProjectIdAndUserId(projectId, actorUserId))
                    .thenReturn(Mono.just(memberProjectDto));
            Mockito.when(projectMemberService.getProjectMembers(requestId, nodeId, projectId, actorUserId))
                    .thenReturn(Flux.error(new DomainException(
                            DomainStatus.UNAVAILABLE, "DB unavailable")));
            Mockito.when(issueServiceClient.listProjectLabels(projectId, actorUserId, requestId, nodeId))
                    .thenReturn(Mono.just(List.of()));
            mockWorkflowLoad();

            StepVerifier.create(projectService.getProjectContext(
                            requestId, nodeId, projectId, actorUserId, GlobalRole.USER))
                    .expectErrorSatisfies(throwable -> {
                        DomainException e = (DomainException) throwable;
                        Assertions.assertEquals(DomainStatus.UNAVAILABLE, e.getStatus());
                    })
                    .verify();
        }

        @ParameterizedTest
        @EnumSource(value = Status.Code.class, names = {
                "PERMISSION_DENIED", "UNAVAILABLE", "DEADLINE_EXCEEDED", "NOT_FOUND", "INTERNAL"
        })
        @DisplayName("Ошибки gRPC от issue-service (labels) пробрасываются из контекста")
        void asMember_labelsGrpcFailurePropagates(Status.Code code) {
            Mockito.when(projectRepository.findProjectMemberShipDtoByProjectIdAndUserId(projectId, actorUserId))
                    .thenReturn(Mono.just(memberProjectDto));
            Mockito.when(projectMemberService.getProjectMembers(requestId, nodeId, projectId, actorUserId))
                    .thenReturn(Flux.just(memberDetails));
            var failure = Status.fromCode(code).withDescription("upstream failure").asRuntimeException();
            Mockito.when(issueServiceClient.listProjectLabels(projectId, actorUserId, requestId, nodeId))
                    .thenReturn(Mono.error(failure));
            mockWorkflowLoad();

            StepVerifier.create(projectService.getProjectContext(
                            requestId, nodeId, projectId, actorUserId, GlobalRole.USER))
                    .expectErrorSatisfies(error -> Assertions.assertSame(failure, error))
                    .verify();
        }

        @Test
        @DisplayName("NOT_FOUND workflow одного типа -> успешный контекст без этого типа")
        void asMember_oneWorkflowFails_otherTypeStillReturned() {
            Mockito.when(projectRepository.findProjectMemberShipDtoByProjectIdAndUserId(projectId, actorUserId))
                    .thenReturn(Mono.just(memberProjectDto));

            Mockito.when(projectMemberService.getProjectMembers(requestId, nodeId, projectId, actorUserId))
                    .thenReturn(Flux.just(memberDetails));

            Mockito.when(issueServiceClient.listProjectLabels(projectId, actorUserId, requestId, nodeId))
                    .thenReturn(Mono.just(List.of(label)));

            Mockito.when(issueTypeRepository.list(projectId)).thenReturn(Flux.just(
                    new ru.taska.domain.ProjectIssueType(projectId, "TASK", "Task", "blue", null, "square", 10, null, null),
                    new ru.taska.domain.ProjectIssueType(projectId, "REQUEST", "request", "blue", null, "square", 10, null, null)
            ));
            Mockito.lenient().when(workflowServiceClient.getWorkflowForProject(
                            ArgumentMatchers.eq(projectId),
                            ArgumentMatchers.eq("REQUEST"),
                            ArgumentMatchers.eq(actorUserId),
                            ArgumentMatchers.eq(requestId),
                            ArgumentMatchers.eq(nodeId)))
                    .thenReturn(Mono.just(new ProjectWorkflowDto("REQUEST", workflow.workflow())));

            var failure = Status.NOT_FOUND
                    .withDescription("workflow not found")
                    .asRuntimeException();
            Mockito.lenient().when(workflowServiceClient.getWorkflowForProject(
                            ArgumentMatchers.eq(projectId),
                            ArgumentMatchers.eq("TASK"),
                            ArgumentMatchers.eq(actorUserId),
                            ArgumentMatchers.eq(requestId),
                            ArgumentMatchers.eq(nodeId)))
                    .thenReturn(Mono.error(failure));

            StepVerifier.create(projectService.getProjectContext(
                            requestId, nodeId, projectId, actorUserId, GlobalRole.USER))
                    .assertNext(ctx -> {
                        Assertions.assertEquals(1, ctx.workflows().size());
                        Assertions.assertEquals("REQUEST", ctx.workflows().getFirst().issueType());
                        Assertions.assertEquals(2, ctx.issueTypes().size());
                    })
                    .verifyComplete();
        }

        @ParameterizedTest
        @EnumSource(value = Status.Code.class, names = {
                "PERMISSION_DENIED", "UNAVAILABLE", "DEADLINE_EXCEEDED", "INTERNAL", "FAILED_PRECONDITION"
        })
        @DisplayName("отказ чтения workflow одного типа возвращается вместо неполного контекста")
        void asMember_workflowGrpcFailureRejectsContext(Status.Code code) {
            Mockito.when(projectRepository.findProjectMemberShipDtoByProjectIdAndUserId(projectId, actorUserId))
                    .thenReturn(Mono.just(memberProjectDto));
            Mockito.when(projectMemberService.getProjectMembers(requestId, nodeId, projectId, actorUserId))
                    .thenReturn(Flux.just(memberDetails));
            Mockito.when(issueServiceClient.listProjectLabels(projectId, actorUserId, requestId, nodeId))
                    .thenReturn(Mono.just(List.of(label)));
            Mockito.when(issueTypeRepository.list(projectId)).thenReturn(Flux.just(
                    new ru.taska.domain.ProjectIssueType(projectId, "TASK", "Task", "blue", null, "square", 10, null, null),
                    new ru.taska.domain.ProjectIssueType(projectId, "REQUEST", "request", "blue", null, "square", 10, null, null)
            ));
            Mockito.lenient().when(workflowServiceClient.getWorkflowForProject(
                            ArgumentMatchers.eq(projectId),
                            ArgumentMatchers.eq("REQUEST"),
                            ArgumentMatchers.eq(actorUserId),
                            ArgumentMatchers.eq(requestId),
                            ArgumentMatchers.eq(nodeId)))
                    .thenReturn(Mono.just(new ProjectWorkflowDto("REQUEST", workflow.workflow())));

            var failure = Status.fromCode(code)
                    .withDescription("workflow failure")
                    .asRuntimeException();
            Mockito.lenient().when(workflowServiceClient.getWorkflowForProject(
                            ArgumentMatchers.eq(projectId),
                            ArgumentMatchers.eq("TASK"),
                            ArgumentMatchers.eq(actorUserId),
                            ArgumentMatchers.eq(requestId),
                            ArgumentMatchers.eq(nodeId)))
                    .thenReturn(Mono.error(failure));

            StepVerifier.create(projectService.getProjectContext(
                            requestId, nodeId, projectId, actorUserId, GlobalRole.USER))
                    .expectErrorSatisfies(error -> Assertions.assertSame(failure, error))
                    .verify();
            Mockito.verify(projectRepository, Mockito.never()).save(ArgumentMatchers.any());
            Mockito.verify(projectMemberRepository, Mockito.never()).save(ArgumentMatchers.any());
            Mockito.verify(projectSettingRepository, Mockito.never()).save(ArgumentMatchers.any());
            Mockito.verifyNoInteractions(outboxEventService);
        }

        @ParameterizedTest
        @EnumSource(value = Status.Code.class, names = {"NOT_FOUND", "UNAVAILABLE", "DEADLINE_EXCEEDED"})
        @DisplayName("только NOT_FOUND всех workflow допускает пустой список в контексте")
        void asMember_allWorkflowsFail_onlyNotFoundReturnsContext(Status.Code code) {
            Mockito.when(projectRepository.findProjectMemberShipDtoByProjectIdAndUserId(projectId, actorUserId))
                    .thenReturn(Mono.just(memberProjectDto));
            Mockito.when(projectMemberService.getProjectMembers(requestId, nodeId, projectId, actorUserId))
                    .thenReturn(Flux.just(memberDetails));
            Mockito.when(issueServiceClient.listProjectLabels(projectId, actorUserId, requestId, nodeId))
                    .thenReturn(Mono.just(List.of(label)));
            Mockito.when(issueTypeRepository.list(projectId)).thenReturn(Flux.just(
                    new ru.taska.domain.ProjectIssueType(projectId, "TASK", "Task", "blue", null, "square", 10, null, null),
                    new ru.taska.domain.ProjectIssueType(projectId, "REQUEST", "request", "blue", null, "square", 10, null, null)
            ));

            var failure = Status.fromCode(code)
                    .withDescription("workflow not found")
                    .asRuntimeException();
            Mockito.lenient().when(workflowServiceClient.getWorkflowForProject(
                            ArgumentMatchers.eq(projectId),
                            ArgumentMatchers.anyString(),
                            ArgumentMatchers.eq(actorUserId),
                            ArgumentMatchers.eq(requestId),
                            ArgumentMatchers.eq(nodeId)))
                    .thenReturn(Mono.error(failure));

            var result = StepVerifier.create(projectService.getProjectContext(
                    requestId, nodeId, projectId, actorUserId, GlobalRole.USER));
            if (code == Status.Code.NOT_FOUND) {
                result.assertNext(ctx -> {
                            Assertions.assertTrue(ctx.workflows().isEmpty());
                            Assertions.assertEquals(2, ctx.issueTypes().size());
                            Assertions.assertEquals(1, ctx.members().size());
                            Assertions.assertEquals(1, ctx.labels().size());
                        })
                        .verifyComplete();
            } else {
                result.expectErrorSatisfies(error -> Assertions.assertSame(failure, error)).verify();
            }
            Mockito.verify(projectRepository, Mockito.never()).save(ArgumentMatchers.any());
            Mockito.verify(projectMemberRepository, Mockito.never()).save(ArgumentMatchers.any());
            Mockito.verify(projectSettingRepository, Mockito.never()).save(ArgumentMatchers.any());
            Mockito.verifyNoInteractions(outboxEventService);
        }

        @Test
        @DisplayName("проект не найден → NOT_FOUND, независимо от роли")
        void projectNotFound_returnsNotFound() {
            Mockito.when(projectRepository.findProjectMemberShipDtoByProjectIdAndUserId(projectId, actorUserId))
                    .thenReturn(Mono.empty());

            StepVerifier.create(projectService.getProjectContext(
                            requestId, nodeId, projectId, actorUserId, GlobalRole.GLOBAL_ADMIN))
                    .expectErrorSatisfies(throwable -> {
                        DomainException e = (DomainException) throwable;
                        Assertions.assertEquals(DomainStatus.NOT_FOUND, e.getStatus());
                    })
                    .verify();
        }

        private void mockWorkflowLoad() {
            Mockito.when(issueTypeRepository.list(projectId)).thenReturn(Flux.just(
                    new ru.taska.domain.ProjectIssueType(projectId, "TASK", "Task", "blue", null, "square", 10, null, null)));

            Mockito.lenient().when(workflowServiceClient.getWorkflowForProject(
                            ArgumentMatchers.eq(projectId),
                            ArgumentMatchers.anyString(),
                            ArgumentMatchers.eq(actorUserId),
                            ArgumentMatchers.eq(requestId),
                            ArgumentMatchers.eq(nodeId)))
                    .thenReturn(Mono.just(workflow));
        }
    }
}
