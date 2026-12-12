package ru.taska.integration;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import io.grpc.ManagedChannelBuilder;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import mapper.GrpcErrorDetails;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.grpc.test.autoconfigure.LocalGrpcPort;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;
import ru.taska.api.common.v1.Header;
import ru.taska.api.issue.attachment.v1.*;
import ru.taska.api.issue.v1.*;
import ru.taska.api.project.v1.*;
import ru.taska.api.workflow.v1.ListProjectWorkflowsRequest;
import ru.taska.api.workflow.v1.CheckProjectWorkflowScopeRequest;
import ru.taska.api.workflow.v1.ReactorWorkflowServiceGrpc;
import ru.taska.repository.*;
import ru.taska.security.tenant.IssueStorageTestContext;
import ru.taska.transport.grpc.GrpcIssueServiceAdapter;
import ru.taska.transport.kafka.OutboxEventScheduler;
import ru.taska.util.RequestHasher;

/** Real issue PostgreSQL, production gRPC validation, workflow client, transactions and events. */
class InitialIssueStatusIT extends AbstractIT {
    @org.springframework.test.context.bean.override.mockito.MockitoBean
    private ru.taska.service.WorkflowBindingPendingGuard workflowBindingGuard;
  @MockitoBean ReactorProjectServiceGrpc.ReactorProjectServiceStub projects;
  @MockitoBean ReactorWorkflowServiceGrpc.ReactorWorkflowServiceStub workflows;
  @MockitoBean OutboxEventScheduler scheduler;
  @LocalGrpcPort int grpcPort;
  @Autowired GrpcIssueServiceAdapter grpc;
  @Autowired IssueWatcherRepository watchers;
  @Autowired IssueRepository issues;
  @Autowired IssueHistoryRepository history;
  @Autowired OutboxEventRepository outbox;
  @Autowired IdempotencyKeyRepository keys;
  @Autowired ProjectCounterRepository counters;
  static final UUID PROJECT = UUID.randomUUID(),
      ACTOR = UUID.randomUUID(),
      TOKEN = UUID.randomUUID();
  String key;

  @BeforeEach
  void prepare() {
        org.mockito.Mockito.when(workflowBindingGuard.requireWritable(org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.any())).thenReturn(reactor.core.publisher.Mono.empty());
    key = UUID.randomUUID().toString();
    when(projects.withDeadlineAfter(anyLong(), any())).thenReturn(projects);
    when(projects.checkProjectMemberRole(any(CheckProjectMemberRoleRequest.class)))
        .thenReturn(Mono.just(role(ProjectRole.PROJECT_ROLE_MEMBER)));
    when(projects.getProjectKeyInternal(any(GetProjectKeyInternalRequest.class)))
        .thenReturn(Mono.just(ProjectKeyResponse.newBuilder().setProjectKey("INIT").build()));
    when(projects.listProjectIssueTypes(any(ProjectIssueTypesRequest.class)))
        .thenReturn(
            Mono.just(
                ListProjectIssueTypesResponse.newBuilder()
                    .addItems(ProjectIssueTypeResponse.newBuilder().setCode("REQUEST").setGeneration(UUID.randomUUID().toString()))
                    .addItems(ProjectIssueTypeResponse.newBuilder().setCode("TASK").setGeneration(UUID.randomUUID().toString()))
                    .build()));
    when(workflows.withDeadlineAfter(anyLong(), any())).thenReturn(workflows);
    // Unrelated graphs may exceed the aggregate response limit; a single-type check must not fetch them.
    when(workflows.listProjectWorkflows(any(ListProjectWorkflowsRequest.class)))
        .thenReturn(Mono.error(Status.RESOURCE_EXHAUSTED.withDescription("Large workflow aggregate").asRuntimeException()));
    when(workflows.checkProjectWorkflowScope(any(CheckProjectWorkflowScopeRequest.class)))
        .thenAnswer(invocation -> {
          CheckProjectWorkflowScopeRequest request = invocation.getArgument(0);
          assertThat(request.getProjectId()).isEqualTo(PROJECT.toString());
          assertThat(request.getActorUserId()).isEqualTo(ACTOR.toString());
          assertThat(request.getIssueTypeKeysList()).hasSize(1);
          assertThat(request.hasExpectedWorkflowId()).isFalse();
          assertThat(request.hasExpectedWorkflowVersion()).isFalse();
          assertThat(request.hasStatusKey()).isTrue();
          String type = request.getIssueTypeKeys(0);
          assertThat(type).isIn("REQUEST", "TASK");
          String validStatus = type.equals("REQUEST") ? "IN_REVIEW" : "TODO";
          if (!validStatus.equals(request.getStatusKey())) return Mono.error(Status.FAILED_PRECONDITION
              .withDescription("Initial status is not available for the issue type")
              .asRuntimeException(GrpcErrorDetails.encode(java.util.Map.of("reason", "STATUS_NOT_IN_WORKFLOW"))));
          return Mono.just(com.google.protobuf.Empty.getDefaultInstance());
        });
    outbox
        .deleteAll()
        .then(keys.deleteAll())
        .then(issues.deleteAll())
        .then(counters.deleteAll())
        .block();
  }

  @org.junit.jupiter.api.AfterEach
  void neverLoadsAnUnrelatedWorkflowAggregate() {
    verify(workflows, never()).listProjectWorkflows(any(ListProjectWorkflowsRequest.class));
  }

  @Test
  void classicRpcWithOnlyActionHeadersRejectsBeforeAclAndWrites() throws InterruptedException {
    var channel = ManagedChannelBuilder.forAddress("127.0.0.1", grpcPort).usePlaintext().build();
    try {
      var client = ReactorIssueServiceGrpc.newReactorStub(channel);
      var command = request("TASK", "TODO");
      assertTenantRequired(client.withDeadlineAfter(10, TimeUnit.SECONDS).createIssue(command));
      verifyNoInteractions(projects, workflows, workflowBindingGuard);
      assertEmpty();
      assertThat(watchers.count().block()).isZero();

      // The refusal must not reserve the idempotency key or advance the counter.
      var created = createAsMember(Mono.just(command)).block();
      assertThat(created.getIssueKey()).isEqualTo("INIT-1");
      assertThat(keys.count().block()).isOne();
      assertThat(outbox.findAll().collectList().block()).hasSize(2)
          .allSatisfy(event -> assertThat(event.getTenantId()).isEqualTo(companyId));
      assertTenantRequired(client.withDeadlineAfter(10, TimeUnit.SECONDS).createIssue(command));
      assertThat(issues.count().block()).isOne();
      assertThat(history.count().block()).isOne();
      assertThat(watchers.count().block()).isOne();
      assertThat(outbox.count().block()).isEqualTo(2);
    } finally {
      channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
    }
  }

  @Test
  void classicRpcRejectsOtherEventWritesWithoutChangingTheIssue() throws InterruptedException {
    var command = request("TASK", "TODO");
    var created = createAsMember(Mono.just(command)).block();
    var header = command.getHeader();
    var issue = created.getId();
    var actor = ACTOR.toString();
    var other = UUID.randomUUID().toString();
    var before = issues.findById(UUID.fromString(issue)).block();
    clearInvocations(projects, workflows, workflowBindingGuard);
    var channel = ManagedChannelBuilder.forAddress("127.0.0.1", grpcPort).usePlaintext().build();
    try {
      var client = ReactorIssueServiceGrpc.newReactorStub(channel)
          .withDeadlineAfter(30, TimeUnit.SECONDS);
      var attachments = ReactorIssueAttachmentServiceGrpc.newReactorStub(channel)
          .withDeadlineAfter(30, TimeUnit.SECONDS);

      // A RequestContext carried in a protobuf body is not verified transport authority.
      assertTenantRequired(client.patchIssue(PatchIssueRequest.newBuilder().setHeader(header)
          .setContext(IssueStorageTestContext.gateway(companyId, ACTOR, "patchIssue", "MCP", TOKEN))
          .setBody(PatchIssueRequestBody.newBuilder().setIssueId(issue).setActorUserId(actor)
              .setVersion(created.getVersion()).setSummary("Must not change")).build()));
      assertTenantRequired(client.updateIssue(UpdateIssueRequest.newBuilder().setHeader(header)
          .setBody(UpdateIssueRequestBody.newBuilder().setIssueId(issue).setActorUserId(actor)
              .setSummary("Update").setDescription("Test")
              .setPriority(IssuePriority.ISSUE_PRIORITY_MEDIUM)).build()));
      assertTenantRequired(client.assignIssue(AssignIssueRequest.newBuilder().setHeader(header)
          .setBody(AssignIssueRequestBody.newBuilder().setIssueId(issue).setActorUserId(actor)
              .setAssigneeId(other)).build()));
      assertTenantRequired(client.transitionIssue(TransitionIssueRequest.newBuilder().setHeader(header)
          .setBody(TransitionIssueRequestBody.newBuilder().setIssueId(issue).setActorUserId(actor)
              .setTransitionId(other)).build()));
      assertTenantRequired(client.deleteIssue(DeleteIssueRequest.newBuilder().setHeader(header)
          .setBody(DeleteIssueRequestBody.newBuilder().setIssueId(issue).setActorUserId(actor)).build()));

      assertTenantRequired(client.createIssueLink(CreateIssueLinkRequest.newBuilder().setHeader(header)
          .setBody(CreateIssueLinkRequestBody.newBuilder().setSourceIssueId(issue).setActorUserId(actor)
              .setTargetIssueId(other).setLinkType(IssueLinkType.ISSUE_LINK_TYPE_BLOCKS)).build()));
      assertTenantRequired(client.deleteIssueLink(DeleteIssueLinkRequest.newBuilder().setHeader(header)
          .setBody(DeleteIssueLinkBody.newBuilder().setIssueId(issue).setActorUserId(actor)
              .setLinkId(other)).build()));
      assertTenantRequired(client.addIssueLabel(AddIssueLabelRequest.newBuilder().setHeader(header)
          .setBody(AddIssueLabelRequestBody.newBuilder().setIssueId(issue).setActorUserId(actor)
              .setLabelId(other)).build()));
      assertTenantRequired(client.removeIssueLabel(RemoveIssueLabelRequest.newBuilder().setHeader(header)
          .setBody(RemoveIssueLabelRequestBody.newBuilder().setIssueId(issue).setActorUserId(actor)
              .setLabelId(other)).build()));
      for (boolean self : List.of(true, false)) {
        var watch = WatchIssueRequestBody.newBuilder().setIssueId(issue).setActorUserId(actor);
        var unwatch = UnwatchIssueRequestBody.newBuilder().setIssueId(issue).setActorUserId(actor);
        if (!self) {
          watch.setTargetUserId(other);
          unwatch.setTargetUserId(other);
        }
        assertTenantRequired(client.watchIssue(WatchIssueRequest.newBuilder().setHeader(header)
            .setBody(watch).build()));
        assertTenantRequired(client.unwatchIssue(UnwatchIssueRequest.newBuilder().setHeader(header)
            .setBody(unwatch).build()));
      }

      assertTenantRequired(client.addIssueWorklog(AddIssueWorklogRequest.newBuilder().setHeader(header)
          .setBody(AddIssueWorklogBody.newBuilder().setIssueId(issue).setActorUserId(actor)
              .setSpentMinutes(20).setWorkDate("2025-01-15")).build()));
      assertTenantRequired(client.updateIssueWorklog(UpdateIssueWorklogRequest.newBuilder().setHeader(header)
          .setBody(UpdateIssueWorklogBody.newBuilder().setIssueId(issue).setActorUserId(actor)
              .setWorklogId(other).setSpentMinutes(30)).build()));
      assertTenantRequired(client.deleteIssueWorklog(DeleteIssueWorklogRequest.newBuilder().setHeader(header)
          .setBody(DeleteIssueWorklogBody.newBuilder().setIssueId(issue).setActorUserId(actor)
              .setWorklogId(other)).build()));
      assertTenantRequired(attachments.confirmAttachmentUpload(ConfirmAttachmentUploadRequest.newBuilder()
          .setHeader(header).setBody(ConfirmAttachmentUploadRequestBody.newBuilder()
              .setIssueId(issue).setActorUserId(actor).setObjectKey(other)
              .setFileName("test.png").setContentType("image/png")).build()));
      assertTenantRequired(attachments.deleteAttachment(DeleteAttachmentRequest.newBuilder()
          .setHeader(header).setBody(DeleteAttachmentRequestBody.newBuilder()
              .setActorUserId(actor).setAttachmentId(other)).build()));

      verifyNoInteractions(projects, workflows, workflowBindingGuard);
      assertThat(issues.findById(UUID.fromString(issue)).block()).isEqualTo(before);
      assertThat(history.count().block()).isOne();
      assertThat(watchers.count().block()).isOne();
      assertThat(outbox.count().block()).isEqualTo(2);
      var read = client.getIssue(GetIssueRequest.newBuilder().setHeader(header)
          .setBody(GetIssueRequestBody.newBuilder().setIssueId(issue).setActorUserId(actor))
          .build()).block();
      assertThat(read.getIssue().getSummary()).isEqualTo(created.getSummary());
    } finally {
      channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
    }
  }

  @Test
  void globalSessionWithoutACompanyCannotCreateIssues() {
    var global = IssueStorageTestContext.gateway(companyId, ACTOR, "createIssue", "UI", null)
        .toBuilder();
    global.getContextBuilder().clearTenantId().setCredentialKind(
        ru.taska.api.b2b.v1.CredentialKind.CREDENTIAL_KIND_WEB_GLOBAL);
    assertTenantRequired(IssueStorageTestContext.attributed(
        global.build(), grpc.createIssue(Mono.just(request("TASK", null)))));
    verifyNoInteractions(projects, workflows, workflowBindingGuard);
    assertEmpty();
  }

  private void assertTenantRequired(Mono<?> operation) {
    StepVerifier.create(operation)
        .expectErrorSatisfies(error -> {
          assertThat(Status.fromThrowable(error).getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION);
          assertThat(GrpcErrorDetails.decode(io.grpc.Status.trailersFromThrowable(error)))
              .containsEntry("code", "TENANT_REQUIRED");
        })
        .verify();
  }

  @Test
  void customTypeUsesItsWorkflowAndPersistsActualStatusWithMcpAttribution() {
    var created = createAsMember(Mono.just(request("REQUEST", "IN_REVIEW"))).block();
    assertThat(created.getStatusKey()).isEqualTo("IN_REVIEW");
    var stored = issues.findById(UUID.fromString(created.getId())).block();
    assertThat(stored.getStatusKey()).isEqualTo("IN_REVIEW");
    assertThat(stored.getIssueType().name()).isEqualTo("REQUEST");
    var events =
        history
            .findByIssueIdOrderByOccurredAtDesc(
                stored.getId(), org.springframework.data.domain.Limit.of(10))
            .collectList()
            .block();
    assertThat(events).hasSize(1);
    assertThat(events.getFirst().getPayload().path("statusKey").asText()).isEqualTo("IN_REVIEW");
    assertThat(events.getFirst().getChannel()).isEqualTo("MCP");
    assertThat(events.getFirst().getTokenId()).isEqualTo(TOKEN);
    var createdEvent =
        outbox
            .findAll()
            .filter(
                event ->
                    ru.taska.event.EventType.ISSUE_CREATED.getValue().equals(event.getEventType()))
            .blockFirst();
    assertThat(outbox.findAll().collectList().block())
        .hasSize(2)
        .allSatisfy(event -> assertThat(event.getTenantId()).isEqualTo(companyId));
    assertThat(createdEvent.getPayload().path("statusKey").asText()).isEqualTo("IN_REVIEW");
    assertThat(createdEvent.getPayload().path("channel").asText()).isEqualTo("MCP");
    assertThat(createdEvent.getPayload().toString()).doesNotContain(TOKEN.toString());
    assertThat(keys.count().block()).isEqualTo(1);
  }

  @Test
  void omittedStatusValidatesTodoAgainstTheTypesWorkflow() {
    assertThat(createAsMember(Mono.just(request("TASK", null))).block().getStatusKey()).isEqualTo("TODO");
    verify(workflows).checkProjectWorkflowScope(any(CheckProjectWorkflowScopeRequest.class));
  }

  @Test
  void omittedTodoMissingFromCustomWorkflowIsRejectedBeforeWriting() {
    rejects(request("REQUEST", null), Status.Code.FAILED_PRECONDITION, "STATUS_NOT_IN_WORKFLOW");
    assertEmpty();
    verify(workflows).checkProjectWorkflowScope(any(CheckProjectWorkflowScopeRequest.class));
  }

  @Test
  void omittedStatusDoesNotBypassWorkflowOutage() {
    when(workflows.checkProjectWorkflowScope(any(CheckProjectWorkflowScopeRequest.class)))
        .thenReturn(Mono.error(Status.UNAVAILABLE.asRuntimeException()));
    rejects(request("TASK", null), Status.Code.UNAVAILABLE, null);
    assertEmpty();
  }

  @Test
  void validStatusFromAnotherTypeIsRejectedBeforeAnyWriteOrCounter() {
    rejects(
        request("TASK", "IN_REVIEW"), Status.Code.FAILED_PRECONDITION, "STATUS_NOT_IN_WORKFLOW");
    assertEmpty();
  }

  @Test
  void unregisteredTypeIsRejectedBeforeResolvingAWorkflow() {
    rejects(request("NOPE", "IN_REVIEW"), Status.Code.INVALID_ARGUMENT, null);
    verify(workflows, never()).checkProjectWorkflowScope(any(CheckProjectWorkflowScopeRequest.class));
    assertEmpty();
  }

  @ParameterizedTest
  @ValueSource(strings = {"", " ", "in_review", "BAD-KEY", "A"})
  void invalidStatusFormatIsRejectedBeforeWorkflowOrWrites(String status) {
    rejects(request("REQUEST", status), Status.Code.INVALID_ARGUMENT, null);
    verify(workflows, never()).checkProjectWorkflowScope(any(CheckProjectWorkflowScopeRequest.class));
    assertEmpty();
  }

  @Test
  void forbiddenCallerIsRejectedBeforeCheckingInitialStatusFormat() {
    when(projects.checkProjectMemberRole(any(CheckProjectMemberRoleRequest.class)))
        .thenReturn(Mono.just(role(ProjectRole.PROJECT_ROLE_VIEWER)));
    rejects(request("REQUEST", "invalid-key"), Status.Code.PERMISSION_DENIED, null);
    verify(workflows, never()).checkProjectWorkflowScope(any(CheckProjectWorkflowScopeRequest.class));
    assertEmpty();
  }

  @Test
  void workflowOutageAndNonWriterCannotCreateOrLearnWorkflow() {
    when(workflows.checkProjectWorkflowScope(any(CheckProjectWorkflowScopeRequest.class)))
        .thenReturn(Mono.error(Status.UNAVAILABLE.asRuntimeException()));
    rejects(request("REQUEST", "IN_REVIEW"), Status.Code.UNAVAILABLE, null);
    assertEmpty();
    clearInvocations(workflows);
    when(projects.checkProjectMemberRole(any(CheckProjectMemberRoleRequest.class)))
        .thenReturn(Mono.just(role(ProjectRole.PROJECT_ROLE_VIEWER)));
    rejects(request("REQUEST", "IN_REVIEW"), Status.Code.PERMISSION_DENIED, null);
    verify(workflows, never()).checkProjectWorkflowScope(any(CheckProjectWorkflowScopeRequest.class));
    assertEmpty();
  }

  @Test
  void sameRequestReplaysAndChangedStatusOrEveryPlanningFieldConflicts() {
    var body =
        request("REQUEST", "IN_REVIEW").getBody().toBuilder()
            .setStoryPoints(3)
            .setStartDate("2026-10-01")
            .setDueDate("2026-10-30")
            .setOriginalEstimateMinutes(60)
            .setRemainingEstimateMinutes(30)
            .build();
    var original = request("REQUEST", "IN_REVIEW").toBuilder().setBody(body).build();
    var first = createAsMember(Mono.just(original)).block();
    assertThat(createAsMember(Mono.just(original)).block().getId()).isEqualTo(first.getId());
    for (var changed :
        List.of(
            body.toBuilder().setStatusKey("DONE").build(),
            body.toBuilder().setStoryPoints(4).build(),
            body.toBuilder().setStartDate("2026-10-02").build(),
            body.toBuilder().setDueDate("2026-10-29").build(),
            body.toBuilder().setOriginalEstimateMinutes(61).build(),
            body.toBuilder().setRemainingEstimateMinutes(31).build()))
      rejects(original.toBuilder().setBody(changed).build(), Status.Code.FAILED_PRECONDITION, null);
    assertThat(issues.count().block()).isEqualTo(1);
    assertThat(keys.count().block()).isEqualTo(1);
    assertThat(history.count().block()).isEqualTo(1);
    assertThat(outbox.count().block()).isEqualTo(2);
    verify(workflows, times(1)).checkProjectWorkflowScope(any(CheckProjectWorkflowScopeRequest.class));
  }

  @ParameterizedTest
  @NullAndEmptySource
  @ValueSource(strings = "Original description")
  void legacyHashRetriesUseNormalizedCompleteStoredResponseAndRejectEveryChangedField(
      String legacyDescription) {
    var body =
        request("TASK", null).getBody().toBuilder()
            .setDescription(legacyDescription == null ? "" : legacyDescription)
            .setStoryPoints(3.456)
            .setStartDate("2026-10-01")
            .setDueDate("2026-10-30")
            .setOriginalEstimateMinutes(60)
            .setRemainingEstimateMinutes(30)
            .build();
    var original = request("TASK", null).toBuilder().setBody(body).build();
    var first = createAsMember(Mono.just(original)).block();
    when(workflows.checkProjectWorkflowScope(any(CheckProjectWorkflowScopeRequest.class)))
        .thenReturn(Mono.error(Status.UNAVAILABLE.asRuntimeException()));
    var stored = keys.findByUserIdAndKey(ACTOR, key).block();
    stored.setRequestHash(
        RequestHasher.hashIssueCreateRequest(
            PROJECT,
            ru.taska.domain.IssueType.TASK,
            "Initial status",
            legacyDescription,
            ru.taska.domain.entity.IssuePriority.MEDIUM,
            ACTOR));
    keys.save(stored).block();
    assertThat(createAsMember(Mono.just(original)).block().getId()).isEqualTo(first.getId());
    assertThat(
            createAsMember(
                    Mono.just(
                        original.toBuilder()
                            .setBody(body.toBuilder().setStatusKey("TODO").setStoryPoints(3.46))
                            .build()))
                .block()
                .getId())
        .isEqualTo(first.getId());
    for (var changed :
        List.of(
            body.toBuilder().setStatusKey("DONE").build(),
            body.toBuilder().setStoryPoints(4).build(),
            body.toBuilder().setStartDate("2026-10-02").build(),
            body.toBuilder().setDueDate("2026-10-29").build(),
            body.toBuilder().setOriginalEstimateMinutes(61).build(),
            body.toBuilder().setRemainingEstimateMinutes(31).build()))
      rejects(original.toBuilder().setBody(changed).build(), Status.Code.FAILED_PRECONDITION, null);
    assertThat(issues.count().block()).isEqualTo(1);
    assertThat(history.count().block()).isEqualTo(1);
    assertThat(outbox.count().block()).isEqualTo(2);
    verify(workflows, times(1)).checkProjectWorkflowScope(any(CheckProjectWorkflowScopeRequest.class));
  }

  private Mono<IssueResponse> createAsMember(Mono<CreateIssueRequest> request) {
    return request.flatMap(command -> {
      var scope = IssueStorageTestContext.gateway(companyId, ACTOR, "createIssue", "MCP", TOKEN)
          .toBuilder().setHeader(command.getHeader()).build();
      return IssueStorageTestContext.attributed(scope, grpc.createIssue(Mono.just(command)));
    });
  }

  private CreateIssueRequest request(String type, String status) {
    var body =
        CreateIssueRequestBody.newBuilder()
            .setIdempotencyKey(key)
            .setProjectId(PROJECT.toString())
            .setReporterId(ACTOR.toString())
            .setIssueTypeKey(type)
            .setSummary("Initial status")
            .setDescription("")
            .setPriority(IssuePriority.ISSUE_PRIORITY_MEDIUM);
    if (status != null) body.setStatusKey(status);
    return CreateIssueRequest.newBuilder()
        .setHeader(
            Header.newBuilder()
                .setRequestId("initial-status")
                .setNodeId("api-gateway")
                .setActionChannel("MCP")
                .setTokenId(TOKEN.toString()))
        .setBody(body)
        .build();
  }

  private CheckProjectMemberRoleResponse role(ProjectRole role) {
    return CheckProjectMemberRoleResponse.newBuilder()
        .setProjectExists(true)
        .setIsMember(true)
        .setProjectArchived(false)
        .setRole(role)
        .build();
  }

  private void rejects(CreateIssueRequest request, Status.Code code, String reason) {
    StepVerifier.create(createAsMember(Mono.just(request)))
        .expectErrorSatisfies(
            error -> {
              assertThat(Status.fromThrowable(error).getCode()).isEqualTo(code);
              if (reason != null)
                assertThat(GrpcErrorDetails.decode(((StatusRuntimeException) error).getTrailers()))
                    .containsEntry("reason", reason);
            })
        .verify();
  }

  private void assertEmpty() {
    assertThat(issues.count().block()).isZero();
    assertThat(keys.count().block()).isZero();
    assertThat(history.count().block()).isZero();
    assertThat(outbox.count().block()).isZero();
    assertThat(counters.count().block()).isZero();
  }
}
