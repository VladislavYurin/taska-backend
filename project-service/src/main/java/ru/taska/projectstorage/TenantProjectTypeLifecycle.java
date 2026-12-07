package ru.taska.projectstorage;

import action.GrpcActionContext;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.util.HexFormat;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import mapper.GrpcErrorDetails;
import reactor.core.publisher.Mono;
import ru.taska.api.project.v1.ChangeProjectIssueTypeRequest;
import ru.taska.api.project.v1.CreateProjectIssueTypeWithWorkflowResult;
import ru.taska.api.project.v1.ProjectIssueTypeResponse;
import ru.taska.api.registry.v1.CreatedTypeBindingOutcome;
import ru.taska.api.registry.v1.IssueTypeCreationIntent;
import ru.taska.api.registry.v1.ProjectIssueTypeCreationJournalGrpc;
import ru.taska.api.registry.v1.ProjectTypeOperationGate;
import ru.taska.api.registry.v1.ProjectTypeOperationsGrpc;
import ru.taska.api.registry.v1.ReactorWorkflowCreatedTypeBindingGrpc;
import ru.taska.api.registry.v1.SavedTypeOperationAuthority;
import ru.taska.api.registry.v1.TypeOperationKey;
import ru.taska.api.registry.v1.TypeOperationState;
import ru.taska.api.registry.v1.WorkflowCreatedTypeBindingGrpc;
import ru.taska.capability.ManagedDomainReads;
import ru.taska.capability.TenantDecisionFacts;
import ru.taska.capability.TenantDecisionFacts.Frame;
import ru.taska.capability.TypeOperationAuthority;
import ru.taska.domain.IssueTypeCreation;
import ru.taska.domain.ProjectIssueType;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.mapper.ProjectMapper;
import ru.taska.quota.SignedQuotaClient;
import ru.taska.security.tenant.RpcContextBridge;
import ru.taska.security.tenant.RpcContextSecurity;
import ru.taska.security.tenant.VerifiedTenantContext;
import ru.taska.service.ProjectIssueTypeService;
import tools.jackson.databind.ObjectMapper;

/** Жизненный цикл типа: SQL владельца завершается до вызова другого сервиса. */
public final class TenantProjectTypeLifecycle {
  public record Created(ProjectIssueType type, UUID workflow) {}

  private static final Set<DomainStatus> REJECTED =
      Set.of(
          DomainStatus.INVALID_ARGUMENT,
          DomainStatus.FAILED_PRECONDITION,
          DomainStatus.ABORTED,
          DomainStatus.ALREADY_EXISTS,
          DomainStatus.NOT_FOUND,
          DomainStatus.PERMISSION_DENIED,
          DomainStatus.UNAUTHENTICATED);
  private final TenantProjectApi api;
  private final TenantProjectStore store;
  private final TenantDecisionFacts facts;
  private final ProjectMapper mapper;
  private final ObjectMapper json;
  private final ManagedDomainReads reads;
  private final SignedQuotaClient workflows;

  public TenantProjectTypeLifecycle(
      TenantProjectApi api,
      TenantProjectStore store,
      TenantDecisionFacts facts,
      ProjectMapper mapper,
      ObjectMapper json,
      ManagedDomainReads reads,
      RpcContextSecurity security) {
    this.api = api;
    this.store = store;
    this.facts = facts;
    this.mapper = mapper;
    this.json = json;
    this.reads = reads;
    workflows =
        new SignedQuotaClient(security, Clock.systemUTC(), "project-service", "workflow-service");
  }

  public Mono<ProjectIssueTypeResponse> create(ChangeProjectIssueTypeRequest q) {
    return creation(q).map(result -> mapper.toIssueTypeResponse(result.type()));
  }

  public Mono<CreateProjectIssueTypeWithWorkflowResult> createWithWorkflow(
      ChangeProjectIssueTypeRequest q) {
    return creation(q)
        .map(
            result ->
                CreateProjectIssueTypeWithWorkflowResult.newBuilder()
                    .setIssueType(mapper.toIssueTypeResponse(result.type()))
                    .setWorkflowId(result.workflow().toString())
                    .build())
        .onErrorResume(
            DomainException.class,
            error ->
                Mono.just(
                    CreateProjectIssueTypeWithWorkflowResult.newBuilder()
                        .setRejectionStatus(error.getStatus().name())
                        .setRejectionMessage(error.getMessage())
                        .putAllRejectionDetails(error.getDetails())
                        .build()));
  }

  private Mono<Created> creation(ChangeProjectIssueTypeRequest q) {
    return Mono.defer(
        () -> {
          UUID project = TenantProjectApi.uuid(q.getProjectId());
          ProjectIssueTypeService.validateCode(q.getCode());
          var type =
              ProjectIssueTypeService.validate(
                  new ProjectIssueType(
                      project,
                      q.getCode(),
                      q.hasName() ? q.getName() : null,
                      q.hasColor() ? q.getColor() : null,
                      q.hasIcon() ? q.getIcon() : null,
                      q.hasShape() ? q.getShape() : "square",
                      q.hasSortOrder() ? q.getSortOrder() : 100,
                      null,
                      null,
                      UUID.randomUUID()));
          UUID desired = q.hasWorkflowId() ? TenantProjectApi.uuid(q.getWorkflowId()) : null;
          var command = new TreeMap<String, Object>();
          command.put("code", type.code());
          command.put("name", type.name());
          command.put("color", type.color());
          command.put("icon", type.icon());
          command.put("shape", type.shape());
          command.put("sort", type.sortOrder());
          command.put("workflow", desired == null ? null : desired.toString());
          String digest = hash(json.writeValueAsString(command));
          return api.typeFrame(q.getActorUserId())
              .flatMap(
                  f ->
                      beginCreation(f, type, desired, digest)
                          .flatMap(item -> driveCreation(item, f)));
        });
  }

  private Mono<IssueTypeCreation> beginCreation(
      Frame f, ProjectIssueType type, UUID workflow, String hash) {
    String request = f.context().requestId();
    if (request == null || request.isBlank() || request.length() > 256)
      return Mono.error(
          new DomainException(DomainStatus.INVALID_ARGUMENT, "Требуется bounded X-Request-Id"));
    UUID actor = UUID.fromString(f.context().actorId()), project = type.projectId();
    var header = RpcContextBridge.details(f.context()).getHeader();
    return store.execute(
        s ->
            s.lock(project)
                .switchIfEmpty(Mono.error(missing()))
                .then(api.typeRead(s, f, project))
                .then(s.creations().request(project, actor, request))
                .flatMap(
                    saved -> {
                      if (!saved.commandHash().equals(hash))
                        return Mono.error(
                            new DomainException(
                                DomainStatus.ALREADY_EXISTS,
                                "Ключ использован с другой командой",
                                Map.of("reason", "REQUEST_ID_REUSED")));
                      return proof(s, saved.projectId(), saved.id(), saved.actor())
                          .doOnNext(p -> TypeOperationAuthority.requireOriginal(f.context(), p))
                          .then(api.typeWrite(s, f, project, saved.id()))
                          .thenReturn(saved);
                    })
                .switchIfEmpty(
                    Mono.defer(
                        () ->
                            api.typeWrite(s, f, project, null)
                                .then(s.operations().requireFree(project))
                                .then(s.types().find(project, type.code()))
                                .flatMap(
                                    existing ->
                                        Mono.<IssueTypeCreation>error(
                                            new DomainException(
                                                DomainStatus.ALREADY_EXISTS, "Тип уже существует")))
                                .switchIfEmpty(
                                    s.types()
                                        .list(project)
                                        .collectList()
                                        .flatMap(
                                            current -> {
                                              if (current.size() >= 5000)
                                                return Mono.error(
                                                    new DomainException(
                                                        DomainStatus.RESOURCE_EXHAUSTED,
                                                        "ISSUE_TYPE_REGISTRY_LIMIT",
                                                        Map.of(
                                                            "reason",
                                                            "ISSUE_TYPE_REGISTRY_LIMIT",
                                                            "limit",
                                                            "5000")));
                                              if (workflow == null && current.isEmpty())
                                                return Mono.error(
                                                    new DomainException(
                                                        DomainStatus.FAILED_PRECONDITION,
                                                        "Выберите workflow первого типа",
                                                        Map.of(
                                                            "reason",
                                                            "ISSUE_TYPE_WORKFLOW_REQUIRED")));
                                              var first =
                                                  current.isEmpty() ? null : current.getFirst();
                                              var item =
                                                  new IssueTypeCreation(
                                                      UUID.randomUUID(),
                                                      project,
                                                      actor,
                                                      request,
                                                      header.getNodeId().isBlank()
                                                          ? "project-service"
                                                          : header.getNodeId(),
                                                      hash,
                                                      type,
                                                      workflow,
                                                      first == null ? null : first.code(),
                                                      first == null ? null : first.generation(),
                                                      null,
                                                      "PENDING",
                                                      GrpcActionContext.read(header),
                                                      null,
                                                      null,
                                                      Map.of());
                                              return s.operations()
                                                  .reserve(project, item.id(), "CREATE_TYPE")
                                                  .then(s.creations().insert(item));
                                            })))));
  }

  private Mono<Created> driveCreation(IssueTypeCreation item, Frame frame) {
    return switch (item.state()) {
      case "COMPLETED" ->
          releaseCreation(item).thenReturn(new Created(item.type(), item.resolvedWorkflowId()));
      case "CANCELLED" -> releaseCreation(item).then(Mono.error(rejection(item)));
      case "CANCELLING" ->
          binding(item, true).flatMap(outcome -> finishCreation(item, outcome, frame));
      case "PENDING" ->
          binding(item, false)
              .onErrorResume(
                  error -> {
                    var domain = domain(error);
                    if (!REJECTED.contains(domain.getStatus()))
                      return Mono.error(pending(item.id()));
                    return store
                        .execute(
                            s ->
                                s.lock(item.projectId())
                                    .then(s.creations().find(item.projectId(), item.id()))
                                    .flatMap(current -> s.creations().cancelling(current, domain)))
                        .flatMap(current -> binding(current, true));
                  })
              .flatMap(outcome -> finishCreation(item, outcome, frame));
      default -> Mono.error(corrupt());
    };
  }

  private Mono<Created> finishCreation(
      IssueTypeCreation item, CreatedTypeBindingOutcome response, Frame frame) {
    if (response.getOutcome().getState() == TypeOperationState.TYPE_OPERATION_STATE_APPLIED) {
      UUID workflow = uuidProof(response.getWorkflowId());
      return completeCreation(item, workflow, frame)
          .flatMap(saved -> releaseCreation(saved).thenReturn(new Created(saved.type(), workflow)))
          .onErrorMap(error -> pending(item.id(), error));
    }
    if (response.getOutcome().getState() == TypeOperationState.TYPE_OPERATION_STATE_CANCELLED)
      return store
          .execute(
              s ->
                  s.lock(item.projectId())
                      .then(s.creations().find(item.projectId(), item.id()))
                      .switchIfEmpty(Mono.error(corrupt()))
                      .flatMap(
                          current -> {
                            if (current.state().equals("COMPLETED")) return Mono.error(corrupt());
                            return s.creations()
                                .cancelled(current)
                                .then(s.creations().find(item.projectId(), item.id()));
                          }))
          .flatMap(cancelled -> releaseCreation(cancelled).then(Mono.error(rejection(cancelled))));
    if (response.getOutcome().getState() == TypeOperationState.TYPE_OPERATION_STATE_REJECTED) {
      var outcome = response.getOutcome();
      var error =
          new DomainException(
              status(outcome.getRejectionStatus()),
              outcome.getRejectionMessage(),
              outcome.getRejectionDetailsMap());
      return store
          .execute(
              s ->
                  s.lock(item.projectId())
                      .then(s.creations().find(item.projectId(), item.id()))
                      .flatMap(current -> s.creations().cancelling(current, error)))
          .flatMap(current -> driveCreation(current, frame));
    }
    return Mono.error(pending(item.id()));
  }

  private Mono<IssueTypeCreation> completeCreation(
      IssueTypeCreation original, UUID workflow, Frame frame) {
    return store
        .execute(
            s ->
                s.lock(original.projectId())
                    .switchIfEmpty(Mono.error(missing()))
                    .then(s.creations().find(original.projectId(), original.id()))
                    .switchIfEmpty(Mono.error(corrupt()))
                    .flatMap(
                        item -> {
                          if (item.state().equals("COMPLETED")) {
                            if (!workflow.equals(item.resolvedWorkflowId()))
                              return Mono.error(corrupt());
                            return Mono.just(item);
                          }
                          if (item.state().equals("CANCELLED")) return Mono.error(corrupt());
                          Mono<Void> authority =
                              frame == null
                                  ? Mono.empty()
                                  : proof(s, item.projectId(), item.id(), item.actor())
                                      .doOnNext(
                                          p ->
                                              TypeOperationAuthority.requireOriginal(
                                                  frame.context(), p))
                                      .then(api.typeWrite(s, frame, item.projectId(), item.id()));
                          return authority
                              .then(s.types().find(item.projectId(), item.type().code()))
                              .flatMap(
                                  existing ->
                                      existing.generation().equals(item.type().generation())
                                          ? Mono.just(existing)
                                          : Mono.error(
                                              new DomainException(
                                                  DomainStatus.ABORTED, "TYPE_GENERATION_CHANGED")))
                              .switchIfEmpty(
                                  Mono.defer(() -> s.types().insertWithGeneration(item.type())))
                              .then(s.types().syncLegacySettings(item.projectId(), item.actor()))
                              .then(s.creations().completed(item, workflow))
                              .then(s.creations().find(item.projectId(), item.id()));
                        }))
        .onErrorMap(error -> error instanceof DomainException ? error : pending(original.id()));
  }

  private Mono<CreatedTypeBindingOutcome> binding(IssueTypeCreation item, boolean cancel) {
    return VerifiedTenantContext.current()
        .flatMap(
            c -> {
              var method =
                  cancel
                      ? WorkflowCreatedTypeBindingGrpc.getCancelMethod()
                      : WorkflowCreatedTypeBindingGrpc.getApplyMethod();
              return workflows.call(
                  UUID.fromString(c.tenantId()),
                  method.getFullMethodName(),
                  cancel ? "cancel" : "apply",
                  new RpcContextSecurity.Policy(true, true),
                  ctx ->
                      TypeOperationKey.newBuilder()
                          .setContext(ctx)
                          .setHeader(ctx.getHeader())
                          .setProjectId(item.projectId().toString())
                          .setOperationId(item.id().toString())
                          .build(),
                  (request, auth) -> {
                    var stub =
                        ReactorWorkflowCreatedTypeBindingGrpc.newReactorStub(
                                reads.channel("workflow-service"))
                            .withDeadlineAfter(5, TimeUnit.SECONDS)
                            .withInterceptors(auth);
                    return cancel ? stub.cancel(request) : stub.apply(request);
                  });
            });
  }

  private Mono<Void> releaseCreation(IssueTypeCreation item) {
    // Cancel возвращает прежний APPLIED для завершённого создания и закрывает только временный pin.
    return binding(item, true)
        .flatMap(
            outcome -> {
              boolean applied =
                  outcome.getOutcome().getState()
                      == TypeOperationState.TYPE_OPERATION_STATE_APPLIED;
              boolean cancelled =
                  outcome.getOutcome().getState()
                      == TypeOperationState.TYPE_OPERATION_STATE_CANCELLED;
              if (item.state().equals("COMPLETED")
                      && (!applied
                          || !item.resolvedWorkflowId().toString().equals(outcome.getWorkflowId()))
                  || item.state().equals("CANCELLED") && !cancelled) return Mono.error(corrupt());
              // Gate остаётся активным до ACK очистки: удаление проекта не опережает remote
              // cleanup.
              return store.execute(
                  s ->
                      s.lock(item.projectId())
                          .switchIfEmpty(Mono.error(corrupt()))
                          .then(s.creations().bindingReleased(item))
                          .then(
                              s.operations()
                                  .closeExisting(item.projectId(), item.id(), "CREATE_TYPE")));
            })
        .onErrorMap(error -> error instanceof DomainException ? error : pending(item.id()));
  }

  public Mono<IssueTypeCreationIntent> creationIntent(TypeOperationKey q) {
    UUID project = TenantProjectApi.uuid(q.getProjectId()),
        operation = TenantProjectApi.uuid(q.getOperationId());
    return VerifiedTenantContext.current()
        .flatMap(
            c -> {
              if (TypeOperationAuthority.recovery(c)) {
                TypeOperationAuthority.requireRecovery(c);
                return store.execute(
                    s ->
                        s.creations()
                            .find(project, operation)
                            .switchIfEmpty(Mono.error(missing()))
                            .flatMap(
                                item ->
                                    proof(s, project, operation, item.actor())
                                        .map(
                                            p ->
                                                item.toProto().toBuilder()
                                                    .setSavedAuthority(p)
                                                    .build())));
              }
              return facts
                  .currentForRpc(
                      "write",
                      ProjectIssueTypeCreationJournalGrpc.getGetMethod().getFullMethodName())
                  .flatMap(
                      f ->
                          store.execute(
                              s ->
                                  api.typeRead(s, f, project)
                                      .then(s.creations().find(project, operation))
                                      .switchIfEmpty(Mono.error(missing()))
                                      .flatMap(
                                          item ->
                                              proof(s, project, operation, item.actor())
                                                  .doOnNext(
                                                      p ->
                                                          TypeOperationAuthority.requireOriginal(
                                                              c, p))
                                                  .flatMap(
                                                      p ->
                                                          api.typeWrite(s, f, project, operation)
                                                              .thenReturn(
                                                                  item.toProto().toBuilder()
                                                                      .setSavedAuthority(p)
                                                                      .build())))));
            });
  }

  public Mono<ProjectTypeOperationGate> gate(String projectId) {
    UUID project = TenantProjectApi.uuid(projectId);
    return facts
        .currentForRpc("read", ProjectTypeOperationsGrpc.getGetGateMethod().getFullMethodName())
        .flatMap(
            f ->
                store.execute(
                    s ->
                        api.typeRead(s, f, project)
                            .then(s.operations().active(project))
                            .defaultIfEmpty(ProjectTypeOperationGate.getDefaultInstance())));
  }

  public Mono<Void> recoverCreation(UUID project, UUID operation) {
    return VerifiedTenantContext.current()
        .flatMap(
            c -> {
              TypeOperationAuthority.requireRecovery(c);
              return store
                  .execute(
                      s ->
                          s.lock(project)
                              .switchIfEmpty(Mono.error(missing()))
                              .then(s.creations().find(project, operation))
                              .switchIfEmpty(Mono.error(missing()))
                              .flatMap(
                                  item ->
                                      item.state().equals("PENDING")
                                          ? s.creations()
                                              .cancelling(
                                                  item,
                                                  new DomainException(
                                                      DomainStatus.ABORTED,
                                                      "TYPE_CREATION_CANCELLED"))
                                          : Mono.just(item)))
                  .flatMap(
                      item ->
                          item.state().equals("COMPLETED") || item.state().equals("CANCELLED")
                              ? releaseCreation(item)
                              : binding(item, true)
                                  .flatMap(outcome -> finishCreation(item, outcome, null))
                                  .then())
                  .onErrorResume(
                      DomainException.class,
                      error ->
                          // Отказ исходной команды означает успешное восстановление только после
                          // зафиксированной очистки.
                          store
                              .execute(s -> s.creations().cancelledAndReleased(project, operation))
                              .flatMap(finished -> finished ? Mono.empty() : Mono.error(error)));
            });
  }

  private Mono<SavedTypeOperationAuthority> proof(
      TenantProjectStore.Session s, UUID project, UUID operation, UUID actor) {
    return s.creations()
        .find(project, operation)
        .filter(item -> item.actor().equals(actor))
        .switchIfEmpty(Mono.error(corrupt()))
        .flatMap(
            item ->
                s.operations()
                    .find(project, operation)
                    .filter(
                        gate ->
                            gate.getKind().equals("CREATE_TYPE")
                                && (Set.of("COMPLETED", "CANCELLED").contains(item.state())
                                    || gate.getActive()))
                    .switchIfEmpty(Mono.error(corrupt()))
                    .then(ProjectTypeAuthority.proof(s, project, operation, actor)));
  }

  private static DomainException rejection(IssueTypeCreation item) {
    return new DomainException(
        item.errorStatus() == null ? DomainStatus.ABORTED : status(item.errorStatus()),
        item.errorMessage() == null ? "TYPE_CREATION_CANCELLED" : item.errorMessage(),
        item.errorDetails());
  }

  private static DomainStatus status(String value) {
    try {
      return DomainStatus.valueOf(value);
    } catch (IllegalArgumentException error) {
      throw corrupt();
    }
  }

  private static DomainException domain(Throwable error) {
    if (error instanceof DomainException domain) return domain;
    if (error instanceof io.grpc.StatusRuntimeException grpc)
      return new DomainException(
          status(grpc.getStatus().getCode().name()),
          grpc.getStatus().getDescription() == null
              ? "TYPE_BINDING_UNAVAILABLE"
              : grpc.getStatus().getDescription(),
          GrpcErrorDetails.decode(grpc.getTrailers()));
    return new DomainException(DomainStatus.UNAVAILABLE, "TYPE_BINDING_UNAVAILABLE");
  }

  static DomainException missing() {
    return new DomainException(DomainStatus.NOT_FOUND, "TYPE_OPERATION_NOT_FOUND");
  }

  static DomainException corrupt() {
    return new DomainException(DomainStatus.DATA_LOSS, "TYPE_OPERATION_PROOF_INVALID");
  }

  static DomainException pending(UUID operation) {
    return new DomainException(
        DomainStatus.UNAVAILABLE,
        "ISSUE_TYPE_CREATION_PENDING",
        Map.of("reason", "ISSUE_TYPE_CREATION_PENDING", "operationId", operation.toString()));
  }

  private static DomainException pending(UUID operation, Throwable cause) {
    var error = pending(operation);
    error.initCause(cause);
    return error;
  }

  static UUID uuidProof(String value) {
    try {
      UUID id = UUID.fromString(value);
      if (!id.toString().equals(value)) throw corrupt();
      return id;
    } catch (IllegalArgumentException error) {
      throw corrupt();
    }
  }

  private static String hash(String value) {
    try {
      return HexFormat.of()
          .formatHex(
              MessageDigest.getInstance("SHA-256").digest(value.getBytes(StandardCharsets.UTF_8)));
    } catch (NoSuchAlgorithmException error) {
      throw new IllegalStateException(error);
    }
  }
}
