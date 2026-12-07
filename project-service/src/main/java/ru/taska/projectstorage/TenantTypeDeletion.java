package ru.taska.projectstorage;

import action.GrpcActionContext;
import java.time.Clock;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import mapper.GrpcErrorDetails;
import reactor.core.publisher.Mono;
import ru.taska.api.project.v1.ChangeProjectIssueTypeRequest;
import ru.taska.api.registry.v1.IssueTypeDeletionIntent;
import ru.taska.api.registry.v1.IssueTypeDeletionJournalGrpc;
import ru.taska.api.registry.v1.IssueTypeDeletionKey;
import ru.taska.api.registry.v1.IssueTypeIssueMigrationGrpc;
import ru.taska.api.registry.v1.IssueTypeMoveOutcome;
import ru.taska.api.registry.v1.IssueTypeMoveState;
import ru.taska.api.registry.v1.IssueTypeWorkflowReservationGrpc;
import ru.taska.api.registry.v1.ReactorIssueTypeIssueMigrationGrpc;
import ru.taska.api.registry.v1.ReactorIssueTypeWorkflowReservationGrpc;
import ru.taska.capability.ManagedDomainReads;
import ru.taska.capability.TenantDecisionFacts;
import ru.taska.capability.TenantDecisionFacts.Frame;
import ru.taska.capability.TypeDeletionIntentProof;
import ru.taska.capability.TypeOperationAuthority;
import ru.taska.domain.IssueTypeDeletion;
import ru.taska.domain.ProjectIssueType;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.quota.SignedQuotaClient;
import ru.taska.security.tenant.RpcContextBridge;
import ru.taska.security.tenant.RpcContextSecurity;
import ru.taska.security.tenant.VerifiedTenantContext;

/** Доведение удаления вперёд: RPC владельцев выполняются между короткими project-транзакциями. */
public final class TenantTypeDeletion {
  private static final Set<DomainStatus> REJECTED =
      Set.of(
          DomainStatus.INVALID_ARGUMENT,
          DomainStatus.FAILED_PRECONDITION,
          DomainStatus.ABORTED,
          DomainStatus.ALREADY_EXISTS,
          DomainStatus.NOT_FOUND,
          DomainStatus.PERMISSION_DENIED,
          DomainStatus.UNAUTHENTICATED,
          DomainStatus.RESOURCE_EXHAUSTED);
  private final TenantProjectApi api;
  private final TenantProjectStore store;
  private final TenantDecisionFacts facts;
  private final ManagedDomainReads reads;
  private final SignedQuotaClient issues, workflows;

  public TenantTypeDeletion(
      TenantProjectApi api,
      TenantProjectStore store,
      TenantDecisionFacts facts,
      ManagedDomainReads reads,
      RpcContextSecurity security) {
    this.api = api;
    this.store = store;
    this.facts = facts;
    this.reads = reads;
    issues = new SignedQuotaClient(security, Clock.systemUTC(), "project-service", "issue-service");
    workflows =
        new SignedQuotaClient(security, Clock.systemUTC(), "project-service", "workflow-service");
  }

  public Mono<Void> delete(ChangeProjectIssueTypeRequest q) {
    return Mono.defer(
        () -> {
          String source = q.getCode(), target = q.hasMoveIssuesTo() ? q.getMoveIssuesTo() : null;
          UUID project = TenantProjectApi.uuid(q.getProjectId()),
              expected =
                  q.hasExpectedGeneration()
                      ? TenantProjectApi.uuid(q.getExpectedGeneration())
                      : null;
          validate(source, target, q.getStatusMappingsMap(), expected);
          return api.typeFrame(q.getActorUserId())
              .flatMap(
                  f ->
                      begin(f, project, source, target, q.getStatusMappingsMap(), expected)
                          .flatMap(item -> drive(item, f)));
        });
  }

  private Mono<IssueTypeDeletion> begin(
      Frame f,
      UUID project,
      String source,
      String target,
      Map<String, String> mappings,
      UUID expected) {
    String request = f.context().requestId();
    UUID actor = UUID.fromString(f.context().actorId());
    if (request == null || request.isBlank() || request.length() > 256)
      return Mono.error(
          new DomainException(DomainStatus.INVALID_ARGUMENT, "X_REQUEST_ID_REQUIRED"));
    return store.execute(
        s ->
            s.lock(project)
                .switchIfEmpty(Mono.error(missing()))
                .then(api.typeRead(s, f, project))
                .then(s.deletions().request(project, actor, request))
                .flatMap(
                    saved ->
                        same(saved, source, target, mappings, expected)
                            ? own(s, f, saved)
                            : Mono.error(
                                new DomainException(
                                    DomainStatus.ALREADY_EXISTS, "REQUEST_ID_REUSED")))
                .switchIfEmpty(
                    Mono.defer(
                        () ->
                            s.deletions()
                                .pending(project)
                                .flatMap(
                                    saved ->
                                        own(s, f, saved)
                                            .flatMap(
                                                own ->
                                                    same(own, source, target, mappings, expected)
                                                        ? Mono.just(own)
                                                        : Mono.error(busy())))
                                .switchIfEmpty(
                                    Mono.defer(
                                        () ->
                                            s.types()
                                                .find(project, source)
                                                .flatMap(
                                                    current ->
                                                        api.typeWrite(s, f, project, null)
                                                            .then(
                                                                s.operations().requireFree(project))
                                                            .then(
                                                                newIntent(
                                                                    s, f, current, target, mappings,
                                                                    expected, request)))
                                                .switchIfEmpty(
                                                    Mono.defer(
                                                        () ->
                                                            s.deletions()
                                                                .completedOwned(
                                                                    project, actor, source, target,
                                                                    mappings, expected)
                                                                .switchIfEmpty(
                                                                    Mono.error(missing()))
                                                                .flatMap(
                                                                    saved ->
                                                                        own(s, f, saved)))))))));
  }

  private Mono<IssueTypeDeletion> own(
      TenantProjectStore.Session s, Frame f, IssueTypeDeletion item) {
    return ProjectTypeAuthority.proof(s, item.projectId(), item.id(), item.actor())
        .doOnNext(p -> TypeOperationAuthority.requireOriginal(f.context(), p))
        .then(api.typeWrite(s, f, item.projectId(), item.id()))
        .thenReturn(item);
  }

  private Mono<IssueTypeDeletion> newIntent(
      TenantProjectStore.Session s,
      Frame f,
      ProjectIssueType source,
      String target,
      Map<String, String> mappings,
      UUID expected,
      String request) {
    Mono<Void> generation = Mono.empty();
    if (expected != null && !expected.equals(source.generation())) return Mono.error(changed());
    if (target != null && expected == null)
      generation =
          s.deletions()
              .hasOlderLifecycle(source.projectId(), source.code(), source.generation())
              .flatMap(
                  reused ->
                      reused
                          ? Mono.error(
                              new DomainException(
                                  DomainStatus.ABORTED,
                                  "ISSUE_TYPE_GENERATION_REQUIRED",
                                  Map.of(
                                      "reason",
                                      "ISSUE_TYPE_GENERATION_REQUIRED",
                                      "generation",
                                      source.generation().toString())))
                          : Mono.empty());
    Mono<UUID> targetGeneration =
        target == null
            ? Mono.just(new UUID(0, 0))
            : s.types()
                .find(source.projectId(), target)
                .switchIfEmpty(
                    Mono.error(
                        new DomainException(
                            DomainStatus.INVALID_ARGUMENT,
                            "ISSUE_TYPE_TARGET_INVALID",
                            Map.of("reason", "ISSUE_TYPE_TARGET_INVALID"))))
                .map(ProjectIssueType::generation);
    return generation
        .then(targetGeneration)
        .flatMap(
            targetId ->
                s.types()
                    .list(source.projectId())
                    .count()
                    .flatMap(
                        count -> {
                          if (count <= 1)
                            return Mono.error(
                                new DomainException(
                                    DomainStatus.FAILED_PRECONDITION,
                                    "LAST_ISSUE_TYPE",
                                    Map.of("reason", "LAST_ISSUE_TYPE")));
                          var header = RpcContextBridge.details(f.context()).getHeader();
                          var item =
                              new IssueTypeDeletion(
                                  UUID.randomUUID(),
                                  source.projectId(),
                                  source.code(),
                                  source.generation(),
                                  target,
                                  target == null ? null : targetId,
                                  UUID.fromString(f.context().actorId()),
                                  Map.copyOf(mappings),
                                  "PENDING",
                                  request,
                                  header.getNodeId().isBlank()
                                      ? "project-service"
                                      : header.getNodeId(),
                                  GrpcActionContext.read(header),
                                  null,
                                  null,
                                  Map.of(),
                                  false);
                          return s.operations()
                              .reserve(item.projectId(), item.id(), "DELETE_TYPE")
                              .then(s.deletions().insert(item))
                              .flatMap(
                                  saved ->
                                      s.deletions()
                                          .fence(saved)
                                          .flatMap(
                                              n ->
                                                  n == (target == null ? 1 : 2)
                                                      ? Mono.just(saved)
                                                      : Mono.error(changed())));
                        }));
  }

  private Mono<Void> drive(IssueTypeDeletion item, Frame frame) {
    return switch (item.state()) {
      case "COMPLETED" -> release(item);
      case "CANCELLED" -> release(item).then(Mono.error(rejection(item)));
      case "CANCELLING" ->
          migration(item, true)
              .onErrorMap(error -> pending(item.id(), error))
              .flatMap(result -> finish(item, result, frame));
      case "PENDING" ->
          reserve(item)
              .then(migration(item, false))
              .onErrorResume(
                  error -> {
                    var domain = domain(error);
                    if (!REJECTED.contains(domain.getStatus()))
                      return Mono.error(pending(item.id()));
                    return cancelling(item, domain).flatMap(current -> migration(current, true));
                  })
              .flatMap(result -> finish(item, result, frame));
      default -> Mono.error(TypeDeletionIntentProof.corrupt());
    };
  }

  private Mono<Void> finish(IssueTypeDeletion item, IssueTypeMoveOutcome result, Frame frame) {
    if (result.getState() == IssueTypeMoveState.ISSUE_TYPE_MOVE_STATE_APPLIED)
      return complete(item, frame).flatMap(this::release).onErrorMap(e -> pending(item.id(), e));
    if (result.getState() == IssueTypeMoveState.ISSUE_TYPE_MOVE_STATE_CANCELLED)
      return cancelled(item).flatMap(saved -> release(saved).then(Mono.error(rejection(saved))));
    if (result.getState() == IssueTypeMoveState.ISSUE_TYPE_MOVE_STATE_REJECTED) {
      var error =
          new DomainException(
              status(result.getRejectionStatus()),
              result.getRejectionMessage(),
              result.getRejectionDetailsMap());
      if (REJECTED.contains(error.getStatus()))
        return cancelling(item, error).flatMap(current -> drive(current, frame));
    }
    return Mono.error(pending(item.id()));
  }

  private Mono<IssueTypeDeletion> cancelling(IssueTypeDeletion item, DomainException error) {
    return store.execute(
        s ->
            s.lock(item.projectId())
                .then(s.deletions().find(item.projectId(), item.id()))
                .switchIfEmpty(Mono.error(TypeDeletionIntentProof.corrupt()))
                .flatMap(saved -> s.deletions().requestCancellation(saved, error)));
  }

  private Mono<IssueTypeDeletion> complete(IssueTypeDeletion original, Frame frame) {
    return store.execute(
        s ->
            s.lock(original.projectId())
                .switchIfEmpty(Mono.error(missing()))
                .then(s.deletions().find(original.projectId(), original.id()))
                .switchIfEmpty(Mono.error(TypeDeletionIntentProof.corrupt()))
                .flatMap(
                    item -> {
                      if (item.state().equals("COMPLETED")) return Mono.just(item);
                      if (item.state().equals("CANCELLED"))
                        return Mono.error(TypeDeletionIntentProof.corrupt());
                      Mono<Void> authority =
                          frame == null ? Mono.empty() : own(s, frame, item).then();
                      return authority
                          .then(s.types().find(item.projectId(), item.source()))
                          .filter(
                              type ->
                                  type.generation().equals(item.sourceGeneration())
                                      && item.id().equals(type.pendingOperationId()))
                          .switchIfEmpty(Mono.error(changed()))
                          .then(
                              item.target() == null
                                  ? Mono.empty()
                                  : s.types()
                                      .find(item.projectId(), item.target())
                                      .filter(
                                          type ->
                                              type.generation().equals(item.targetGeneration())
                                                  && item.id().equals(type.pendingOperationId()))
                                      .switchIfEmpty(Mono.error(changed()))
                                      .then())
                          .then(s.deletions().deleteSource(item))
                          .flatMap(n -> n == 1 ? Mono.empty() : Mono.error(changed()))
                          .then(s.deletions().clearFence(item))
                          .then(s.types().syncLegacySettings(item.projectId(), item.actor()))
                          .then(s.deletions().terminal(item, "COMPLETED"))
                          .then(s.deletions().find(item.projectId(), item.id()));
                    }));
  }

  private Mono<IssueTypeDeletion> cancelled(IssueTypeDeletion original) {
    return store.execute(
        s ->
            s.lock(original.projectId())
                .then(s.deletions().find(original.projectId(), original.id()))
                .switchIfEmpty(Mono.error(TypeDeletionIntentProof.corrupt()))
                .flatMap(
                    item -> {
                      if (item.state().equals("COMPLETED"))
                        return Mono.error(TypeDeletionIntentProof.corrupt());
                      return s.deletions()
                          .clearFence(item)
                          .then(s.deletions().terminal(item, "CANCELLED"))
                          .then(s.deletions().find(item.projectId(), item.id()));
                    }));
  }

  private Mono<Void> release(IssueTypeDeletion item) {
    if (item.reservationReleased()) return Mono.empty();
    // Cancel возвращает прежний receipt, а после terminal source снимает только собственные fences.
    return migration(item, true)
        .flatMap(
            result -> {
              boolean applied =
                  result.getState() == IssueTypeMoveState.ISSUE_TYPE_MOVE_STATE_APPLIED;
              if (item.state().equals("COMPLETED") && !applied
                  || item.state().equals("CANCELLED")
                      && result.getState() != IssueTypeMoveState.ISSUE_TYPE_MOVE_STATE_CANCELLED)
                return Mono.error(TypeDeletionIntentProof.corrupt());
              return releaseWorkflow(item)
                  .then(
                      store.execute(
                          s ->
                              s.lock(item.projectId())
                                  .switchIfEmpty(Mono.error(missing()))
                                  .then(s.deletions().released(item))
                                  .then(
                                      s.operations()
                                          .closeExisting(
                                              item.projectId(), item.id(), "DELETE_TYPE"))));
            })
        .onErrorMap(error -> error instanceof DomainException ? error : pending(item.id()));
  }

  private Mono<Void> reserve(IssueTypeDeletion item) {
    return VerifiedTenantContext.current()
        .flatMap(
            c ->
                workflows.call(
                    UUID.fromString(c.tenantId()),
                    IssueTypeWorkflowReservationGrpc.getReserveMethod().getFullMethodName(),
                    "reserve",
                    new RpcContextSecurity.Policy(true, true),
                    ctx -> key(item, ctx),
                    (q, auth) ->
                        ReactorIssueTypeWorkflowReservationGrpc.newReactorStub(
                                reads.channel("workflow-service"))
                            .withDeadlineAfter(20, TimeUnit.SECONDS)
                            .withInterceptors(auth)
                            .reserve(q)))
        .then();
  }

  private Mono<Void> releaseWorkflow(IssueTypeDeletion item) {
    return VerifiedTenantContext.current()
        .flatMap(
            c ->
                workflows.call(
                    UUID.fromString(c.tenantId()),
                    IssueTypeWorkflowReservationGrpc.getReleaseMethod().getFullMethodName(),
                    "release",
                    new RpcContextSecurity.Policy(true, true),
                    ctx -> key(item, ctx),
                    (q, auth) ->
                        ReactorIssueTypeWorkflowReservationGrpc.newReactorStub(
                                reads.channel("workflow-service"))
                            .withDeadlineAfter(20, TimeUnit.SECONDS)
                            .withInterceptors(auth)
                            .release(q)))
        .then();
  }

  private Mono<IssueTypeMoveOutcome> migration(IssueTypeDeletion item, boolean cancel) {
    return VerifiedTenantContext.current()
        .flatMap(
            c ->
                issues.call(
                    UUID.fromString(c.tenantId()),
                    (cancel
                            ? IssueTypeIssueMigrationGrpc.getCancelMethod()
                            : IssueTypeIssueMigrationGrpc.getApplyMethod())
                        .getFullMethodName(),
                    cancel ? "cancel" : "apply",
                    new RpcContextSecurity.Policy(true, true),
                    ctx -> key(item, ctx),
                    (q, auth) -> {
                      var stub =
                          ReactorIssueTypeIssueMigrationGrpc.newReactorStub(
                                  reads.channel("issue-service"))
                              .withDeadlineAfter(90, TimeUnit.SECONDS)
                              .withInterceptors(auth);
                      return cancel ? stub.cancel(q) : stub.apply(q);
                    }));
  }

  private static IssueTypeDeletionKey key(
      IssueTypeDeletion item, ru.taska.api.b2b.v1.RequestContext ctx) {
    return IssueTypeDeletionKey.newBuilder()
        .setContext(ctx)
        .setHeader(ctx.getHeader())
        .setProjectId(item.projectId().toString())
        .setOperationId(item.id().toString())
        .build();
  }

  public Mono<IssueTypeDeletionIntent> intent(IssueTypeDeletionKey key) {
    UUID project = TenantProjectApi.uuid(key.getProjectId()),
        operation = TenantProjectApi.uuid(key.getOperationId());
    return VerifiedTenantContext.current()
        .flatMap(
            c -> {
              if (TypeOperationAuthority.recovery(c)) {
                TypeOperationAuthority.requireRecovery(c);
                return store.execute(s -> readIntent(s, project, operation));
              }
              return facts
                  .currentForRpc(
                      "write",
                      IssueTypeDeletionJournalGrpc.getGetIntentMethod().getFullMethodName())
                  .flatMap(
                      f ->
                          store.execute(
                              s ->
                                  api.typeRead(s, f, project)
                                      .then(s.deletions().find(project, operation))
                                      .switchIfEmpty(Mono.error(missing()))
                                      .flatMap(item -> own(s, f, item))
                                      .then(readIntent(s, project, operation))));
            });
  }

  private Mono<IssueTypeDeletionIntent> readIntent(
      TenantProjectStore.Session s, UUID project, UUID operation) {
    return s.deletions()
        .find(project, operation)
        .switchIfEmpty(Mono.error(missing()))
        .flatMap(
            item ->
                s.operations()
                    .find(project, operation)
                    .filter(
                        gate ->
                            gate.getKind().equals("DELETE_TYPE")
                                && (Set.of("COMPLETED", "CANCELLED").contains(item.state())
                                    || gate.getActive()))
                    .switchIfEmpty(Mono.error(TypeDeletionIntentProof.corrupt()))
                    .then(ProjectTypeAuthority.proof(s, project, operation, item.actor()))
                    .map(
                        proof -> {
                          var saved = item.toProto().toBuilder().setSavedAuthority(proof).build();
                          TypeDeletionIntentProof.validate(saved);
                          return saved;
                        }));
  }

  public Mono<Void> recover(UUID project, UUID operation) {
    return VerifiedTenantContext.current()
        .flatMap(
            c -> {
              TypeOperationAuthority.requireRecovery(c);
              return store
                  .execute(
                      s ->
                          s.lock(project)
                              .switchIfEmpty(Mono.error(missing()))
                              .then(s.deletions().find(project, operation))
                              .switchIfEmpty(Mono.error(missing()))
                              .flatMap(
                                  item ->
                                      item.state().equals("PENDING")
                                          ? s.deletions()
                                              .requestCancellation(
                                                  item,
                                                  new DomainException(
                                                      DomainStatus.ABORTED,
                                                      "TYPE_DELETION_CANCELLED"))
                                          : Mono.just(item)))
                  .flatMap(
                      item ->
                          Set.of("COMPLETED", "CANCELLED").contains(item.state())
                              ? release(item)
                              : migration(item, true).flatMap(result -> finish(item, result, null)))
                  .onErrorResume(
                      DomainException.class,
                      error ->
                          store
                              .execute(s -> s.deletions().cancelledAndReleased(project, operation))
                              .flatMap(done -> done ? Mono.empty() : Mono.error(error)));
            });
  }

  private static boolean same(
      IssueTypeDeletion item,
      String source,
      String target,
      Map<String, String> mappings,
      UUID expected) {
    return item.source().equals(source) && item.matches(target, mappings, expected);
  }

  private static void validate(
      String source, String target, Map<String, String> mappings, UUID expected) {
    if (!source.matches("[A-Z][A-Z0-9_]{1,31}"))
      throw new DomainException(DomainStatus.INVALID_ARGUMENT, "INVALID_ISSUE_TYPE");
    if (target != null && (target.equals(source) || !target.matches("[A-Z][A-Z0-9_]{1,31}")))
      throw new DomainException(DomainStatus.INVALID_ARGUMENT, "ISSUE_TYPE_TARGET_INVALID");
    if (target == null && (!mappings.isEmpty() || expected != null))
      throw new DomainException(DomainStatus.INVALID_ARGUMENT, "MOVE_ISSUES_TO_REQUIRED");
    if (mappings.entrySet().stream()
        .anyMatch(
            e ->
                !e.getKey().matches("[A-Z][A-Z0-9_]{1,63}")
                    || !e.getValue().matches("[A-Z][A-Z0-9_]{1,63}")))
      throw new DomainException(DomainStatus.INVALID_ARGUMENT, "INVALID_STATUS_MAPPING");
  }

  private static DomainException rejection(IssueTypeDeletion item) {
    return new DomainException(
        item.errorStatus() == null ? DomainStatus.ABORTED : status(item.errorStatus()),
        item.errorMessage() == null ? "TYPE_DELETION_CANCELLED" : item.errorMessage(),
        item.errorDetails());
  }

  private static DomainStatus status(String value) {
    try {
      return DomainStatus.valueOf(value);
    } catch (IllegalArgumentException error) {
      throw TypeDeletionIntentProof.corrupt();
    }
  }

  private static DomainException domain(Throwable error) {
    if (error instanceof DomainException d) return d;
    if (error instanceof io.grpc.StatusRuntimeException grpc)
      return new DomainException(
          status(grpc.getStatus().getCode().name()),
          grpc.getStatus().getDescription() == null
              ? "TYPE_DELETION_UNAVAILABLE"
              : grpc.getStatus().getDescription(),
          GrpcErrorDetails.decode(grpc.getTrailers()));
    return new DomainException(DomainStatus.UNAVAILABLE, "TYPE_DELETION_UNAVAILABLE");
  }

  private static DomainException missing() {
    return new DomainException(DomainStatus.NOT_FOUND, "ISSUE_TYPE_NOT_FOUND");
  }

  private static DomainException changed() {
    return new DomainException(
        DomainStatus.ABORTED, "ISSUE_TYPE_CHANGED", Map.of("reason", "ISSUE_TYPE_CHANGED"));
  }

  private static DomainException busy() {
    return new DomainException(
        DomainStatus.ABORTED,
        "ISSUE_TYPE_OPERATION_PENDING",
        Map.of("reason", "ISSUE_TYPE_OPERATION_PENDING"));
  }

  private static DomainException pending(UUID id) {
    return new DomainException(
        DomainStatus.UNAVAILABLE,
        "ISSUE_TYPE_DELETION_PENDING",
        Map.of("reason", "ISSUE_TYPE_DELETION_PENDING", "operationId", id.toString()));
  }

  private static DomainException pending(UUID id, Throwable cause) {
    var error = pending(id);
    error.initCause(cause);
    return error;
  }
}
