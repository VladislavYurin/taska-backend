package ru.taska.workflowstorage;

import java.time.Clock;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import reactor.core.publisher.Mono;
import ru.taska.api.registry.v1.CreatedTypeBindingOutcome;
import ru.taska.api.registry.v1.IssueTypeCreationIntent;
import ru.taska.api.registry.v1.ProjectIssueTypeCreationJournalGrpc;
import ru.taska.api.registry.v1.ReactorProjectIssueTypeCreationJournalGrpc;
import ru.taska.api.registry.v1.TypeOperationKey;
import ru.taska.api.registry.v1.TypeOperationOutcome;
import ru.taska.api.registry.v1.TypeOperationState;
import ru.taska.api.registry.v1.WorkflowCreatedTypeBindingGrpc;
import ru.taska.capability.ManagedDomainReads;
import ru.taska.capability.TenantDecisionFacts;
import ru.taska.capability.TypeOperationAuthority;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.quota.SignedQuotaClient;
import ru.taska.security.tenant.RpcContextSecurity;
import ru.taska.security.tenant.VerifiedTenantContext;
import ru.taska.workflowstorage.TenantWorkflowStore.Receipt;

/** Привязка создаваемого типа по сохранённому intent владельца; RPC выполняются до SQL. */
public final class TenantCreatedTypeBinding {
  private final TenantWorkflowStore store;
  private final TenantWorkflowApi api;
  private final TenantDecisionFacts facts;
  private final ManagedDomainReads reads;
  private final SignedQuotaClient projects;

  public TenantCreatedTypeBinding(
      TenantWorkflowStore store,
      TenantWorkflowApi api,
      TenantDecisionFacts facts,
      ManagedDomainReads reads,
      RpcContextSecurity security) {
    this.store = store;
    this.api = api;
    this.facts = facts;
    this.reads = reads;
    projects =
        new SignedQuotaClient(security, Clock.systemUTC(), "workflow-service", "project-service");
  }

  public Mono<CreatedTypeBindingOutcome> execute(TypeOperationKey key, boolean cancel) {
    return Mono.defer(
        () -> {
          UUID project = id(key.getProjectId()), operation = id(key.getOperationId());
          return VerifiedTenantContext.current()
              .flatMap(
                  c -> {
                    boolean recovery = TypeOperationAuthority.recovery(c);
                    if (recovery) {
                      TypeOperationAuthority.requireRecovery(c);
                      if (!cancel) return Mono.error(denied());
                    }
                    return intent(key)
                        .flatMap(
                            saved -> {
                              if (!saved.getProjectId().equals(project.toString())
                                  || !saved.getOperationId().equals(operation.toString())
                                  || !saved
                                      .getActorUserId()
                                      .equals(saved.getSavedAuthority().getActorUserId()))
                                return Mono.error(corrupt());
                              TypeOperationAuthority.validate(saved.getSavedAuthority());
                              TypeOperationAuthority.requireTenant(c, saved.getSavedAuthority());
                              if (!saved
                                      .getProjectId()
                                      .equals(saved.getSavedAuthority().getProjectId())
                                  || !saved
                                      .getOperationId()
                                      .equals(saved.getSavedAuthority().getOperationId()))
                                return Mono.error(corrupt());
                              if (recovery) return apply(saved, null, true);
                              String rpc =
                                  (cancel
                                          ? WorkflowCreatedTypeBindingGrpc.getCancelMethod()
                                          : WorkflowCreatedTypeBindingGrpc.getApplyMethod())
                                      .getFullMethodName();
                              return facts
                                  .currentForRpc("write", rpc)
                                  .flatMap(
                                      frame -> {
                                        TypeOperationAuthority.requireOriginal(
                                            frame.context(), saved.getSavedAuthority());
                                        return api.authorizeTypeOperation(frame, project, operation)
                                            .flatMap(a -> apply(saved, a, cancel));
                                      });
                            });
                  });
        });
  }

  private Mono<IssueTypeCreationIntent> intent(TypeOperationKey key) {
    return VerifiedTenantContext.current()
        .flatMap(
            c ->
                projects.call(
                    UUID.fromString(c.tenantId()),
                    ProjectIssueTypeCreationJournalGrpc.getGetMethod().getFullMethodName(),
                    "get",
                    new RpcContextSecurity.Policy(true, false),
                    ctx ->
                        TypeOperationKey.newBuilder()
                            .setContext(ctx)
                            .setHeader(ctx.getHeader())
                            .setProjectId(key.getProjectId())
                            .setOperationId(key.getOperationId())
                            .build(),
                    (request, auth) ->
                        ReactorProjectIssueTypeCreationJournalGrpc.newReactorStub(
                                reads.channel("project-service"))
                            .withDeadlineAfter(5, TimeUnit.SECONDS)
                            .withInterceptors(auth)
                            .get(request)));
  }

  private Mono<CreatedTypeBindingOutcome> apply(
      IssueTypeCreationIntent saved, TenantWorkflowApi.Authorized authority, boolean cancel) {
    UUID project = id(saved.getProjectId()),
        operation = id(saved.getOperationId()),
        generation = id(saved.getGeneration());
    if (saved.getCode().isBlank()) return Mono.error(corrupt());
    return store
        .execute(
            s ->
                s.lockProject(project)
                    .then(authority == null ? Mono.empty() : api.auditTypeOperation(s, authority))
                    .then(s.receipt(project, operation))
                    .flatMap(
                        receipt -> {
                          if (!saved.getCode().equals(receipt.code())
                              || !generation.equals(receipt.generation()))
                            return Mono.error(corrupt());
                          if (receipt.state().equals("APPLIED")) {
                            if (saved.getState().equals("CANCELLED")) return Mono.error(corrupt());
                            if (cancel && saved.getState().equals("COMPLETED"))
                              return s.releasePin(project, operation).thenReturn(receipt);
                          } else if (!receipt.state().equals("CANCELLED")
                              || saved.getState().equals("COMPLETED")) return Mono.error(corrupt());
                          return Mono.just(receipt);
                        })
                    .switchIfEmpty(
                        Mono.defer(
                            () -> {
                              if (cancel) {
                                if (!saved.getState().equals("CANCELLING")
                                    && !saved.getState().equals("CANCELLED"))
                                  return Mono.error(pending());
                                var tombstone =
                                    new Receipt(
                                        operation,
                                        project,
                                        "CANCELLED",
                                        null,
                                        saved.getCode(),
                                        generation);
                                return authority == null
                                    ? s.cancelReceipt(tombstone, saved.getSavedAuthority())
                                    : s.recordReceipt(tombstone);
                              }
                              if (authority == null || !saved.getState().equals("PENDING"))
                                return Mono.error(pending());
                              Mono<TenantWorkflowStore.Workflow> selected =
                                  saved.hasWorkflowId()
                                      ? s.find(id(saved.getWorkflowId()))
                                      : s.resolve(
                                          project,
                                          saved.getFirstTypeCode(),
                                          id(saved.getFirstTypeGeneration()));
                              return s.requireWritable(project)
                                  .then(selected)
                                  .filter(w -> w.active() && w.project().equals(project))
                                  .switchIfEmpty(Mono.error(missing()))
                                  .flatMap(
                                      workflow ->
                                          s.bindings(java.util.List.of(project))
                                              .filter(b -> b.type().equals(saved.getCode()))
                                              .hasElements()
                                              .flatMap(
                                                  exists ->
                                                      exists
                                                          ? Mono.error(corrupt())
                                                          : s.pin(project, operation, workflow.id())
                                                              .then(
                                                                  s.bind(
                                                                      project,
                                                                      saved.getCode(),
                                                                      generation,
                                                                      workflow.id()))
                                                              .then(
                                                                  s.recordReceipt(
                                                                      new Receipt(
                                                                          operation,
                                                                          project,
                                                                          "APPLIED",
                                                                          workflow.id(),
                                                                          saved.getCode(),
                                                                          generation)))));
                            })))
        .map(
            receipt -> {
              var result =
                  CreatedTypeBindingOutcome.newBuilder()
                      .setOutcome(
                          TypeOperationOutcome.newBuilder()
                              .setState(
                                  receipt.state().equals("APPLIED")
                                      ? TypeOperationState.TYPE_OPERATION_STATE_APPLIED
                                      : TypeOperationState.TYPE_OPERATION_STATE_CANCELLED));
              if (receipt.workflow() != null) result.setWorkflowId(receipt.workflow().toString());
              return result.build();
            });
  }

  private static UUID id(String value) {
    try {
      UUID id = UUID.fromString(value);
      if (!id.toString().equals(value)) throw corrupt();
      return id;
    } catch (IllegalArgumentException error) {
      throw new DomainException(DomainStatus.INVALID_ARGUMENT, "Invalid operation identity");
    }
  }

  private static DomainException denied() {
    return new DomainException(DomainStatus.PERMISSION_DENIED, "TYPE_RECOVERY_CANNOT_ADMIT");
  }

  private static DomainException corrupt() {
    return new DomainException(DomainStatus.DATA_LOSS, "TYPE_BINDING_PROOF_INVALID");
  }

  private static DomainException missing() {
    return new DomainException(DomainStatus.NOT_FOUND, "TYPE_WORKFLOW_NOT_FOUND");
  }

  private static DomainException pending() {
    return new DomainException(DomainStatus.ABORTED, "TYPE_OPERATION_STATE_CHANGED");
  }
}
