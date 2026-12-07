package ru.taska.issuestorage;

import java.time.Clock;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.ErrorCode;
import ru.taska.api.registry.v1.IssueTypeDeletionIntent;
import ru.taska.api.registry.v1.IssueTypeDeletionJournalGrpc;
import ru.taska.api.registry.v1.IssueTypeDeletionKey;
import ru.taska.api.registry.v1.IssueTypeIssueMigrationGrpc;
import ru.taska.api.registry.v1.IssueTypeMoveOutcome;
import ru.taska.api.registry.v1.IssueTypeWorkflowReservationGrpc;
import ru.taska.api.registry.v1.ReactorIssueTypeDeletionJournalGrpc;
import ru.taska.api.registry.v1.ReactorIssueTypeWorkflowReservationGrpc;
import ru.taska.capability.CapabilityFacts;
import ru.taska.capability.ManagedDomainReads;
import ru.taska.capability.ProjectAccessClient;
import ru.taska.capability.TenantDecisionFacts;
import ru.taska.capability.TypeDeletionIntentProof;
import ru.taska.capability.TypeOperationAuthority;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.quota.SignedQuotaClient;
import ru.taska.security.tenant.RpcContextSecurity;
import ru.taska.security.tenant.VerifiedTenantContext;

/** Primary/ACL и RPC журналов проверяются до начала локальной транзакции переноса. */
public final class TenantTypeMigrationApi {
  private final TenantTypeMigrationStore store;
  private final TenantDecisionFacts facts;
  private final ManagedDomainReads reads;
  private final ProjectAccessClient access;
  private final SignedQuotaClient projects, workflows;

  public TenantTypeMigrationApi(
      TenantTypeMigrationStore store,
      TenantDecisionFacts facts,
      ManagedDomainReads reads,
      RpcContextSecurity security) {
    this.store = store;
    this.facts = facts;
    this.reads = reads;
    access = new ProjectAccessClient(reads, security, "issue-service");
    projects =
        new SignedQuotaClient(security, Clock.systemUTC(), "issue-service", "project-service");
    workflows =
        new SignedQuotaClient(security, Clock.systemUTC(), "issue-service", "workflow-service");
  }

  public Mono<IssueTypeMoveOutcome> execute(IssueTypeDeletionKey key, boolean cancel) {
    return VerifiedTenantContext.current()
        .flatMap(
            c -> {
              boolean recovery = TypeOperationAuthority.recovery(c);
              if (recovery) {
                TypeOperationAuthority.requireRecovery(c);
                if (!cancel)
                  return Mono.error(
                      new DomainException(
                          DomainStatus.PERMISSION_DENIED, "TYPE_RECOVERY_CANNOT_ADMIT"));
              }
              return intent(key)
                  .flatMap(
                      saved -> {
                        TypeDeletionIntentProof.validate(saved);
                        TypeOperationAuthority.requireTenant(c, saved.getSavedAuthority());
                        if (!saved.getProjectId().equals(key.getProjectId())
                            || !saved.getOperationId().equals(key.getOperationId()))
                          return Mono.error(TypeDeletionIntentProof.corrupt());
                        if (recovery) return store.cancel(saved);
                        String rpc =
                            (cancel
                                    ? IssueTypeIssueMigrationGrpc.getCancelMethod()
                                    : IssueTypeIssueMigrationGrpc.getApplyMethod())
                                .getFullMethodName();
                        return facts
                            .currentForRpc("write", rpc)
                            .flatMap(
                                frame -> {
                                  TypeOperationAuthority.requireOriginal(
                                      frame.context(), saved.getSavedAuthority());
                                  UUID project = TypeDeletionIntentProof.id(saved.getProjectId());
                                  return access
                                      .check(project)
                                      .flatMap(
                                          role -> {
                                            if (!role.hasProjectArchived())
                                              return Mono.error(
                                                  new DomainException(
                                                      DomainStatus.UNAVAILABLE,
                                                      "ARCHIVE_AUTHORITY_REQUIRED"));
                                            var actual =
                                                switch (role.getRole()) {
                                                  case PROJECT_ROLE_ADMIN ->
                                                      CapabilityFacts.ProjectRole.ADMIN;
                                                  case PROJECT_ROLE_MEMBER ->
                                                      CapabilityFacts.ProjectRole.MEMBER;
                                                  case PROJECT_ROLE_VIEWER ->
                                                      CapabilityFacts.ProjectRole.VIEWER;
                                                  default -> CapabilityFacts.ProjectRole.NONE;
                                                };
                                            var target =
                                                new CapabilityFacts.Target(
                                                    UUID.fromString(c.tenantId()),
                                                    project,
                                                    null,
                                                    TypeDeletionIntentProof.id(
                                                        saved.getOperationId()));
                                            return facts
                                                .acceptedType(
                                                    frame,
                                                    target,
                                                    actual,
                                                    role.getProjectArchived()
                                                        ? Set.of(ErrorCode.ERROR_CODE_INVALID_STATE)
                                                        : Set.of())
                                                .flatMap(
                                                    decision ->
                                                        cancel
                                                            ? store.cancel(saved)
                                                            : registry(saved)
                                                                .then(snapshot(saved))
                                                                .flatMap(
                                                                    valid ->
                                                                        store.apply(
                                                                            saved,
                                                                            valid,
                                                                            frame.until(),
                                                                            decision)));
                                          });
                                });
                      });
            });
  }

  private Mono<IssueTypeDeletionIntent> intent(IssueTypeDeletionKey key) {
    return VerifiedTenantContext.current()
        .flatMap(
            c ->
                projects.call(
                    UUID.fromString(c.tenantId()),
                    IssueTypeDeletionJournalGrpc.getGetIntentMethod().getFullMethodName(),
                    "getIntent",
                    new RpcContextSecurity.Policy(true, false),
                    ctx -> key.toBuilder().setContext(ctx).setHeader(ctx.getHeader()).build(),
                    (q, auth) ->
                        ReactorIssueTypeDeletionJournalGrpc.newReactorStub(
                                reads.channel("project-service"))
                            .withDeadlineAfter(5, TimeUnit.SECONDS)
                            .withInterceptors(auth)
                            .getIntent(q)));
  }

  private Mono<Void> registry(IssueTypeDeletionIntent saved) {
    // Терминальный replay опирается на неизменяемый receipt; старое поколение уже отсутствует.
    if (!saved.getState().equals("PENDING")) return Mono.empty();
    return access
        .types(TypeDeletionIntentProof.id(saved.getProjectId()))
        .flatMap(
            types -> {
              boolean source =
                  types.getItemsList().stream()
                      .anyMatch(
                          t ->
                              t.getCode().equals(saved.getSourceCode())
                                  && t.getGeneration().equals(saved.getSourceGeneration())
                                  && t.getPendingOperationId().equals(saved.getOperationId()));
              boolean target =
                  !saved.hasTargetCode()
                      || types.getItemsList().stream()
                          .anyMatch(
                              t ->
                                  t.getCode().equals(saved.getTargetCode())
                                      && t.getGeneration().equals(saved.getTargetGeneration())
                                      && t.getPendingOperationId().equals(saved.getOperationId()));
              return source && target
                  ? Mono.empty()
                  : Mono.error(new DomainException(DomainStatus.ABORTED, "ISSUE_TYPE_CHANGED"));
            });
  }

  private Mono<List<String>> snapshot(IssueTypeDeletionIntent saved) {
    if (!saved.hasTargetCode() || !saved.getState().equals("PENDING")) return Mono.just(List.of());
    return VerifiedTenantContext.current()
        .flatMap(
            c ->
                workflows.call(
                    UUID.fromString(c.tenantId()),
                    IssueTypeWorkflowReservationGrpc.getGetMethod().getFullMethodName(),
                    "get",
                    new RpcContextSecurity.Policy(true, false),
                    ctx ->
                        IssueTypeDeletionKey.newBuilder()
                            .setContext(ctx)
                            .setHeader(ctx.getHeader())
                            .setProjectId(saved.getProjectId())
                            .setOperationId(saved.getOperationId())
                            .build(),
                    (q, auth) ->
                        ReactorIssueTypeWorkflowReservationGrpc.newReactorStub(
                                reads.channel("workflow-service"))
                            .withDeadlineAfter(5, TimeUnit.SECONDS)
                            .withInterceptors(auth)
                            .get(q)))
        .map(
            pin -> {
              if (!pin.getProjectId().equals(saved.getProjectId())
                  || !pin.getOperationId().equals(saved.getOperationId())
                  || pin.getValidStatusKeysCount() == 0) throw TypeDeletionIntentProof.corrupt();
              TypeDeletionIntentProof.id(pin.getWorkflowId());
              return pin.getValidStatusKeysList();
            });
  }
}
