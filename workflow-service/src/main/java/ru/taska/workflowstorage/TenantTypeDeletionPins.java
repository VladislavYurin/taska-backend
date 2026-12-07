package ru.taska.workflowstorage;

import java.time.Clock;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import reactor.core.publisher.Mono;
import ru.taska.api.registry.v1.IssueTypeDeletionIntent;
import ru.taska.api.registry.v1.IssueTypeDeletionJournalGrpc;
import ru.taska.api.registry.v1.IssueTypeDeletionKey;
import ru.taska.api.registry.v1.IssueTypeMoveWorkflowSnapshot;
import ru.taska.api.registry.v1.IssueTypeWorkflowReservationGrpc;
import ru.taska.api.registry.v1.ReactorIssueTypeDeletionJournalGrpc;
import ru.taska.capability.ManagedDomainReads;
import ru.taska.capability.TenantDecisionFacts;
import ru.taska.capability.TypeDeletionIntentProof;
import ru.taska.capability.TypeOperationAuthority;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.quota.SignedQuotaClient;
import ru.taska.security.tenant.RpcContextSecurity;
import ru.taska.security.tenant.VerifiedTenantContext;

/** Snapshot собственного графа; постоянное закрытие защищает от позднего Reserve. */
public final class TenantTypeDeletionPins {
  public enum Mode {
    RESERVE,
    GET,
    RELEASE
  }

  private final TenantWorkflowStore store;
  private final TenantWorkflowApi api;
  private final TenantDecisionFacts facts;
  private final ManagedDomainReads reads;
  private final SignedQuotaClient projects;

  public TenantTypeDeletionPins(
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

  public Mono<IssueTypeMoveWorkflowSnapshot> execute(IssueTypeDeletionKey key, Mode mode) {
    return VerifiedTenantContext.current()
        .flatMap(
            c -> {
              boolean recovery = TypeOperationAuthority.recovery(c);
              if (recovery) {
                TypeOperationAuthority.requireRecovery(c);
                if (mode != Mode.RELEASE)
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
                        if (recovery) return work(saved, null, mode);
                        String rpc =
                            switch (mode) {
                              case RESERVE ->
                                  IssueTypeWorkflowReservationGrpc.getReserveMethod()
                                      .getFullMethodName();
                              case GET ->
                                  IssueTypeWorkflowReservationGrpc.getGetMethod()
                                      .getFullMethodName();
                              case RELEASE ->
                                  IssueTypeWorkflowReservationGrpc.getReleaseMethod()
                                      .getFullMethodName();
                            };
                        return facts
                            .currentForRpc("write", rpc)
                            .flatMap(
                                frame -> {
                                  TypeOperationAuthority.requireOriginal(
                                      frame.context(), saved.getSavedAuthority());
                                  return api.authorizeTypeOperation(
                                          frame,
                                          id(saved.getProjectId()),
                                          id(saved.getOperationId()))
                                      .flatMap(a -> work(saved, a, mode));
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

  private Mono<IssueTypeMoveWorkflowSnapshot> work(
      IssueTypeDeletionIntent intent, TenantWorkflowApi.Authorized a, Mode mode) {
    UUID project = id(intent.getProjectId()), operation = id(intent.getOperationId());
    String hash = TypeDeletionIntentProof.fingerprint(intent);
    return store.execute(
        s ->
            s.lockProject(project)
                .then(a == null ? Mono.empty() : api.auditTypeOperation(s, a))
                .then(
                    Mono.defer(
                        () -> {
                          if (mode == Mode.RELEASE) {
                            if (!Set.of("COMPLETED", "CANCELLED").contains(intent.getState()))
                              return Mono.error(changed());
                            return s.closeTypeDeletion(project, operation, hash, intent.getState())
                                .then(
                                    intent.getState().equals("COMPLETED")
                                        ? s.unbind(
                                                project,
                                                intent.getSourceCode(),
                                                id(intent.getSourceGeneration()))
                                            .then()
                                        : Mono.empty())
                                .then(s.releasePin(project, operation))
                                .thenReturn(IssueTypeMoveWorkflowSnapshot.getDefaultInstance());
                          }
                          return s.typeDeletionClosure(project, operation, hash)
                              .flatMap(
                                  closed -> Mono.<IssueTypeMoveWorkflowSnapshot>error(changed()))
                              .switchIfEmpty(
                                  Mono.defer(
                                      () -> {
                                        if (!intent.getState().equals("PENDING"))
                                          return Mono.error(changed());
                                        String code =
                                            intent.hasTargetCode()
                                                ? intent.getTargetCode()
                                                : intent.getSourceCode();
                                        UUID generation =
                                            id(
                                                intent.hasTargetCode()
                                                    ? intent.getTargetGeneration()
                                                    : intent.getSourceGeneration());
                                        return s.resolve(project, code, generation)
                                            .switchIfEmpty(
                                                Mono.error(
                                                    new DomainException(
                                                        DomainStatus.ABORTED,
                                                        "ISSUE_TYPES_CHANGED")))
                                            .flatMap(
                                                workflow ->
                                                    s.pin(project, operation)
                                                        .flatMap(
                                                            pin ->
                                                                !pin.released()
                                                                        && pin.workflow()
                                                                            .equals(workflow.id())
                                                                    ? Mono.just(pin)
                                                                    : Mono.error(changed()))
                                                        .switchIfEmpty(
                                                            mode == Mode.GET
                                                                ? Mono.error(changed())
                                                                : s.requireWritable(project)
                                                                    .then(
                                                                        s.pin(
                                                                            project,
                                                                            operation,
                                                                            workflow.id()))))
                                            .map(
                                                pin ->
                                                    IssueTypeMoveWorkflowSnapshot.newBuilder()
                                                        .setProjectId(project.toString())
                                                        .setOperationId(operation.toString())
                                                        .setWorkflowId(pin.workflow().toString())
                                                        .addAllValidStatusKeys(pin.keys())
                                                        .build());
                                      }));
                        })));
  }

  private static UUID id(String value) {
    return TypeDeletionIntentProof.id(value);
  }

  private static DomainException changed() {
    return new DomainException(DomainStatus.ABORTED, "ISSUE_TYPES_CHANGED");
  }
}
