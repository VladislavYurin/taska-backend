package ru.taska.issuestorage;

import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import org.springframework.r2dbc.core.DatabaseClient;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import ru.taska.api.registry.v1.IssueTypeDeletionIntent;
import ru.taska.api.registry.v1.IssueTypeMoveOutcome;
import ru.taska.api.registry.v1.IssueTypeMoveState;
import ru.taska.capability.CapabilityEvaluator;
import ru.taska.capability.TypeDeletionIntentProof;
import ru.taska.capability.TypeOperationAuthority;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.r2dbc.TenantTransactionExecutor;
import ru.taska.security.tenant.VerifiedTenantContext;
import tools.jackson.databind.ObjectMapper;

/** Все issue, версии, история, outbox, fences и receipt меняются одной локальной транзакцией. */
public final class TenantTypeMigrationStore {
  private record Row(
      UUID id, int version, String key, String status, UUID assignee, UUID reporter) {}

  private final TenantTransactionExecutor transactions;
  private final ObjectMapper json;
  private final Clock clock;

  public TenantTypeMigrationStore(
      TenantTransactionExecutor transactions, ObjectMapper json, Clock clock) {
    this.transactions = transactions;
    this.json = json;
    this.clock = clock;
  }

  Mono<IssueTypeMoveOutcome> apply(
      IssueTypeDeletionIntent intent,
      List<String> valid,
      Instant until,
      CapabilityEvaluator.Decision decision) {
    TypeDeletionIntentProof.validate(intent);
    return VerifiedTenantContext.current()
        .flatMap(
            c -> {
              TypeOperationAuthority.requireOriginal(c, intent.getSavedAuthority());
              UUID tenant = UUID.fromString(c.tenantId()), project = id(intent.getProjectId());
              return transactions.execute(
                  db ->
                      TypeMigrationFence.lockProject(db, tenant, project, true)
                          .then(
                              Mono.defer(
                                  () -> {
                                    if (until == null
                                        || !clock.instant().isBefore(until)
                                        || decision == null
                                        || !decision.capability().getAllowed())
                                      return Mono.error(
                                          new DomainException(
                                              DomainStatus.UNAVAILABLE,
                                              "CURRENT_TYPE_AUTHORITY_REQUIRED"));
                                    return receipt(db, tenant, intent)
                                        .switchIfEmpty(
                                            Mono.defer(
                                                () -> {
                                                  if (!intent.getState().equals("PENDING"))
                                                    return Mono.error(stateChanged());
                                                  if (!intent.hasTargetCode())
                                                    return db.sql(
                                                            "SELECT count(*) AS n FROM taska.issues"
                                                                + " WHERE tenant_id=:t AND"
                                                                + " project_id=:p AND"
                                                                + " issue_type=:source AND"
                                                                + " deleted_at IS NULL")
                                                        .bind("t", tenant)
                                                        .bind("p", project)
                                                        .bind("source", intent.getSourceCode())
                                                        .map((r, m) -> r.get("n", Long.class))
                                                        .one()
                                                        .flatMap(
                                                            count ->
                                                                count > 0
                                                                    ? Mono.error(
                                                                        new DomainException(
                                                                            DomainStatus
                                                                                .FAILED_PRECONDITION,
                                                                            "ISSUE_TYPE_IN_USE",
                                                                            Map.of(
                                                                                "reason",
                                                                                "ISSUE_TYPE_IN_USE",
                                                                                "issueCount",
                                                                                count.toString())))
                                                                    : insertReceipt(
                                                                            db, tenant, intent,
                                                                            "APPLIED", 0)
                                                                        .flatMap(
                                                                            outcome ->
                                                                                fence(
                                                                                        db, tenant,
                                                                                        intent)
                                                                                    .thenReturn(
                                                                                        outcome)));
                                                  if (valid.isEmpty())
                                                    return Mono.error(
                                                        TypeDeletionIntentProof.corrupt());
                                                  if (!valid.containsAll(
                                                      intent.getStatusMappingsMap().values()))
                                                    return Mono.error(
                                                        new DomainException(
                                                            DomainStatus.INVALID_ARGUMENT,
                                                            "ISSUE_TYPE_STATUS_MAPPING_INVALID",
                                                            Map.of(
                                                                "reason",
                                                                "ISSUE_TYPE_STATUS_MAPPING_INVALID",
                                                                "targetStatusKeys",
                                                                String.join(",", valid))));
                                                  return rows(db, tenant, intent)
                                                      .flatMap(
                                                          rows -> {
                                                            if (rows.size() > 5000)
                                                              return Mono.error(
                                                                  new DomainException(
                                                                      DomainStatus
                                                                          .FAILED_PRECONDITION,
                                                                      "WORKFLOW_MIGRATION_LIMIT",
                                                                      Map.of(
                                                                          "reason",
                                                                          "WORKFLOW_MIGRATION_LIMIT",
                                                                          "limit",
                                                                          "5000")));
                                                            var unmapped = new TreeSet<String>();
                                                            for (var row : rows)
                                                              if (!valid.contains(
                                                                  intent
                                                                      .getStatusMappingsMap()
                                                                      .getOrDefault(
                                                                          row.status(),
                                                                          row.status())))
                                                                unmapped.add(row.status());
                                                            if (!unmapped.isEmpty())
                                                              return Mono.error(
                                                                  new DomainException(
                                                                      DomainStatus
                                                                          .FAILED_PRECONDITION,
                                                                      "ISSUE_STATUSES_UNMAPPED",
                                                                      Map.of(
                                                                          "reason",
                                                                          "ISSUE_STATUSES_UNMAPPED",
                                                                          "statusKeys",
                                                                          String.join(
                                                                              ",", unmapped),
                                                                          "targetStatusKeys",
                                                                          String.join(
                                                                              ",", valid))));
                                                            return insertReceipt(
                                                                    db,
                                                                    tenant,
                                                                    intent,
                                                                    "APPLIED",
                                                                    rows.size())
                                                                .flatMap(
                                                                    outcome ->
                                                                        fence(db, tenant, intent)
                                                                            .thenMany(
                                                                                Flux.fromIterable(
                                                                                    rows))
                                                                            .concatMap(
                                                                                row ->
                                                                                    move(
                                                                                        db, tenant,
                                                                                        intent,
                                                                                        row))
                                                                            .then(
                                                                                Mono.just(
                                                                                    outcome)));
                                                          });
                                                }))
                                        .flatMap(
                                            outcome ->
                                                audit(db, tenant, intent, c, decision)
                                                    .thenReturn(outcome));
                                  })));
            });
  }

  Mono<IssueTypeMoveOutcome> cancel(IssueTypeDeletionIntent intent) {
    TypeDeletionIntentProof.validate(intent);
    return VerifiedTenantContext.current()
        .flatMap(
            c -> {
              TypeOperationAuthority.requireTenant(c, intent.getSavedAuthority());
              if (TypeOperationAuthority.recovery(c)) TypeOperationAuthority.requireRecovery(c);
              else TypeOperationAuthority.requireOriginal(c, intent.getSavedAuthority());
              UUID tenant = UUID.fromString(c.tenantId()), project = id(intent.getProjectId());
              return transactions.execute(
                  db ->
                      TypeMigrationFence.lockProject(db, tenant, project, true)
                          .then(receipt(db, tenant, intent))
                          .switchIfEmpty(
                              Mono.defer(
                                  () -> {
                                    if (!Set.of("CANCELLING", "CANCELLED")
                                        .contains(intent.getState()))
                                      return Mono.error(stateChanged());
                                    return insertReceipt(db, tenant, intent, "CANCELLED", 0);
                                  }))
                          .flatMap(
                              outcome -> {
                                boolean applied =
                                    outcome.getState()
                                        == IssueTypeMoveState.ISSUE_TYPE_MOVE_STATE_APPLIED;
                                if (intent.getState().equals("COMPLETED") && !applied
                                    || intent.getState().equals("CANCELLED") && applied)
                                  return Mono.error(TypeDeletionIntentProof.corrupt());
                                if (!Set.of("COMPLETED", "CANCELLED").contains(intent.getState()))
                                  return Mono.just(outcome);
                                return db.sql(
                                        "UPDATE taska.type_migration_fences SET active=false WHERE"
                                            + " tenant_id=:t AND project_id=:p AND operation_id=:o")
                                    .bind("t", tenant)
                                    .bind("p", project)
                                    .bind("o", id(intent.getOperationId()))
                                    .then()
                                    .thenReturn(outcome);
                              }));
            });
  }

  private Mono<IssueTypeMoveOutcome> receipt(
      DatabaseClient db, UUID tenant, IssueTypeDeletionIntent intent) {
    return db.sql(
            "SELECT project_id,command_hash,state,moved_count FROM taska.type_migration_receipts"
                + " WHERE tenant_id=:t AND operation_id=:o")
        .bind("t", tenant)
        .bind("o", id(intent.getOperationId()))
        .map(
            (r, m) -> {
              if (!id(intent.getProjectId()).equals(r.get("project_id", UUID.class))
                  || !TypeDeletionIntentProof.fingerprint(intent)
                      .equals(r.get("command_hash", String.class)))
                throw TypeDeletionIntentProof.corrupt();
              return outcome(r.get("state", String.class), r.get("moved_count", Long.class));
            })
        .one();
  }

  private Mono<IssueTypeMoveOutcome> insertReceipt(
      DatabaseClient db, UUID tenant, IssueTypeDeletionIntent intent, String state, long count) {
    var proof = intent.getSavedAuthority();
    var sql =
        db.sql(
                """
INSERT INTO taska.type_migration_receipts(tenant_id,operation_id,project_id,source_code,source_generation,
  target_code,target_generation,command_hash,actor_user_id,grant_id,grant_generation,actor_auth_version,membership_version,operation_fence,state,moved_count)
VALUES(:t,:o,:p,:source,:sourceGeneration,:target,:targetGeneration,:hash,:actor,:grant,:grantGeneration,:auth,:membership,:fence,:state,:count)
""")
            .bind("t", tenant)
            .bind("o", id(intent.getOperationId()))
            .bind("p", id(intent.getProjectId()))
            .bind("source", intent.getSourceCode())
            .bind("sourceGeneration", id(intent.getSourceGeneration()))
            .bind("hash", TypeDeletionIntentProof.fingerprint(intent))
            .bind("actor", id(intent.getActorUserId()))
            .bind("auth", Long.parseLong(proof.getActorAuthVersion()))
            .bind("membership", Long.parseLong(proof.getMembershipVersion()))
            .bind("fence", proof.getOperationFence())
            .bind("state", state)
            .bind("count", count);
    sql =
        intent.hasTargetCode()
            ? sql.bind("target", intent.getTargetCode())
                .bind("targetGeneration", id(intent.getTargetGeneration()))
            : sql.bindNull("target", String.class).bindNull("targetGeneration", UUID.class);
    sql =
        proof.hasGrantId()
            ? sql.bind("grant", id(proof.getGrantId()))
                .bind("grantGeneration", Long.parseLong(proof.getGrantGeneration()))
            : sql.bindNull("grant", UUID.class).bindNull("grantGeneration", Long.class);
    return sql.then().thenReturn(outcome(state, count));
  }

  private Mono<Void> fence(DatabaseClient db, UUID tenant, IssueTypeDeletionIntent intent) {
    var codes =
        intent.hasTargetCode()
            ? List.of(intent.getSourceCode(), intent.getTargetCode())
            : List.of(intent.getSourceCode());
    return TypeMigrationFence.requireFree(db, tenant, id(intent.getProjectId()), codes)
        .thenMany(Flux.fromIterable(codes))
        .concatMap(
            code ->
                db.sql(
                        """
INSERT INTO taska.type_migration_fences(tenant_id,project_id,issue_type,operation_id,generation,active)
VALUES(:t,:p,:code,:o,:g,true) ON CONFLICT(tenant_id,project_id,issue_type)
DO UPDATE SET operation_id=EXCLUDED.operation_id,generation=EXCLUDED.generation,active=true
WHERE NOT taska.type_migration_fences.active
""")
                    .bind("t", tenant)
                    .bind("p", id(intent.getProjectId()))
                    .bind("code", code)
                    .bind("o", id(intent.getOperationId()))
                    .bind(
                        "g",
                        id(
                            code.equals(intent.getSourceCode())
                                ? intent.getSourceGeneration()
                                : intent.getTargetGeneration()))
                    .fetch()
                    .rowsUpdated()
                    .flatMap(n -> n == 1 ? Mono.empty() : Mono.error(stateChanged())))
        .then();
  }

  private Mono<List<Row>> rows(DatabaseClient db, UUID tenant, IssueTypeDeletionIntent intent) {
    return db.sql(
            "SELECT id,version,issue_key,status_key,assignee_id,reporter_id FROM taska.issues WHERE"
                + " tenant_id=:t AND project_id=:p AND issue_type=:source AND deleted_at IS NULL"
                + " ORDER BY id LIMIT 5001 FOR UPDATE")
        .bind("t", tenant)
        .bind("p", id(intent.getProjectId()))
        .bind("source", intent.getSourceCode())
        .map(
            (r, m) ->
                new Row(
                    r.get("id", UUID.class),
                    r.get("version", Integer.class),
                    r.get("issue_key", String.class),
                    r.get("status_key", String.class),
                    r.get("assignee_id", UUID.class),
                    r.get("reporter_id", UUID.class)))
        .all()
        .collectList();
  }

  private Mono<Void> move(DatabaseClient db, UUID tenant, IssueTypeDeletionIntent intent, Row row) {
    if (row.version() == Integer.MAX_VALUE)
      return Mono.error(
          new DomainException(DomainStatus.RESOURCE_EXHAUSTED, "ISSUE_VERSION_EXHAUSTED"));
    String status = intent.getStatusMappingsMap().getOrDefault(row.status(), row.status());
    var payload =
        json.createObjectNode()
            .put("issueId", row.id().toString())
            .put("projectId", intent.getProjectId())
            .put("issueKey", row.key())
            .put("version", row.version() + 1)
            .put("actorUserId", intent.getActorUserId())
            .put("oldIssueType", intent.getSourceCode())
            .put("newIssueType", intent.getTargetCode())
            .put("issueType", intent.getTargetCode())
            .put("oldStatusKey", row.status())
            .put("newStatusKey", status)
            .put("statusKey", status)
            .put("reason", "ISSUE_TYPE_DELETED");
    if (row.assignee() != null) payload.put("assigneeId", row.assignee().toString());
    if (row.reporter() != null) payload.put("reporterId", row.reporter().toString());
    var attribution = action.GrpcActionContext.read(intent.getOriginalHeader());
    if (attribution.channel() != null) payload.put("actionChannel", attribution.channel().name());
    var now = clock.instant().atOffset(java.time.ZoneOffset.UTC);
    return db.sql(
            "SELECT user_id FROM taska.issue_watchers WHERE tenant_id=:t AND issue_id=:i ORDER BY"
                + " user_id")
        .bind("t", tenant)
        .bind("i", row.id())
        .map((r, m) -> r.get("user_id", UUID.class).toString())
        .all()
        .collectList()
        .flatMap(
            watchers -> {
              payload.set("watcherIds", json.valueToTree(watchers));
              String body = json.writeValueAsString(payload);
              return db.sql(
                      "UPDATE taska.issues SET"
                          + " issue_type=:target,status_key=:status,version=version+1,updated_at=:now"
                          + " WHERE tenant_id=:t AND project_id=:p AND id=:i AND version=:v AND"
                          + " issue_type=:source AND deleted_at IS NULL")
                  .bind("target", intent.getTargetCode())
                  .bind("status", status)
                  .bind("now", now)
                  .bind("t", tenant)
                  .bind("p", id(intent.getProjectId()))
                  .bind("i", row.id())
                  .bind("v", row.version())
                  .bind("source", intent.getSourceCode())
                  .fetch()
                  .rowsUpdated()
                  .flatMap(n -> n == 1 ? Mono.empty() : Mono.error(stateChanged()))
                  .then(
                      db.sql(
                              "INSERT INTO"
                                  + " taska.issue_history(tenant_id,issue_id,event_type,actor_user_id,occurred_at,payload)"
                                  + " VALUES(:t,:i,'UPDATED',:a,:now,CAST(:body AS jsonb))")
                          .bind("t", tenant)
                          .bind("i", row.id())
                          .bind("a", id(intent.getActorUserId()))
                          .bind("now", now)
                          .bind("body", body)
                          .then())
                  .then(
                      db.sql(
                              "INSERT INTO"
                                  + " taska.outbox_events(tenant_id,aggregate_type,aggregate_id,event_type,payload,scope_kind,aggregate_version,schema_version,request_id,operation_id)"
                                  + " VALUES(:t,'ISSUE',:i,'IssueUpdated',CAST(:body AS"
                                  + " jsonb),'TENANT',:v,1,:request,:o)")
                          .bind("t", tenant)
                          .bind("i", row.id())
                          .bind("body", body)
                          .bind("v", (long) row.version() + 1)
                          .bind("request", intent.getOriginalHeader().getRequestId())
                          .bind("o", id(intent.getOperationId()))
                          .then());
            });
  }

  private Mono<Void> audit(
      DatabaseClient db,
      UUID tenant,
      IssueTypeDeletionIntent intent,
      VerifiedTenantContext c,
      CapabilityEvaluator.Decision decision) {
    if (!decision.auditRequired()) return Mono.empty();
    return db.sql(
            "INSERT INTO"
                + " taska.issue_authorization_audit(tenant_id,actor_id,project_id,issue_id,action,request_id,bypassed)"
                + " VALUES(:t,:a,:p,NULL,:action,:r,CAST(:b AS jsonb))")
        .bind("t", tenant)
        .bind("a", id(c.actorId()))
        .bind("p", id(intent.getProjectId()))
        .bind("action", c.action())
        .bind("r", c.requestId())
        .bind(
            "b",
            json.writeValueAsString(
                decision.bypassedRestrictions().stream().map(Enum::name).toList()))
        .then();
  }

  private static IssueTypeMoveOutcome outcome(String state, long count) {
    return IssueTypeMoveOutcome.newBuilder()
        .setState(
            state.equals("APPLIED")
                ? IssueTypeMoveState.ISSUE_TYPE_MOVE_STATE_APPLIED
                : IssueTypeMoveState.ISSUE_TYPE_MOVE_STATE_CANCELLED)
        .setMovedCount(count)
        .build();
  }

  private static UUID id(String value) {
    return TypeDeletionIntentProof.id(value);
  }

  private static DomainException stateChanged() {
    return new DomainException(
        DomainStatus.ABORTED, "ISSUE_TYPE_CHANGED", Map.of("reason", "ISSUE_TYPE_CHANGED"));
  }
}
