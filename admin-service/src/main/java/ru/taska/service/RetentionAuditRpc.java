package ru.taska.service;

import com.google.protobuf.Empty;
import java.time.Instant;
import java.util.*;
import org.springframework.grpc.server.service.GrpcService;
import org.springframework.r2dbc.core.DatabaseClient;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.security.tenant.*;
import tools.jackson.databind.json.JsonMapper;

@GrpcService
public final class RetentionAuditRpc
    extends ReactorRetentionAuditServiceGrpc.RetentionAuditServiceImplBase {
  private static final JsonMapper JSON = JsonMapper.builder().build();
  private static final Set<String> EVENTS =
      Set.of(
          "RETENTION_HOLD",
          "RETENTION_REVIEW",
          "RETENTION_RELEASE",
          "RETENTION_DECISION",
          "RETENTION_APPLIED");
  private final DatabaseClient db;

  public RetentionAuditRpc(DatabaseClient db) {
    this.db = db;
  }

  @Override
  public Mono<Empty> append(Mono<RetentionReceipt> request) {
    return RpcContextBridge.inbound(
            RetentionAuthority.issuer(
                    "appendRetentionReceipt", "retention:audit", Set.of("tenant-service"))
                .then(request)
                .flatMap(this::record))
        .onErrorMap(
            e -> !(e instanceof io.grpc.StatusRuntimeException),
            e -> io.grpc.Status.FAILED_PRECONDITION.asRuntimeException());
  }

  Mono<Empty> record(RetentionReceipt r) {
    if (!EVENTS.contains(r.getEvent())
        || !r.getUnknownFields().asMap().isEmpty()
        || !r.getOwner().matches("[a-z-]{1,48}")
        || !r.getDataset().matches("[a-z_]{1,64}")
        || r.getSourceVersion() < 1
        || r.getPolicyVersion() < 1
        || r.getLegalBasisCount() < 1
        || r.getLegalBasisCount() > 16
        || r.getLegalBasisList().stream().anyMatch(x -> !x.matches("[A-Z0-9_]{1,64}"))
        || !Set.of("ACTIVE", "RESOLVED", "ANONYMIZE", "ERASE", "RESTRICT")
            .contains(r.getDisposition()))
      return Mono.error(io.grpc.Status.INVALID_ARGUMENT.asRuntimeException());
    UUID id = UUID.fromString(r.getId()),
        actor = UUID.fromString(r.getActorId()),
        decision = UUID.fromString(r.getDecisionId()),
        caseId = UUID.fromString(r.getCaseId()),
        subject = UUID.fromString(r.getSubjectId()),
        record = UUID.fromString(r.getRecordId());
    var details = new LinkedHashMap<String, Object>();
    details.put("caseId", caseId);
    details.put("policyVersion", r.getPolicyVersion());
    details.put(
        "recordRefs",
        List.of(
            Map.of(
                "owner",
                r.getOwner(),
                "dataset",
                r.getDataset(),
                "subjectId",
                subject,
                "recordId",
                record)));
    details.put("sourceFactVersion", r.getSourceVersion());
    details.put("startEventAt", Instant.parse(r.getStartEventAt()).toString());
    boolean hold = Set.of("ACTIVE", "RESOLVED").contains(r.getDisposition());
    if (hold) details.put("holdIds", List.of(decision));
    details.put(
        hold ? "operationalUntil" : "eraseAfter", Instant.parse(r.getEraseAfter()).toString());
    details.put("legalBasis", r.getLegalBasisList());
    details.put("disposition", r.getDisposition());
    details.put("decisionReceiptId", decision);
    details.put("result", r.getEvent());
    String encoded = JSON.writeValueAsString(details);
    return db.sql(
            """
            INSERT INTO taska.admin_audit_log(id,actor_user_id,actor_display_name,actor_roles,action,target_service,
               target_table,target_id,reason,channel,operation_id,case_id,case_event_key,details_json)
            VALUES(:id,:actor,'retention','[]'::jsonb,:action,:owner,:dataset,:record,'RETENTION','SERVICE',
                :decision,:caseId,:eventKey,CAST(:details AS jsonb)) ON CONFLICT DO NOTHING
            """)
        .bind("id", id)
        .bind("actor", actor)
        .bind("action", r.getEvent())
        .bind("owner", r.getOwner())
        .bind("dataset", r.getDataset())
        .bind("record", record.toString())
        .bind("decision", decision)
        .bind("caseId", caseId)
        .bind("eventKey", id.toString())
        .bind("details", encoded)
        .fetch()
        .rowsUpdated()
        .flatMap(
            n ->
                n == 1
                    ? Mono.just(Empty.getDefaultInstance())
                    : db.sql(
                            """
                            SELECT id FROM taska.admin_audit_log WHERE id=:id AND case_id=:caseId AND case_event_key=:key
                              AND operation_id=:decision AND actor_user_id=:actor AND action=:action AND details_json=CAST(:details AS jsonb)
                            """)
                        .bind("id", id)
                        .bind("caseId", caseId)
                        .bind("key", id.toString())
                        .bind("decision", decision)
                        .bind("actor", actor)
                        .bind("action", r.getEvent())
                        .bind("details", encoded)
                        .fetch()
                        .one()
                        .switchIfEmpty(
                            Mono.error(io.grpc.Status.ALREADY_EXISTS.asRuntimeException()))
                        .map(row -> Empty.getDefaultInstance()));
  }
}
