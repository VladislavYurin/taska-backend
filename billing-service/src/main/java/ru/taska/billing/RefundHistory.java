package ru.taska.billing;

import static ru.taska.billing.CatalogErrors.fail;
import static ru.taska.billing.CatalogErrors.invalid;

import java.security.MessageDigest;
import java.time.*;
import java.util.*;
import org.springframework.r2dbc.core.DatabaseClient;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.exception.DomainStatus;

/** Persist the public snapshot and the private command audit separately. */
final class RefundHistory {
  record Command(
      UUID tenant,
      UUID actor,
      UUID key,
      String action,
      String expectedVersion,
      byte[] hash,
      String reason,
      String evidence) {}

  record Stored(Refund refund, String reference) {}

  static UUID id(String raw) {
    try {
      UUID value = UUID.fromString(raw);
      if (!value.toString().equals(raw)) throw invalid();
      return value;
    } catch (IllegalArgumentException ex) {
      throw invalid();
    }
  }

  static Refund parse(byte[] value) {
    try {
      return Refund.parseFrom(value);
    } catch (com.google.protobuf.InvalidProtocolBufferException error) {
      throw fail(DomainStatus.UNAVAILABLE, "DEPENDENCY_UNAVAILABLE");
    }
  }

  static Mono<Stored> get(DatabaseClient db, UUID tenant, UUID refund) {
    return db.sql(
            "SELECT snapshot,external_reference FROM taska.invoice_refund_requests WHERE"
                + " tenant_id=:t AND id=:id")
        .bind("t", tenant)
        .bind("id", refund)
        .map(
            (row, meta) ->
                new Stored(
                    parse(row.get("snapshot", byte[].class)),
                    row.get("external_reference", String.class)))
        .one()
        .switchIfEmpty(
            Mono.defer(() -> ExcessRefunds.find(db, tenant, refund).map(r -> new Stored(r, null))))
        .switchIfEmpty(Mono.error(fail(DomainStatus.NOT_FOUND, "RESOURCE_NOT_FOUND")));
  }

  static Mono<Refund> replay(DatabaseClient db, Command c) {
    return db.sql(
            """
            SELECT request_hash,response FROM taska.refund_commands
            WHERE tenant_id=:t AND actor_id=:actor AND key=:key
            """)
        .bind("t", c.tenant())
        .bind("actor", c.actor())
        .bind("key", c.key())
        .map(
            (row, meta) -> {
              if (!MessageDigest.isEqual(c.hash(), row.get("request_hash", byte[].class)))
                throw fail(DomainStatus.ALREADY_EXISTS, "IDEMPOTENCY_CONFLICT");
              return parse(row.get("response", byte[].class));
            })
        .one();
  }

  static Mono<Refund> audit(DatabaseClient db, Command c, Refund r) {
    return db.sql(
            """
            INSERT INTO taska.refund_commands(tenant_id,actor_id,key,refund_id,excess_id,action,request_hash,decision_reason,evidence_reference,response)
            VALUES(:t,:actor,:key,CASE WHEN NOT :excess THEN :refund END,CASE WHEN :excess THEN :refund END,:action,:hash,NULLIF(:reason,''),NULLIF(:evidence,''),:response)
            """)
        .bind("t", c.tenant())
        .bind("actor", c.actor())
        .bind("key", c.key())
        .bind("refund", id(r.getId()))
        .bind("excess", ExcessRefunds.excess(r))
        .bind("action", c.action())
        .bind("hash", c.hash())
        .bind("reason", c.reason())
        .bind("evidence", c.evidence())
        .bind("response", r.toByteArray())
        .then()
        .thenReturn(r);
  }

  static Mono<Refund> insert(DatabaseClient db, Refund r) {
    return db.sql(
            """
            INSERT INTO taska.invoice_refund_requests(id,tenant_id,invoice_id,payment_id,requested_by,requested_at,source_method,
              amount_minor,currency,state,version,snapshot)
            VALUES(:id,:t,:invoice,:payment,:actor,:at,:method,:amount,:currency,'REQUESTED',1,:snapshot)
            ON CONFLICT DO NOTHING
            """)
        .bind("id", id(r.getId()))
        .bind("t", id(r.getTenantId()))
        .bind("invoice", id(r.getInvoiceId()))
        .bind("payment", id(r.getPaymentId()))
        .bind("actor", id(r.getRequestedBy()))
        .bind("at", OffsetDateTime.parse(r.getRequestedAt()))
        .bind("method", r.getSourceMethod().name().substring(14))
        .bind("amount", Long.parseLong(r.getAmount().getAmountMinor()))
        .bind("currency", r.getAmount().getCurrency().name().substring(9))
        .bind("snapshot", r.toByteArray())
        .fetch()
        .rowsUpdated()
        .flatMap(n -> n == 1 ? event(db, r) : Mono.error(RefundPrincipal.conflict()));
  }

  static Mono<Refund> update(DatabaseClient db, Refund r, String reference) {
    var q =
        db.sql(
                """
                UPDATE taska.invoice_refund_requests SET version=version+1,state=:state,snapshot=:snapshot,
                   external_reference=coalesce(external_reference,NULLIF(:reference,'')),
                   evidence_completed_at=:evidence,decision_due_at=:due,send_due_at=:due,
                   decided_at=:decision,submitted_at=:submission,confirmed_at=:confirmation
                WHERE tenant_id=:t AND id=:id AND version=:previous
                """)
            .bind("state", r.getState().name().substring(6))
            .bind("snapshot", r.toByteArray())
            .bind("reference", Objects.toString(reference, ""))
            .bind("t", id(r.getTenantId()))
            .bind("id", id(r.getId()))
            .bind("previous", Long.parseLong(r.getVersion()) - 1);
    q = time(q, "evidence", r.getEvidenceCompletedAt());
    q = time(q, "due", r.getDecisionDueAt());
    q = time(q, "decision", r.getDecidedAt());
    q = time(q, "submission", r.getSubmittedAt());
    q = time(q, "confirmation", r.getConfirmedAt());
    return q.fetch()
        .rowsUpdated()
        .flatMap(n -> n == 1 ? event(db, r) : Mono.error(RefundPrincipal.conflict()))
        .onErrorMap(
            org.springframework.dao.DuplicateKeyException.class, e -> RefundPrincipal.conflict());
  }

  private static DatabaseClient.GenericExecuteSpec time(
      DatabaseClient.GenericExecuteSpec q, String key, String at) {
    return at.isEmpty()
        ? q.bindNull(key, OffsetDateTime.class)
        : q.bind(key, OffsetDateTime.parse(at));
  }

  private static Mono<Refund> event(DatabaseClient db, Refund r) {
    return db.sql(
            """
            INSERT INTO taska.outbox_events(id,tenant_id,aggregate_type,aggregate_id,aggregate_version,
               event_type,schema_version,payload,operation_id,status,created_at)
            VALUES(:event,:t,'Refund',:id,:version,'RefundChanged',1,
              jsonb_build_object('refundId',CAST(:id AS text),'state',CAST(:state AS text)),
              :operation,'NEW',now())
            """)
        .bind("event", UUID.randomUUID())
        .bind("t", id(r.getTenantId()))
        .bind("id", id(r.getId()))
        .bind("version", Long.parseLong(r.getVersion()))
        .bind("state", r.getState().name().substring(6))
        .bind("operation", UUID.randomUUID())
        .then()
        .thenReturn(r);
  }
}
