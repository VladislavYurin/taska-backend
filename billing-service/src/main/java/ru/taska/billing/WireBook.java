package ru.taska.billing;

import static ru.taska.api.b2b.v1.OccurrencePrecision.*;
import static ru.taska.billing.CatalogErrors.*;
import static ru.taska.billing.SettlementCases.*;

import com.google.protobuf.Message;
import com.google.protobuf.Parser;
import java.time.*;
import java.util.*;
import java.util.function.Supplier;
import org.springframework.r2dbc.core.DatabaseClient;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.billing.FinancialLedgerDependencies.*;
import ru.taska.billing.FinancialLedgerDependencies.Currency;
import ru.taska.exception.DomainStatus;

/** Immutable register and command receipts. No private references in logs or outbox payloads. */
final class WireBook {
  private WireBook() {}

  static final String SELECT =
      """
       SELECT e.id,target.target_at,e.bank_reference,e.account_ref,e.environment,e.amount_minor,e.observed_at,
              coalesce(e.invoice_id,a.invoice_id) invoice_id, coalesce(e.payer_ref,a.payer_ref) payer_ref,
              e.occurred_precision,e.occurred_at,e.occurred_not_before,e.occurred_before,e.evidence_ref,
              encode(e.evidence_hash,'hex') digest,encode(coalesce(e.statement_digest,e.evidence_hash),'hex') document_digest,
              r.company_id,b.unallocated_minor,b.matched_minor,c.confirmed_by,c.confirmed_at
       FROM taska.wire_receipt_entries e JOIN taska.wire_balances b ON b.payment_id=e.id
       JOIN taska.wire_reconciliation_targets target ON target.id=e.id
       LEFT JOIN taska.wire_assignments a ON a.payment_id=e.id
       LEFT JOIN taska.wire_invoice_routes r ON r.invoice_id=coalesce(e.invoice_id,a.invoice_id)
       LEFT JOIN taska.wire_confirmations c ON c.payment_id=e.id
      """;
  static final HexFormat HEX = HexFormat.of();

  static String hash(String input) {
    return HEX.formatHex(WireReturnCalendar.sha(input));
  }

  static String opaque(String value, int max) {
    if (value == null || !value.matches("[A-Za-z0-9._:/-]{1," + max + "}")) throw invalid();
    return value;
  }

  static Instant instant(String value) {
    try {
      var at = Instant.parse(value);
      if (at.getNano() % 1000 != 0) throw invalid();
      return at;
    } catch (DateTimeException e) {
      throw invalid();
    }
  }

  static OffsetDateTime offset(Instant at) {
    return at.atOffset(ZoneOffset.UTC);
  }

  static Instant at(Map<String, Object> row, String key) {
    return row.get(key) == null ? null : ((OffsetDateTime) row.get(key)).toInstant();
  }

  static Money money(long amount) {
    return Money.newBuilder()
        .setAmountMinor(String.valueOf(amount))
        .setCurrency(Money.CurrencyValue.CURRENCY_EUR)
        .setExponent(2)
        .build();
  }

  static long amount(Money m) {
    if (m.getCurrency() != Money.CurrencyValue.CURRENCY_EUR
        || m.getExponent() != 2
        || !m.getAmountMinor().matches("[1-9][0-9]{0,18}")) throw invalid();
    try {
      return Long.parseLong(m.getAmountMinor());
    } catch (NumberFormatException e) {
      throw invalid();
    }
  }

  static Occurrence occurrence(RecordWireReceiptRequest q, Instant now) {
    if (q.getOccurredPrecision() == OCCURRENCE_PRECISION_EXACT
        && q.hasOccurredAt()
        && !q.hasOccurredBefore()
        && !q.hasOccurredNotBefore()) {
      var at = instant(q.getOccurredAt());
      if (at.isAfter(now)) throw invalid();
      return new Occurrence(Precision.EXACT, at, null, null);
    }
    if (q.getOccurredPrecision() == OCCURRENCE_PRECISION_DAY
        && !q.hasOccurredAt()
        && q.hasOccurredBefore()
        && q.hasOccurredNotBefore()) {
      var start = instant(q.getOccurredNotBefore());
      var end = instant(q.getOccurredBefore());
      if (start.isAfter(now)
          || !start.isBefore(end)
          || Duration.between(start, end).compareTo(Duration.ofHours(26)) > 0) throw invalid();
      return new Occurrence(Precision.DAY, null, start, end);
    }
    throw invalid();
  }

  static PaymentFact view(Map<String, Object> row) {
    var b =
        PaymentFact.newBuilder()
            .setId(row.get("id").toString())
            .setSource(PaymentFact.SourceValue.SOURCE_WIRE)
            .setSourceReference((String) row.get("bank_reference"))
            .setProviderAccountId((String) row.get("account_ref"))
            .setObservedAt(at(row, "observed_at").toString())
            .setAmount(money((Long) row.get("amount_minor")))
            .setUnallocated(money((Long) row.get("unallocated_minor")))
            .setMatchedUnallocated(money((Long) row.get("matched_minor")));
    if (row.get("target_at") != null) b.setReconciliationTargetAt(at(row, "target_at").toString());
    if (row.get("payer_ref") != null) b.setPayerRef((String) row.get("payer_ref"));
    if (row.get("invoice_id") != null) b.setInvoiceId(row.get("invoice_id").toString());
    if (row.get("occurred_at") != null)
      b.setOccurredPrecision(OCCURRENCE_PRECISION_EXACT)
          .setOccurredAt(at(row, "occurred_at").toString());
    else
      b.setOccurredPrecision(OCCURRENCE_PRECISION_DAY)
          .setOccurredBefore(at(row, "occurred_before").toString())
          .setOccurredNotBefore(at(row, "occurred_not_before").toString());
    if (row.get("confirmed_at") != null)
      b.setConfirmedAt(at(row, "confirmed_at").toString())
          .setConfirmedBy(row.get("confirmed_by").toString())
          .setState(PaymentFact.StateValue.STATE_CONFIRMED);
    else
      b.setState(
          row.get("invoice_id") == null || row.get("occurred_at") == null
              ? PaymentFact.StateValue.STATE_MANUAL_REVIEW
              : PaymentFact.StateValue.STATE_OBSERVED);
    return b.build();
  }

  static UnmatchedWireReceipt unmatched(Map<String, Object> row) {
    var v = view(row);
    var b =
        UnmatchedWireReceipt.newBuilder()
            .setId(v.getId())
            .setState(UnmatchedWireReceipt.StateValue.STATE_UNMATCHED)
            .setBankReference(v.getSourceReference())
            .setAmount(v.getAmount())
            .setProviderAccountId(v.getProviderAccountId())
            .setEvidenceReference((String) row.get("evidence_ref"))
            .setEvidenceDigest((String) row.get("document_digest"))
            .setOccurredPrecision(v.getOccurredPrecision())
            .setObservedAt(v.getObservedAt());
    if (v.hasReconciliationTargetAt()) b.setReconciliationTargetAt(v.getReconciliationTargetAt());
    if (v.hasPayerRef()) b.setPayerRef(v.getPayerRef());
    if (v.hasInvoiceId())
      b.setState(UnmatchedWireReceipt.StateValue.STATE_ASSIGNED)
          .setAssignedTenantId(row.get("company_id").toString())
          .setPaymentFactId(v.getId());
    if (v.hasOccurredAt()) b.setOccurredAt(v.getOccurredAt());
    else b.setOccurredBefore(v.getOccurredBefore()).setOccurredNotBefore(v.getOccurredNotBefore());
    return b.build();
  }

  static Mono<Map<String, Object>> entry(DatabaseClient db, UUID payment) {
    return db.sql(SELECT + " WHERE e.id=:payment")
        .bind("payment", payment)
        .fetch()
        .one()
        .switchIfEmpty(Mono.error(fail(DomainStatus.NOT_FOUND, "RESOURCE_NOT_FOUND")));
  }

  static Mono<List<Map<String, Object>>> rows(
      DatabaseClient db, PageRequest page, boolean unmatched) {
    int limit = limit(page);
    var select =
        db.sql(
                SELECT
                    + " WHERE "
                    + (unmatched ? "e.invoice_id IS NULL AND a.payment_id IS NULL AND " : "")
                    + (page.hasCursor() ? "e.id>:cursor AND " : "")
                    + "true ORDER BY e.id LIMIT :n")
            .bind("n", limit + 1);
    if (page.hasCursor()) select = select.bind("cursor", uuid(page.getCursor()));
    return select.fetch().all().collectList();
  }

  static int limit(PageRequest page) {
    int size = page.getLimit() == 0 ? 50 : page.getLimit();
    if (size < 1 || size > 100) throw invalid();
    return size;
  }

  static Mono<Void> lock(DatabaseClient db, String binding) {
    return db.sql("SELECT pg_advisory_xact_lock(hashtextextended(:resource,0))")
        .bind("resource", binding)
        .fetch()
        .all()
        .then();
  }

  static <T extends Message> Mono<T> replay(
      DatabaseClient db,
      WireAccess.Actor actor,
      MutationOptions mutation,
      Message body,
      Parser<T> parser) {
    var key = mutation.getIdempotencyKey();
    String action = actor.context().action();
    String request = hash(Base64.getEncoder().encodeToString(body.toByteArray()));
    return db.sql(
            """
            SELECT response,encode(request_hash,'hex') hash FROM taska.wire_receipt_commands
             WHERE actor_id=:actor AND action=:action AND key=:key
            """)
        .bind("actor", actor.id())
        .bind("action", action)
        .bind("key", key)
        .fetch()
        .one()
        .map(
            r -> {
              if (!request.equals(r.get("hash")))
                throw fail(DomainStatus.ALREADY_EXISTS, "IDEMPOTENCY_CONFLICT");
              try {
                return parser.parseFrom(Base64.getDecoder().decode((String) r.get("response")));
              } catch (com.google.protobuf.InvalidProtocolBufferException e) {
                throw new IllegalStateException("Invalid wire receipt");
              }
            });
  }

  static <T extends Message> Mono<T> command(
      DatabaseClient db,
      WireAccess.Actor actor,
      MutationOptions mutation,
      Message body,
      Parser<T> parser,
      java.util.function.Function<T, String> id,
      Supplier<Mono<T>> work) {
    String key = mutation.getIdempotencyKey();
    String action = actor.context().action();
    if (mutation.hasExpectedVersion() || !key.matches("[A-Za-z0-9._:-]{1,128}")) throw invalid();
    String request = hash(Base64.getEncoder().encodeToString(body.toByteArray()));
    return lock(db, "wire-command:" + actor.id() + ":" + action + ":" + key)
        .then(replay(db, actor, mutation, body, parser))
        .switchIfEmpty(
            Mono.defer(work)
                .flatMap(
                    result ->
                        db.sql(
                                """
                                INSERT INTO taska.wire_receipt_commands(actor_id,action,key,payment_id,request_hash,response)
                                 VALUES(:actor,:action,:key,:payment,:hash,:response)
                                """)
                            .bind("actor", actor.id())
                            .bind("action", action)
                            .bind("key", key)
                            .bind("payment", uuid(id.apply(result)))
                            .bind("hash", digest(request))
                            .bind(
                                "response",
                                Base64.getEncoder().encodeToString(result.toByteArray()))
                            .fetch()
                            .rowsUpdated()
                            .thenReturn(result)));
  }

  static Mono<PaymentFact> record(
      DatabaseClient db,
      RecordWireReceiptRequest q,
      WireAccess.Actor actor,
      UUID tenant,
      Environment environment,
      FinancialLedger ledger,
      Instant now,
      int seconds) {
    return record(db, q, actor, tenant, environment, ledger, now, null, seconds);
  }

  static Mono<PaymentFact> record(
      DatabaseClient db,
      RecordWireReceiptRequest q,
      WireAccess.Actor actor,
      UUID tenant,
      Environment environment,
      FinancialLedger ledger,
      Instant now,
      String documentDigest,
      int seconds) {
    var occurrence = occurrence(q, now);
    var reference = opaque(q.getBankReference(), 200);
    var account = opaque(q.getProviderAccountId(), 200);
    var evidence = opaque(q.getEvidenceReference(), 300);
    var payer =
        documentDigest != null && q.getPayerRef().isEmpty() ? "" : opaque(q.getPayerRef(), 200);
    long amount = amount(q.getAmount());
    String hash =
        hash(
            Base64.getEncoder().encodeToString(q.toByteArray())
                + (documentDigest == null ? "" : "|" + documentDigest));
    var previous =
        db.sql(
                SELECT
                    + " WHERE e.environment=:env AND e.account_ref=:account AND"
                    + " e.bank_reference=:ref")
            .bind("env", environment.name())
            .bind("account", account)
            .bind("ref", reference)
            .fetch()
            .one()
            .map(
                r -> {
                  if (!hash.equals(r.get("digest")))
                    throw fail(DomainStatus.ALREADY_EXISTS, "FINANCIAL_FACT_CONFLICT");
                  return view(r);
                });
    return lock(db, "wire-source:" + hash(environment + "|" + account + "|" + reference))
        .then(previous)
        .switchIfEmpty(
            Mono.defer(
                () -> {
                  Mono<UUID> id;
                  if (tenant == null) id = Mono.just(UUID.randomUUID());
                  else {
                    var movement =
                        new Movement(
                            tenant,
                            new Source("WIRE", hash(account), environment, reference, Method.WIRE),
                            Kind.PAYMENT,
                            null,
                            null,
                            amount,
                            Currency.EUR,
                            occurrence,
                            now,
                            now,
                            actor.id(),
                            payer,
                            hash(evidence),
                            hash);
                    id = ledger.recordConfirmed(db, tenant, movement).map(FinancialLedger.Fact::id);
                  }
                  return id.flatMap(
                      payment -> {
                        var insert =
                            db.sql(
                                    """
                                    INSERT INTO taska.wire_receipt_entries(id,bank_reference,account_ref,environment,amount_minor,payer_ref,invoice_id,
                                     occurred_precision,occurred_at,occurred_not_before,occurred_before,evidence_ref,evidence_hash,actor_id,observed_at,statement_digest,reconciliation_seconds)
                                    VALUES(:id,:ref,:account,:env,:amount,nullif(:payer,''),nullif(:invoice,'')::uuid,
                                     :precision,nullif(:instant,'')::timestamptz,nullif(:start,'')::timestamptz,nullif(:end,'')::timestamptz,:proof,:hash,:actor,:now,decode(nullif(:statement,''),'hex'),:seconds)
                                    """)
                                .bind("id", payment)
                                .bind("ref", reference)
                                .bind("account", account)
                                .bind("env", environment.name())
                                .bind("amount", amount)
                                .bind("payer", payer)
                                .bind("invoice", q.getInvoiceId())
                                .bind("precision", occurrence.precision().name())
                                .bind("instant", q.getOccurredAt())
                                .bind("start", q.getOccurredNotBefore())
                                .bind("end", q.getOccurredBefore())
                                .bind("proof", evidence)
                                .bind("hash", digest(hash))
                                .bind("seconds", seconds)
                                .bind("statement", documentDigest == null ? "" : documentDigest)
                                .bind("actor", actor.id())
                                .bind("now", offset(now));
                        return insert
                            .fetch()
                            .rowsUpdated()
                            .then(
                                db.sql(
                                        "INSERT INTO"
                                            + " taska.wire_balances(payment_id,unallocated_minor,matched_minor)"
                                            + " VALUES(:payment,:amount,0)")
                                    .bind("payment", payment)
                                    .bind("amount", amount)
                                    .fetch()
                                    .rowsUpdated())
                            .then(entry(db, payment))
                            .map(WireBook::view);
                      });
                }));
  }
}
