package ru.taska.billing;

import static ru.taska.billing.CatalogErrors.fail;
import static ru.taska.billing.CatalogErrors.invalid;
import static ru.taska.billing.RefundHistory.id;

import java.time.Clock;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Base64;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import org.springframework.r2dbc.core.DatabaseClient;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.AdminGrant;
import ru.taska.api.b2b.v1.Dispute;
import ru.taska.api.b2b.v1.DisputeOutcomeRequest;
import ru.taska.api.b2b.v1.DisputePage;
import ru.taska.api.b2b.v1.FinalDisputeOutcome;
import ru.taska.api.b2b.v1.ListDisputesRpcRequest;
import ru.taska.api.b2b.v1.Money;
import ru.taska.api.b2b.v1.RecordDisputeOutcomeRpcRequest;
import ru.taska.exception.DomainStatus;
import ru.taska.security.tenant.AdministrativeAccess;
import ru.taska.security.tenant.RpcContextBridge;

/**
 * Verified inbox observations and immutable financial facts are separate from an operator decision.
 */
public final class PaymentDisputes {
  private final SubscriptionStore subscriptions;
  private final FinancialAccess access;
  private final PeriodCursor cursor;
  private final Clock clock;

  PaymentDisputes(SubscriptionStore subscriptions, PeriodCursor cursor, Clock clock) {
    this.subscriptions = subscriptions;
    this.access = new FinancialAccess(subscriptions.readers());
    this.cursor = cursor;
    this.clock = clock;
  }

  private static ru.taska.exception.DomainException conflict() {
    return fail(DomainStatus.FAILED_PRECONDITION, "INVALID_STATE");
  }

  private OffsetDateTime now() {
    return clock
        .instant()
        .truncatedTo(java.time.temporal.ChronoUnit.MICROS)
        .atOffset(ZoneOffset.UTC);
  }

  /**
   * Called by the authenticated payment inbox inside the selected tenant's processing transaction.
   */
  public Mono<Void> ingest(
      DatabaseClient db,
      UUID tenant,
      UUID inboxId,
      UUID proof,
      String event,
      String external,
      String observation,
      Instant occurred,
      long amount) {
    return BillingProfiles.lock(db, tenant)
        .then(
            db.sql(
                    """
                    SELECT p.id,a.id allocation,a.invoice_id,a.amount_minor,p.currency,
                      EXISTS(SELECT 1 FROM taska.settlement_cases c WHERE c.tenant_id=p.tenant_id AND c.payment_fact_id=p.id
                        AND c.dispute_state='NEEDS_REVIEW') review
                    FROM taska.provider_payment_proofs e
                    JOIN taska.payment_facts p ON p.tenant_id=e.tenant_id AND p.provider=e.provider
                      AND p.provider_account_id=e.provider_account_id AND p.external_fact_id=e.provider_payment_id
                      AND p.environment=CASE WHEN e.environment='TEST' THEN 'SANDBOX' ELSE 'LIVE' END
                      AND p.source_method='PSP' AND p.fact_kind='PAYMENT' AND p.amount_minor=e.amount_minor AND p.currency=e.currency
                    JOIN taska.payment_allocations a ON a.tenant_id=p.tenant_id AND a.payment_fact_id=p.id AND a.invoice_id=e.invoice_id
                    JOIN taska.provider_inbox i ON i.id=:inbox AND i.signature_verified AND i.event_id=:event AND i.provider=e.provider
                      AND i.provider_account_id=e.provider_account_id AND i.environment=e.environment
                      AND i.observation->>'paymentId'=e.provider_payment_id AND i.observation->>'kind'='DISPUTE'
                    WHERE e.tenant_id=:t AND e.id=:proof AND e.occurred_at<=:at
                    """)
                .bind("t", tenant)
                .bind("proof", proof)
                .bind("inbox", inboxId)
                .bind("event", event)
                .bind("at", occurred.atOffset(ZoneOffset.UTC))
                .fetch()
                .one())
        .switchIfEmpty(Mono.error(fail(DomainStatus.UNAVAILABLE, "PAYMENT_MAPPING_UNAVAILABLE")))
        .flatMap(
            row -> {
              if (amount <= 0 || amount > (long) row.get("amount_minor")) throw conflict();
              return db.sql(
                      """
                      INSERT INTO taska.disputes(tenant_id,invoice_id,payment_id,allocation_id,external_reference,amount_minor,currency,state,opened_at)
                       VALUES(:t,:i,:p,:a,:ref,:n,:currency,:state,:at)
                       ON CONFLICT(tenant_id,payment_id,external_reference) DO NOTHING RETURNING id
                      """)
                  .bind("t", tenant)
                  .bind("i", row.get("invoice_id"))
                  .bind("p", row.get("id"))
                  .bind("a", row.get("allocation"))
                  .bind("ref", external)
                  .bind("n", amount)
                  .bind("currency", row.get("currency"))
                  .bind("state", Boolean.TRUE.equals(row.get("review")) ? "NEEDS_REVIEW" : "OPEN")
                  .bind("at", occurred.atOffset(ZoneOffset.UTC))
                  .map((r, m) -> r.get("id", UUID.class))
                  .one()
                  .flatMap(
                      key ->
                          observe(db, tenant, key, inboxId, event, observation, occurred)
                              .then(refresh(db, tenant, key, true))
                              .thenReturn(key))
                  .switchIfEmpty(
                      Mono.defer(
                          () ->
                              db.sql(
                                      """
                                      SELECT id FROM taska.disputes WHERE tenant_id=:t AND payment_id=:p AND external_reference=:ref AND amount_minor=:n
                                      """)
                                  .bind("t", tenant)
                                  .bind("p", row.get("id"))
                                  .bind("ref", external)
                                  .bind("n", amount)
                                  .map((r, m) -> r.get("id", UUID.class))
                                  .one()
                                  .switchIfEmpty(Mono.error(conflict()))
                                  .flatMap(
                                      key ->
                                          observe(
                                                  db,
                                                  tenant,
                                                  key,
                                                  inboxId,
                                                  event,
                                                  observation,
                                                  occurred)
                                              .thenReturn(key))));
            })
        .then();
  }

  private Mono<Void> observe(
      DatabaseClient db,
      UUID tenant,
      UUID key,
      UUID inbox,
      String event,
      String outcome,
      Instant at) {
    return db.sql(
            """
            INSERT INTO taska.dispute_observations(tenant_id,dispute_id,inbox_id,event_id,observed_outcome,occurred_at)
            VALUES(:t,:key,:inbox,:event,:outcome,:at) ON CONFLICT(inbox_id) DO NOTHING
            """)
        .bind("t", tenant)
        .bind("key", key)
        .bind("inbox", inbox)
        .bind("event", event)
        .bind("outcome", outcome)
        .bind("at", at.atOffset(ZoneOffset.UTC))
        .then();
  }

  private static final String CURRENT =
      """
      EXISTS(SELECT 1 FROM taska.subscription_periods p WHERE p.tenant_id=d.tenant_id
         AND p.invoice_id=d.invoice_id AND p.source_financial_fact_id=d.payment_id AND p.status='GRANTED'
         AND p.starts_at<=:now AND p.ends_at>:now
         AND NOT EXISTS(SELECT 1 FROM taska.subscription_periods other WHERE other.tenant_id=p.tenant_id AND other.status='GRANTED'
          AND other.starts_at<=:now AND other.ends_at>:now AND (other.starts_at,other.id)>(p.starts_at,p.id)))
      """;

  private Mono<Void> refresh(DatabaseClient db, UUID t, UUID key, boolean open) {
    return db.sql(
            "SELECT ("
                + CURRENT
                + ") AS active FROM taska.disputes d WHERE tenant_id=:t AND id=:id")
        .bind("t", t)
        .bind("id", key)
        .bind("now", now())
        .map((r, m) -> r.get("active", Boolean.class))
        .one()
        .flatMap(
            current ->
                db.sql(
                        """
                        UPDATE taska.subscriptions SET version=version+1,updated_at=now(),
                          autopay_state=CASE WHEN :halt THEN 'DISABLED' ELSE autopay_state END
                         WHERE tenant_id=:t RETURNING version
                        """)
                    .bind("t", t)
                    .bind("halt", open && current)
                    .map((r, m) -> r.get("version", Long.class))
                    .one())
        .flatMap(
            version ->
                subscriptions.event(
                    db,
                    t,
                    version,
                    open ? "PaymentDisputeOpened" : "PaymentDisputeResolved",
                    Map.of("disputeId", key.toString())));
  }

  private static final String SELECT =
      """
      SELECT d.*,(
      """
          + CURRENT
          + """
          ) AND d.final_outcome IS NULL affected,
          EXISTS(SELECT 1 FROM taska.subscription_periods p WHERE p.tenant_id=d.tenant_id
            AND p.status='GRANTED' AND p.starts_at<=:now AND p.ends_at>:now) active_paid_coverage,
          (SELECT o.event_id FROM taska.dispute_observations o
             JOIN taska.provider_inbox i ON i.id=o.inbox_id AND i.signature_verified
             WHERE o.tenant_id=d.tenant_id AND o.dispute_id=d.id AND o.observed_outcome<>'OPEN'
               AND (d.terminal_inbox_id IS NULL OR o.inbox_id=d.terminal_inbox_id)
             ORDER BY o.occurred_at DESC,o.inbox_id DESC LIMIT 1) evidence_reference,
          (SELECT coalesce(sum(CASE WHEN f.fact_kind='CHARGEBACK' THEN f.amount_minor::numeric ELSE -f.amount_minor::numeric END),0)
             FROM taska.payment_facts f WHERE f.tenant_id=d.tenant_id AND f.allocation_id=d.allocation_id
             AND f.fact_kind IN ('CHARGEBACK','CHARGEBACK_REVERSAL')) net_loss
          FROM taska.disputes d WHERE d.tenant_id=:t
          """;

  private static Money money(String currency, String amount) {
    return Money.newBuilder()
        .setExponent(2)
        .setCurrency(Money.CurrencyValue.valueOf("CURRENCY_" + currency))
        .setAmountMinor(amount)
        .build();
  }

  private static Dispute dto(Map<String, Object> row) {
    String currency = row.get("currency").toString();
    var value =
        Dispute.newBuilder()
            .setId(row.get("id").toString())
            .setTenantId(row.get("tenant_id").toString())
            .setPaymentId(row.get("payment_id").toString())
            .setInvoiceId(row.get("invoice_id").toString())
            .setVersion(row.get("version").toString())
            .setState(Dispute.StateValue.valueOf("STATE_" + row.get("state")))
            .setOpenedAt(((OffsetDateTime) row.get("opened_at")).toInstant().toString())
            .setAmount(money(currency, row.get("amount_minor").toString()))
            .setChargebackAmount(money(currency, row.get("net_loss").toString()))
            .setAffectsCurrentCoverage(Boolean.TRUE.equals(row.get("affected")))
            .setHasActivePaidCoverage(Boolean.TRUE.equals(row.get("active_paid_coverage")))
            .setExternalReference(row.get("external_reference").toString());
    if (row.get("evidence_reference") != null)
      value.setEvidenceReference(row.get("evidence_reference").toString());
    if (row.get("resolved_at") != null)
      value
          .setResolvedAt(((OffsetDateTime) row.get("resolved_at")).toInstant().toString())
          .setFinalOutcome(
              FinalDisputeOutcome.valueOf("FINAL_DISPUTE_OUTCOME_" + row.get("final_outcome")));
    if (row.get("confirmed_money_fact_id") != null)
      value.setConfirmedMoneyFactId(row.get("confirmed_money_fact_id").toString());
    return value.build();
  }

  Mono<DisputePage> list(ListDisputesRpcRequest request) {
    UUID tenant = id(request.getTenantId());
    return access
        .authorize(tenant, "listDisputes", false)
        .flatMap(
            actor -> {
              var page = request.getPage();
              int size = page.getLimit() == 0 ? 50 : page.getLimit();
              if (size < 1 || size > 100) throw invalid();
              UUID invoice = request.hasInvoiceId() ? id(request.getInvoiceId()) : null;
              String binding =
                  "disputes/" + tenant + "/" + actor.actorId() + "/" + invoice + "/" + size;
              var after = page.hasCursor() ? cursor.decode(page.getCursor(), binding) : null;
              return subscriptions
                  .transactions()
                  .execute(
                      db -> {
                        var q =
                            db.sql(
                                    SELECT
                                        + (invoice == null ? "" : " AND d.invoice_id=:invoice")
                                        + (after == null
                                            ? ""
                                            : " AND (d.opened_at,d.id)<(:at,:key)")
                                        + " ORDER BY d.opened_at DESC,d.id DESC LIMIT :n")
                                .bind("t", tenant)
                                .bind("now", now())
                                .bind("n", size + 1);
                        if (invoice != null) q = q.bind("invoice", invoice);
                        if (after != null)
                          q =
                              q.bind("at", after.createdAt().atOffset(ZoneOffset.UTC))
                                  .bind("key", after.periodId());
                        return q.fetch()
                            .all()
                            .map(PaymentDisputes::dto)
                            .collectList()
                            .map(
                                items -> {
                                  var out =
                                      DisputePage.newBuilder()
                                          .addAllItems(
                                              items.subList(0, Math.min(size, items.size())));
                                  if (items.size() > size) {
                                    var last = items.get(size - 1);
                                    out.setNextCursor(
                                        cursor.encode(
                                            binding,
                                            1,
                                            Instant.parse(last.getOpenedAt()),
                                            id(last.getId())));
                                  }
                                  return out.build();
                                });
                      });
            });
  }

  private record Change(
      UUID tenant,
      UUID dispute,
      UUID actor,
      UUID key,
      byte[] hash,
      String version,
      DisputeOutcomeRequest payload,
      String outcome,
      UUID fact) {}

  Mono<Dispute> record(RecordDisputeOutcomeRpcRequest request) {
    UUID tenant = id(request.getTenantId());
    return access
        .authorize(tenant, "recordDisputeOutcome", true)
        .flatMap(
            actor -> {
              var claims = RpcContextBridge.details(actor).getContext();
              if (!AdministrativeAccess.selectedWeb(claims)
                  || claims.getAdministrativeLevel() != AdminGrant.LevelValue.LEVEL_MODIFY)
                throw fail(DomainStatus.PERMISSION_DENIED, "SCOPE_DENIED");
              var p = request.getPayload();
              if (!p.getConfirmed())
                throw fail(DomainStatus.FAILED_PRECONDITION, "CONFIRMATION_REQUIRED");
              if (p.getOutcomeValue() < 1
                  || p.getOutcomeValue() > 4
                  || !p.getUnknownFields().asMap().isEmpty()
                  || p.getEvidenceReference().isBlank()
                  || p.getEvidenceReference().length() > 200
                  || p.getExternalReference().isBlank()
                  || p.getExternalReference().length() > 200
                  || !request.getMutation().getExpectedVersion().matches("[1-9][0-9]{0,18}"))
                throw invalid();
              boolean loss = p.getOutcomeValue() >= 3;
              if (loss != p.hasConfirmedMoneyFactId()) throw invalid();
              var key = id(request.getMutation().getIdempotencyKey());
              var fingerprint =
                  WireReturnCalendar.sha(
                      Base64.getEncoder()
                          .encodeToString(
                              request.toBuilder().clearContext().build().toByteArray()));
              var c =
                  new Change(
                      tenant,
                      id(request.getDisputeId()),
                      id(actor.actorId()),
                      key,
                      fingerprint,
                      request.getMutation().getExpectedVersion(),
                      p,
                      p.getOutcome().name().substring("FINAL_DISPUTE_OUTCOME_".length()),
                      loss ? id(p.getConfirmedMoneyFactId()) : null);
              return subscriptions
                  .transactions()
                  .execute(
                      db ->
                          BillingProfiles.lock(db, tenant)
                              .then(
                                  db.sql(
                                          """
                                          SELECT request_hash,response FROM taska.dispute_commands WHERE tenant_id=:t AND actor_id=:a AND key=:k
                                          """)
                                      .bind("t", tenant)
                                      .bind("a", c.actor())
                                      .bind("k", key)
                                      .map(
                                          (r, m) -> {
                                            if (!java.security.MessageDigest.isEqual(
                                                c.hash(), r.get("request_hash", byte[].class)))
                                              throw fail(
                                                  DomainStatus.ALREADY_EXISTS,
                                                  "IDEMPOTENCY_CONFLICT");
                                            try {
                                              return Dispute.parseFrom(
                                                  r.get("response", byte[].class));
                                            } catch (
                                                com.google.protobuf.InvalidProtocolBufferException
                                                    error) {
                                              throw conflict();
                                            }
                                          })
                                      .one())
                              .switchIfEmpty(
                                  Mono.defer(
                                      () ->
                                          resolve(db, c)
                                              .flatMap(
                                                  response ->
                                                      db.sql(
                                                              """
                                                              INSERT INTO taska.dispute_commands(tenant_id,actor_id,key,dispute_id,request_hash,response)
                                                              VALUES(:t,:a,:k,:d,:hash,:response)
                                                              """)
                                                          .bind("t", tenant)
                                                          .bind("a", c.actor())
                                                          .bind("k", key)
                                                          .bind("d", c.dispute())
                                                          .bind("hash", c.hash())
                                                          .bind("response", response.toByteArray())
                                                          .then()
                                                          .thenReturn(response)))));
            });
  }

  private Mono<Dispute> resolve(DatabaseClient db, Change c) {
    return db.sql(
            """
            SELECT d.*,o.inbox_id FROM taska.disputes d
            JOIN taska.dispute_observations o ON o.tenant_id=d.tenant_id AND o.dispute_id=d.id
              AND o.observed_outcome=:outcome AND o.event_id=:event
            WHERE d.tenant_id=:t AND d.id=:d AND d.external_reference=:ref FOR UPDATE OF d
            """)
        .bind("t", c.tenant())
        .bind("d", c.dispute())
        .bind("ref", c.payload().getExternalReference())
        .bind("outcome", c.outcome())
        .bind("event", c.payload().getEvidenceReference())
        .fetch()
        .one()
        .switchIfEmpty(Mono.error(conflict()))
        .flatMap(
            row -> {
              UUID proof = (UUID) row.get("inbox_id");
              if (row.get("final_outcome") != null) {
                if (!proof.equals(row.get("terminal_inbox_id"))
                    || !Objects.equals(c.fact(), row.get("confirmed_money_fact_id")))
                  throw conflict();
                return read(db, c);
              }
              if (!row.get("version").toString().equals(c.version()))
                throw fail(DomainStatus.ABORTED, "VERSION_CONFLICT");
              boolean loss = c.fact() != null;
              String state = loss ? "LOST" : c.outcome().equals("WON") ? "WON" : "WITHDRAWN";
              var change =
                  db.sql(
                          """
                          UPDATE taska.disputes SET state=:state,final_outcome=:result,terminal_inbox_id=:proof,
                            confirmed_money_fact_id=:fact,resolved_at=:now,resolved_by=:actor,version=version+1
                           WHERE tenant_id=:t AND id=:d
                          """)
                      .bind("t", c.tenant())
                      .bind("d", c.dispute())
                      .bind("proof", proof)
                      .bind("actor", c.actor())
                      .bind("state", state)
                      .bind("result", c.outcome())
                      .bind("now", now());
              change = loss ? change.bind("fact", c.fact()) : change.bindNull("fact", UUID.class);
              // Even a terminal "won" message cannot restore access while the
              // original allocation still has an unreversed debit.
              var evidence =
                  loss
                      ? confirmLoss(db, c, row)
                      : RefundPrincipal.lock(db, c.tenant(), (UUID) row.get("invoice_id")).then();
              var effects =
                  loss
                      ? RefundPrincipal.revokeLinked(
                          db,
                          c.tenant(),
                          (UUID) row.get("invoice_id"),
                          subscriptions,
                          clock.instant(),
                          Map.of(
                              "disputeId",
                              c.dispute().toString(),
                              "invoiceId",
                              row.get("invoice_id").toString()))
                      : Mono.<Void>empty();
              return evidence
                  .then(change.then())
                  .then(effects)
                  .then(refresh(db, c.tenant(), c.dispute(), false))
                  .then(read(db, c));
            });
  }

  private Mono<Dispute> read(DatabaseClient db, Change c) {
    return db.sql(SELECT + " AND d.id=:d")
        .bind("t", c.tenant())
        .bind("d", c.dispute())
        .bind("now", now())
        .fetch()
        .one()
        .map(PaymentDisputes::dto);
  }

  private Mono<Void> confirmLoss(DatabaseClient db, Change c, Map<String, Object> row) {
    boolean partial = "LOST_PARTIAL_COVERAGE_REVOKED".equals(c.outcome());
    if (partial && !"NEEDS_REVIEW".equals(row.get("state"))) throw conflict();
    var fact =
        db.sql(
                """
                SELECT f.amount_minor FROM taska.payment_facts f JOIN taska.payment_allocations a
                 ON a.tenant_id=f.tenant_id AND a.id=f.allocation_id AND a.payment_fact_id=f.root_payment_id
                WHERE f.tenant_id=:t AND f.id=:fact AND f.parent_fact_id=:payment AND f.allocation_id=:allocation
                 AND f.fact_kind IN ('CHARGEBACK','REFUND') AND f.source_method='PSP' AND f.currency=:currency AND f.verified_at<=:now
                 AND f.amount_minor<=:disputed AND ((:partial AND f.amount_minor<a.amount_minor) OR (NOT :partial AND f.amount_minor=a.amount_minor))
                 AND NOT EXISTS (SELECT 1 FROM taska.payment_facts reversal WHERE reversal.tenant_id=f.tenant_id
                  AND reversal.parent_fact_id=f.id AND reversal.fact_kind='CHARGEBACK_REVERSAL')
                 AND NOT EXISTS (SELECT 1 FROM taska.disputes prior WHERE prior.tenant_id=f.tenant_id AND prior.confirmed_money_fact_id=f.id)
                 FOR UPDATE OF f
                """)
            .bind("t", c.tenant())
            .bind("fact", c.fact())
            .bind("payment", row.get("payment_id"))
            .bind("allocation", row.get("allocation_id"))
            .bind("partial", partial)
            .bind("currency", row.get("currency"))
            .bind("now", now())
            .bind("disputed", row.get("amount_minor"))
            .fetch()
            .one()
            .switchIfEmpty(Mono.error(conflict()));
    if (!partial) return fact.then();
    return fact.then(
            db.sql(
                    """
                    UPDATE taska.settlement_cases SET state='RESOLVED',outcome='LOST_PARTIAL_COVERAGE_REVOKED',dispute_state='LOST',
                      version=version+1,updated_at=:now,assigned_to=:actor WHERE tenant_id=:t AND source_fact_id=:fact
                      AND payment_fact_id=:payment AND invoice_id=:invoice AND dispute_state='NEEDS_REVIEW'
                    """)
                .bind("actor", c.actor())
                .bind("t", c.tenant())
                .bind("fact", c.fact())
                .bind("payment", row.get("payment_id"))
                .bind("invoice", row.get("invoice_id"))
                .bind("now", now())
                .fetch()
                .rowsUpdated())
        .flatMap(n -> n == 1 ? Mono.empty() : Mono.error(conflict()));
  }
}
