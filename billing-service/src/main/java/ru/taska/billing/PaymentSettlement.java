package ru.taska.billing;

import static ru.taska.billing.CatalogErrors.*;
import static ru.taska.billing.PaymentSettlementDependencies.*;
import static ru.taska.billing.SubscriptionDependencies.*;

import java.time.*;
import java.util.*;
import org.springframework.r2dbc.core.DatabaseClient;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.billing.FinancialLedgerDependencies.Kind;
import ru.taska.billing.FinancialLedgerDependencies.Precision;
import ru.taska.exception.*;
import ru.taska.security.tenant.*;
import tools.jackson.databind.json.JsonMapper;

/** Settlement owns one billing transaction; it never calls a PSP or a remote service inside SQL. */
public final class PaymentSettlement {
  private final SubscriptionStore subscriptions;
  private final FinancialLedger ledger;
  private final EvidenceAuthority evidence;
  private final TenantAuthority tenants;
  private final Clock clock;
  private final InitialPaymentDelivery delivery;
  private final JsonMapper json = JsonMapper.builder().build();

  public PaymentSettlement(
      SubscriptionStore subscriptions,
      FinancialLedger ledger,
      EvidenceAuthority evidence,
      TenantAuthority tenants,
      InitialPaymentDelivery delivery,
      Clock clock) {
    this.subscriptions = subscriptions;
    this.ledger = ledger;
    this.evidence = evidence;
    this.tenants = tenants;
    this.clock = clock;
    this.delivery = delivery;
  }

  private Mono<VerifiedTenantContext> service(
      UUID tenant, String action, String issuer, String scope) {
    return VerifiedTenantContext.current()
        .onErrorMap(
            IllegalStateException.class,
            e -> fail(DomainStatus.UNAUTHENTICATED, "AUTHENTICATION_REQUIRED"))
        .map(
            c -> {
              var claims = RpcContextBridge.details(c).getContext();
              if (!tenant.toString().equals(c.tenantId())
                  || !action.equals(c.action())
                  || claims.getCredentialKind() != CredentialKind.CREDENTIAL_KIND_SERVICE
                  || c.actorId() != null
                  || !issuer.equals(claims.getIssuerService())
                  || !c.scopes().contains(scope))
                throw fail(DomainStatus.PERMISSION_DENIED, "SCOPE_DENIED");
              return c;
            });
  }

  public Mono<PaymentSettlementResult> apply(UUID tenant, UUID evidenceId) {
    return service(tenant, "applyVerifiedPayment", "billing-service", "ledger:write")
        .filter(c -> c.scopes().contains("write"))
        .switchIfEmpty(Mono.error(fail(DomainStatus.PERMISSION_DENIED, "SCOPE_DENIED")))
        .flatMap(
            c ->
                tenants
                    .current(tenant)
                    .timeout(Duration.ofSeconds(5))
                    .switchIfEmpty(
                        Mono.error(fail(DomainStatus.UNAVAILABLE, "DEPENDENCY_UNAVAILABLE")))
                    .flatMap(
                        state -> {
                          if (!tenant.toString().equals(state.getTenantId())
                              || state.getVersion().isBlank())
                            return Mono.error(
                                fail(DomainStatus.UNAVAILABLE, "TENANT_STATE_MISMATCH"));
                          return subscriptions
                              .transactions()
                              .execute(
                                  db ->
                                      lockSubscription(db, tenant)
                                          .flatMap(
                                              s ->
                                                  evidence
                                                      .verified(db, tenant, evidenceId)
                                                      .switchIfEmpty(
                                                          Mono.error(
                                                              fail(
                                                                  DomainStatus.UNAVAILABLE,
                                                                  "PAYMENT_EVIDENCE_UNAVAILABLE")))
                                                      .flatMap(
                                                          f ->
                                                              settle(db, tenant, c, state, s, f))));
                        }))
        .flatMap(this::afterCommit);
  }

  Mono<PaymentSettlementResult> afterCommit(PaymentSettlementResult result) {
    if (!result.getRequiresTenantActivation()) return Mono.just(result);
    UUID tenant = UUID.fromString(result.getTenantId()),
        decision = UUID.fromString(result.getDecisionId());
    return subscriptions
        .transactions()
        .execute(
            db ->
                db.sql(
                        "SELECT decision_id FROM taska.initial_payment_deliveries WHERE"
                            + " tenant_id=:t AND decision_id=:id")
                    .bind("t", tenant)
                    .bind("id", decision)
                    .fetch()
                    .one()
                    .map(row -> true)
                    .defaultIfEmpty(false))
        .flatMap(
            delivered -> {
              if (delivered) return Mono.just(result);
              // Never hold billing SQL open while Root processes/revalidates its own durable
              // decision.
              return delivery
                  .deliver(tenant, decision)
                  .timeout(Duration.ofSeconds(5))
                  .switchIfEmpty(
                      Mono.error(fail(DomainStatus.UNAVAILABLE, "DEPENDENCY_UNAVAILABLE")))
                  .flatMap(
                      root -> {
                        if (!root.getTenant().getId().equals(tenant.toString())
                            || !root.getTenant().getVersion().matches("[1-9][0-9]*")
                            || root.getOutcomeValue() < 1
                            || root.getOutcomeValue() > 5)
                          return Mono.error(
                              fail(DomainStatus.UNAVAILABLE, "ROOT_DELIVERY_RESPONSE_MISMATCH"));
                        return subscriptions
                            .transactions()
                            .execute(
                                db ->
                                    db.sql(
                                            "INSERT INTO"
                                                + " taska.initial_payment_deliveries(tenant_id,decision_id,root_outcome,root_version)"
                                                + " VALUES(:t,:id,:outcome,:version) ON"
                                                + " CONFLICT(tenant_id,decision_id) DO NOTHING")
                                        .bind("t", tenant)
                                        .bind("id", decision)
                                        .bind("outcome", root.getOutcome().name())
                                        .bind("version", root.getTenant().getVersion())
                                        .fetch()
                                        .rowsUpdated()
                                        .thenReturn(result));
                      });
            });
  }

  Mono<Map<String, Object>> lockSubscription(DatabaseClient db, UUID tenant) {
    return db.sql("SELECT * FROM taska.subscriptions WHERE tenant_id=:t FOR UPDATE")
        .bind("t", tenant)
        .fetch()
        .one()
        .switchIfEmpty(Mono.error(fail(DomainStatus.NOT_FOUND, "RESOURCE_NOT_FOUND")))
        .flatMap(
            subscription -> {
              if (subscription.get("active_plan_change_id") == null) return Mono.just(subscription);
              // New READ COMMITTED statement after lock acquisition: no pre-wait JOIN snapshot.
              // Every intent writer owns this subscription lock first (TAS-354).
              return db.sql(
                      "SELECT state FROM taska.subscription_plan_changes WHERE tenant_id=:t AND"
                          + " id=:id")
                  .bind("t", tenant)
                  .bind("id", subscription.get("active_plan_change_id"))
                  .fetch()
                  .one()
                  .switchIfEmpty(Mono.error(fail(DomainStatus.ABORTED, "PLAN_SELECTION_CHANGED")))
                  .map(
                      intent -> {
                        var current = new HashMap<String, Object>(subscription);
                        current.put("change_state", intent.get("state"));
                        return current;
                      });
            });
  }

  private Mono<PaymentSettlementResult> settle(
      DatabaseClient db,
      UUID tenant,
      VerifiedTenantContext c,
      TenantPaymentState state,
      Map<String, Object> subscription,
      VerifiedPaymentFact f) {
    if (f == null
        || !tenant.equals(f.tenantId())
        || f.invoiceId() == null
        || f.operationId() == null
        || f.movement() == null
        || f.movement().kind() != Kind.PAYMENT
        || !tenant.equals(f.movement().tenantId())) return Mono.error(invalid());
    return lockInvoice(db, tenant, f.invoiceId())
        .flatMap(
            i -> {
              var m = f.movement();
              if (!f.operationId().equals(i.get("operation_id"))
                  || f.merchantProfileVersion() == null
                  || !f.merchantProfileVersion()
                      .equals(
                          json.readTree(i.get("pricing_document").toString())
                              .path("profileVersion")
                              .asText())
                  || m.source() == null
                  || !m.source().method().name().equals(i.get("method"))
                  || m.currency() == null
                  || !m.currency().name().equals(i.get("currency")))
                return Mono.error(
                    fail(DomainStatus.FAILED_PRECONDITION, "PAYMENT_BINDING_MISMATCH"));
              return ledger
                  .recordConfirmed(db, tenant, m)
                  .flatMap(
                      fact ->
                          existing(db, tenant, fact.id())
                              .flatMap(
                                  previous ->
                                      previous.getInvoiceId().equals(f.invoiceId().toString())
                                          ? Mono.just(previous)
                                          : Mono.error(
                                              fail(
                                                  DomainStatus.ALREADY_EXISTS,
                                                  "FINANCIAL_FACT_CONFLICT")))
                              .switchIfEmpty(
                                  Mono.defer(
                                      () -> {
                                        if ("PREPARED".equals(subscription.get("change_state")))
                                          return Mono.error(
                                              fail(
                                                  DomainStatus.ABORTED, "FREE_TRANSITION_PENDING"));
                                        String denial = denial(state, subscription, i, m, false);
                                        if (denial != null)
                                          return save(db, tenant, c, state, i, fact, null, denial);
                                        if (subscription.get("active_plan_change_id") != null
                                            && !"PLAN_CHANGE".equals(i.get("purpose")))
                                          return Mono.error(
                                              fail(DomainStatus.ABORTED, "PLAN_SELECTION_PENDING"));
                                        return applyCoverage(
                                            db,
                                            tenant,
                                            c,
                                            state,
                                            subscription,
                                            i,
                                            fact,
                                            "FULL_TIMELY_VERIFIED");
                                      })));
            });
  }

  Mono<Map<String, Object>> lockInvoice(DatabaseClient db, UUID tenant, UUID invoice) {
    return db.sql(
"""
SELECT i.*,i.pricing_snapshot::text pricing_document,
 coalesce(w.creation_operation_id,i.operation_id) AS root_operation_id,
 EXISTS(SELECT 1 FROM taska.wire_replacements k WHERE k.tenant_id=i.tenant_id AND k.previous_id=i.id) superseded,
 billed.plan_code AS invoice_plan_code,
 EXISTS(SELECT 1 FROM taska.wire_confirmations q WHERE q.invoice_id=i.id) wire_match,
 EXISTS(SELECT 1 FROM taska.change_notices n
   JOIN taska.catalog_plan_versions announced ON announced.id=n.new_plan_version_id
   WHERE n.tenant_id=i.tenant_id AND announced.plan_code=billed.plan_code
     AND selected.plan_code=billed.plan_code AND (
       (n.state='APPLIED' AND announced.id=selected.id AND billed.version<selected.version
          AND i.issued_at<=n.effective_at)
       OR (i.purpose='RENEWAL' AND n.state IN ('NOTICE_CREATED','APPLIED')
          AND announced.id=billed.id AND billed.version>selected.version
          AND n.effective_at<=i.period_starts_at))) AS catalog_terms_compatible
FROM taska.invoices i LEFT JOIN taska.wire_replacements w ON w.tenant_id=i.tenant_id AND w.invoice_id=i.id
JOIN taska.catalog_plan_versions billed ON billed.id=i.plan_version_id
JOIN taska.subscriptions s ON s.tenant_id=i.tenant_id
JOIN taska.catalog_plan_versions selected ON selected.id=s.selected_plan_version_id
WHERE i.tenant_id=:t AND i.id=:id AND i.state<>'DRAFT' FOR UPDATE OF i
""")
        .bind("t", tenant)
        .bind("id", invoice)
        .fetch()
        .one()
        .switchIfEmpty(Mono.error(fail(DomainStatus.NOT_FOUND, "RESOURCE_NOT_FOUND")));
  }

  Mono<PaymentSettlementResult> applyReviewed(
      DatabaseClient db,
      UUID tenant,
      VerifiedTenantContext c,
      TenantPaymentState state,
      Map<String, Object> subscription,
      Map<String, Object> i,
      FinancialLedger.Fact fact) {
    var m = fact.movement();
    if (!m.source().method().name().equals(i.get("method"))
        || !m.currency().name().equals(i.get("currency")))
      return Mono.error(fail(DomainStatus.FAILED_PRECONDITION, "PAYMENT_BINDING_MISMATCH"));
    if ("PREPARED".equals(subscription.get("change_state"))
        || (subscription.get("active_plan_change_id") != null
            && !"PLAN_CHANGE".equals(i.get("purpose"))))
      return Mono.error(fail(DomainStatus.ABORTED, "PLAN_SELECTION_PENDING"));
    var denial = denial(state, subscription, i, m, true);
    if (denial != null) return Mono.error(fail(DomainStatus.FAILED_PRECONDITION, denial));
    return applyCoverage(db, tenant, c, state, subscription, i, fact, "CASE_VERIFIED");
  }

  private Mono<PaymentSettlementResult> applyCoverage(
      DatabaseClient db,
      UUID tenant,
      VerifiedTenantContext c,
      TenantPaymentState state,
      Map<String, Object> subscription,
      Map<String, Object> i,
      FinancialLedger.Fact fact,
      String reason) {
    var allocation =
        ledger
            .matchConfirmed(db, tenant, fact.id(), (UUID) i.get("id"))
            .flatMap(match -> ledger.allocateConfirmed(db, tenant, match))
            .then();
    return complete(db, tenant, c, state, subscription, i, fact, reason, allocation);
  }

  // The actual sum comes from locked matches. The evidence fact retains its original amount.
  Mono<PaymentSettlementResult> complete(
      DatabaseClient db,
      UUID tenant,
      VerifiedTenantContext c,
      TenantPaymentState state,
      Map<String, Object> subscription,
      Map<String, Object> i,
      FinancialLedger.Fact fact,
      String reason,
      Mono<Void> allocation) {
    return coverage(db, tenant, subscription, i, fact)
        .flatMap(
            coverage ->
                allocation
                    .then(
                        db.sql(
                                "UPDATE taska.invoices SET"
                                    + " state='PAID' WHERE"
                                    + " tenant_id=:t AND id=:id"
                                    + " AND state IN"
                                    + " ('OPEN','PARTIALLY_PAID')")
                            .bind("t", tenant)
                            .bind("id", i.get("id"))
                            .fetch()
                            .rowsUpdated())
                    .flatMap(
                        n ->
                            n == 1
                                ? subscriptions.grantConfirmed(db, tenant, coverage)
                                : Mono.error(fail(DomainStatus.ABORTED, "INVOICE_CHANGED")))
                    .then(save(db, tenant, c, state, i, fact, coverage, reason)));
  }

  private String denial(
      TenantPaymentState state,
      Map<String, Object> s,
      Map<String, Object> i,
      FinancialLedgerDependencies.Movement m,
      boolean reviewed) {
    Instant now = clock.instant();
    if (m.confirmedAt() == null
        || m.confirmedAt().isAfter(now)
        || m.observedAt() == null
        || m.observedAt().isAfter(now)) throw invalid();
    if (Boolean.TRUE.equals(i.get("wire_match")) && !"PAID".equals(i.get("state")))
      return "FULL_PAYMENT_REQUIRED";
    long total = ((Number) i.get("total_minor")).longValue();
    if (m.amountMinor() < total || (!reviewed && m.amountMinor() != total))
      return "FULL_PAYMENT_REQUIRED";
    return eligibility(state, s, i, m);
  }

  String eligibility(
      TenantPaymentState state,
      Map<String, Object> s,
      Map<String, Object> i,
      FinancialLedgerDependencies.Movement m) {
    return eligibility(state, s, i, m, false);
  }

  String eligibility(
      TenantPaymentState state,
      Map<String, Object> s,
      Map<String, Object> i,
      FinancialLedgerDependencies.Movement m,
      boolean reviewedRenewal) {
    if (Boolean.TRUE.equals(i.get("superseded"))
        || !Set.of("OPEN", "PARTIALLY_PAID").contains(i.get("state")))
      return "INVOICE_ALREADY_CLOSED";
    if (m.occurrence().precision() != Precision.EXACT) return "PRECISE_PAYMENT_TIME_REQUIRED";
    Instant occurred = m.occurrence().at();
    if (occurred.isAfter(m.confirmedAt())) throw invalid();
    if (occurred.isAfter(time(i, "payable_until"))) {
      if (!reviewedRenewal
          || !"RENEWAL".equals(i.get("purpose"))
          || m.source().method() != FinancialLedgerDependencies.Method.WIRE)
        return "PAYMENT_AFTER_DEADLINE";
      if (!state.getRestrictionVersion().matches("[1-9][0-9]{0,18}")
          || state.getIndependentRestrictionsList().stream()
              .anyMatch(
                  code ->
                      code == RestrictionCode.RESTRICTION_CODE_PLATFORM_BLOCK
                          || code == RestrictionCode.RESTRICTION_CODE_UNSPECIFIED
                          || code == RestrictionCode.UNRECOGNIZED)) return "RENEWAL_NOT_ELIGIBLE";
    }
    if (Set.of(
            Tenant.LifecycleValue.LIFECYCLE_OWNER_CANCELLED,
            Tenant.LifecycleValue.LIFECYCLE_DELETING,
            Tenant.LifecycleValue.LIFECYCLE_DELETED,
            Tenant.LifecycleValue.LIFECYCLE_UNSPECIFIED,
            Tenant.LifecycleValue.UNRECOGNIZED)
        .contains(state.getLifecycle())) return "TENANT_NOT_ELIGIBLE";
    if ("INITIAL".equals(i.get("purpose"))) {
      if (!Set.of(
                  Tenant.LifecycleValue.LIFECYCLE_AWAITING_PAYMENT,
                  Tenant.LifecycleValue.LIFECYCLE_AUTO_CLOSED)
              .contains(state.getLifecycle())
          || !state.getCreationOperationId().equals(i.get("root_operation_id").toString())
          || !state.getPlanVersionId().equals(i.get("plan_version_id").toString())
          || !state.hasCreationDeadlineAt()
          || i.get("creation_deadline_snapshot") == null) return "INITIAL_PAYMENT_NOT_ELIGIBLE";
      if (occurred.isAfter(Instant.parse(state.getCreationDeadlineAt()))
          || occurred.isAfter(time(i, "creation_deadline_snapshot")))
        return "PAYMENT_AFTER_DEADLINE";
    } else if (state.getLifecycle() != Tenant.LifecycleValue.LIFECYCLE_ACTIVE)
      return "TENANT_NOT_ELIGIBLE";
    if (!Objects.equals(s.get("selection_generation"), i.get("selection_generation")))
      return "PLAN_SELECTION_CHANGED";
    if (!"PLAN_CHANGE".equals(i.get("purpose"))
        && !s.get("selected_plan_version_id").equals(i.get("plan_version_id"))
        && !Boolean.TRUE.equals(i.get("catalog_terms_compatible"))) return "PLAN_SELECTION_CHANGED";
    return null;
  }

  private Mono<CoverageEvidence> coverage(
      DatabaseClient db,
      UUID tenant,
      Map<String, Object> s,
      Map<String, Object> invoice,
      FinancialLedger.Fact fact) {
    var m = fact.movement();
    PaymentSource source = PaymentSource.valueOf(m.source().method().name());
    UUID invoiceId = (UUID) invoice.get("id"),
        operation = (UUID) invoice.get("operation_id"),
        plan = (UUID) invoice.get("plan_version_id");
    Instant occurred = m.occurrence().at(), confirmed = m.confirmedAt();
    if ("PLAN_CHANGE".equals(invoice.get("purpose")))
      return PlanCoveragePolicy.evidence(
          db,
          new PlanPayment(
              tenant,
              operation,
              invoiceId,
              fact.id(),
              source,
              source == PaymentSource.PSP ? occurred : null,
              confirmed),
          clock.instant());
    return db.sql(
            "SELECT p.*,c.plan_code AS period_plan_code FROM taska.subscription_periods p JOIN"
                + " taska.catalog_plan_versions c ON c.id=p.plan_version_id WHERE p.tenant_id=:t"
                + " AND p.status='GRANTED' ORDER BY p.ends_at DESC,p.id DESC LIMIT 1")
        .bind("t", tenant)
        .fetch()
        .one()
        .map(Optional::of)
        .defaultIfEmpty(Optional.empty())
        .map(
            previous -> {
              var p = previous.orElse(Map.of());
              boolean same =
                  plan.equals(p.get("plan_version_id"))
                      || invoice.get("invoice_plan_code") != null
                          && invoice.get("invoice_plan_code").equals(p.get("period_plan_code"));
              var period =
                  SubscriptionCalendar.settled(
                      source,
                      source == PaymentSource.PSP ? occurred : null,
                      occurred,
                      confirmed,
                      same
                          && !(source == PaymentSource.WIRE
                              && occurred.isAfter(time(invoice, "payable_until"))),
                      p.isEmpty() ? null : time(p, "ends_at"),
                      p.isEmpty()
                          ? null
                          : new SubscriptionCalendar.Anchor(
                              ((Number) p.get("anchor_day")).intValue(),
                              (LocalTime) p.get("anchor_time_utc")));
              return new CoverageEvidence(
                  tenant,
                  invoiceId,
                  fact.id(),
                  plan,
                  operation,
                  period.startsAt(),
                  period.endsAt(),
                  period.anchor().day(),
                  period.anchor().timeUtc(),
                  confirmed,
                  source,
                  List.of(),
                  new SelectionBinding(null, ((Number) s.get("selection_generation")).longValue()),
                  source == PaymentSource.PSP ? occurred : null);
            });
  }

  private Mono<PaymentSettlementResult> existing(DatabaseClient db, UUID tenant, UUID fact) {
    return db.sql(
            "SELECT response FROM taska.payment_settlements WHERE tenant_id=:t AND"
                + " financial_fact_id=:fact ORDER BY outcome DESC LIMIT 1")
        .bind("t", tenant)
        .bind("fact", fact)
        .map((r, m) -> parse(r.get("response", String.class)))
        .one();
  }

  private Mono<PaymentSettlementResult> save(
      DatabaseClient db,
      UUID tenant,
      VerifiedTenantContext context,
      TenantPaymentState state,
      Map<String, Object> invoice,
      FinancialLedger.Fact fact,
      CoverageEvidence coverage,
      String reason) {
    UUID id = UUID.randomUUID();
    var b =
        PaymentSettlementResult.newBuilder()
            .setDecisionId(id.toString())
            .setTenantId(tenant.toString())
            .setInvoiceId(invoice.get("id").toString())
            .setFinancialFactId(fact.id().toString())
            .setReasonCode(reason)
            .setOutcome(
                coverage == null
                    ? PaymentSettlementResult.Outcome.OUTCOME_REVIEW_REQUIRED
                    : PaymentSettlementResult.Outcome.OUTCOME_APPLIED);
    if (coverage != null) b.setCoverageId(coverage.activationOperationId().toString());
    boolean initial = "INITIAL".equals(invoice.get("purpose"));
    b.setRequiresTenantActivation(coverage != null && initial);
    var result = b.build();
    Instant occurred =
        fact.movement().occurrence().precision() == Precision.EXACT
            ? fact.movement().occurrence().at()
            : fact.movement().occurrence().notBefore();
    var insert =
        db.sql(
                "INSERT INTO"
                    + " taska.payment_settlements(id,tenant_id,invoice_id,financial_fact_id,coverage_id,creation_operation_id,occurred_at,invoice_deadline,plan_version_id,outcome,reason_code,response)"
                    + " VALUES(:id,:t,:i,:f,:c,:op,:at,:deadline,:plan,:outcome,:reason,:response)")
            .bind("id", id)
            .bind("t", tenant)
            .bind("i", invoice.get("id"))
            .bind("f", fact.id())
            .bind("at", offset(occurred))
            .bind("deadline", invoice.get("payable_until"))
            .bind("plan", invoice.get("plan_version_id"))
            .bind("outcome", coverage == null ? "REVIEW_REQUIRED" : "APPLIED")
            .bind("reason", reason)
            .bind("response", Base64.getEncoder().encodeToString(result.toByteArray()));
    insert =
        coverage == null
            ? insert.bindNull("c", UUID.class)
            : insert.bind("c", coverage.activationOperationId());
    insert =
        initial
            ? insert.bind("op", invoice.get("root_operation_id"))
            : insert.bindNull("op", UUID.class);
    String type =
        coverage == null
            ? "PaymentSettlementReviewRequired"
            : initial ? "TenantInitialPaymentDecisionReady" : "InvoicePaid";
    return insert
        .fetch()
        .rowsUpdated()
        .then(
            db.sql(
                    "INSERT INTO"
                        + " taska.outbox_events(id,tenant_id,aggregate_type,aggregate_id,aggregate_version,event_type,schema_version,payload,operation_id,status,created_at)"
                        + " VALUES(:event,:t,'PaymentSettlement',:id,1,:type,1,CAST(:payload AS"
                        + " jsonb),:id,'NEW',:now)")
                .bind("event", UUID.randomUUID())
                .bind("t", tenant)
                .bind("id", id)
                .bind("type", type)
                .bind(
                    "payload",
                    json.writeValueAsString(
                        Map.of(
                            "decisionId",
                            id.toString(),
                            "invoiceId",
                            invoice.get("id").toString(),
                            "financialFactId",
                            fact.id().toString(),
                            "reasonCode",
                            reason,
                            "issuer",
                            "billing-service",
                            "requestId",
                            context.requestId(),
                            "rootVersion",
                            state.getVersion())))
                .bind("now", offset(clock.instant()))
                .fetch()
                .rowsUpdated())
        .thenReturn(result);
  }

  public Mono<InitialPaymentDecision> initialDecision(UUID tenant, UUID decision) {
    return service(tenant, "getTenantInitialPaymentDecision", "tenant-service", "read")
        .flatMap(
            c ->
                subscriptions
                    .transactions()
                    .execute(
                        db ->
                            db.sql(
                                    "SELECT d.* FROM taska.payment_settlements d JOIN"
                                        + " taska.subscription_periods p ON p.tenant_id=d.tenant_id"
                                        + " AND p.id=d.coverage_id WHERE d.tenant_id=:t AND"
                                        + " d.id=:id AND d.outcome='APPLIED' AND"
                                        + " d.creation_operation_id IS NOT NULL AND"
                                        + " p.status='GRANTED'")
                                .bind("t", tenant)
                                .bind("id", decision)
                                .fetch()
                                .one()
                                .switchIfEmpty(
                                    Mono.error(
                                        fail(
                                            DomainStatus.NOT_FOUND, "PAYMENT_DECISION_NOT_ACTIVE")))
                                .map(
                                    d ->
                                        InitialPaymentDecision.newBuilder()
                                            .setDecisionId(decision.toString())
                                            .setTenantId(tenant.toString())
                                            .setCreationOperationId(
                                                d.get("creation_operation_id").toString())
                                            .setInvoiceId(d.get("invoice_id").toString())
                                            .setFinancialFactId(
                                                d.get("financial_fact_id").toString())
                                            .setPlanVersionId(d.get("plan_version_id").toString())
                                            .setCoverageId(d.get("coverage_id").toString())
                                            .setOccurredAt(time(d, "occurred_at").toString())
                                            .setInvoiceDeadline(
                                                time(d, "invoice_deadline").toString())
                                            .build())));
  }

  private static Instant time(Map<String, Object> row, String field) {
    return ((OffsetDateTime) row.get(field)).toInstant();
  }

  private static OffsetDateTime offset(Instant at) {
    return at.atOffset(ZoneOffset.UTC);
  }

  static PaymentSettlementResult parse(String encoded) {
    try {
      return PaymentSettlementResult.parseFrom(Base64.getDecoder().decode(encoded));
    } catch (com.google.protobuf.InvalidProtocolBufferException e) {
      throw new IllegalStateException("Invalid settlement receipt", e);
    }
  }
}
