package ru.taska.billing;

import static ru.taska.api.b2b.v1.Refund.StateValue.*;
import static ru.taska.billing.CatalogErrors.*;
import static ru.taska.billing.RefundHistory.*;
import static ru.taska.billing.RefundPrincipal.conflict;

import com.google.protobuf.Message;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.*;
import java.time.temporal.ChronoUnit;
import java.util.*;
import java.util.function.BiFunction;
import org.springframework.r2dbc.core.DatabaseClient;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.billing.commercial.CommercialDependencies.ConfigurationSource;
import ru.taska.billing.payment.PaymentProvider;
import ru.taska.billing.payment.PaymentProviderRegistry;
import ru.taska.exception.DomainStatus;
import ru.taska.r2dbc.TenantTransactionExecutor;
import ru.taska.security.tenant.AdministrativeAccess;
import ru.taska.security.tenant.RpcContextBridge;

final class SubscriptionRefunds {
  private final TenantTransactionExecutor transactions;
  private final FinancialAccess access;
  private final RefundPrincipal principal;
  private final ConfigurationSource configurations;
  private final PaymentProviderRegistry providers;
  private final PeriodCursor cursors;
  private final Clock clock;
  private final ExcessRefunds excess;

  SubscriptionRefunds(
      TenantTransactionExecutor transactions,
      SubscriptionDependencies.FinancialReadAuthority readers,
      FinancialLedger ledger,
      SubscriptionStore subscriptions,
      ConfigurationSource configurations,
      PaymentProviderRegistry providers,
      PeriodCursor cursors,
      Clock clock,
      ExcessRefunds excess) {
    this.excess = excess;
    this.transactions = transactions;
    this.access = new FinancialAccess(readers);
    this.principal = new RefundPrincipal(ledger, subscriptions);
    this.configurations = configurations;
    this.providers = providers;
    this.cursors = cursors;
    this.clock = clock;
  }

  private Instant now() {
    return clock.instant().truncatedTo(ChronoUnit.MICROS);
  }

  private static byte[] hash(String text) {
    try {
      return MessageDigest.getInstance("SHA-256").digest(text.getBytes(StandardCharsets.UTF_8));
    } catch (java.security.NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }

  static String digest(String value) {
    return HexFormat.of().formatHex(hash(value));
  }

  private static void text(String raw) {
    if (raw.isBlank() || raw.length() > 1000 || raw.chars().anyMatch(Character::isISOControl))
      throw invalid();
  }

  private static void reference(String raw) {
    if (!raw.matches("[A-Za-z0-9._:/-]{1,200}")) throw invalid();
  }

  private static void confirmed(boolean yes) {
    if (!yes) throw fail(DomainStatus.FAILED_PRECONDITION, "CONFIRMATION_REQUIRED");
  }

  private static boolean wire(Refund r) {
    return r.getSourceMethod() == Refund.SourceMethodValue.SOURCE_METHOD_WIRE;
  }

  private Refund view(Refund r) {
    if (!r.hasSendDueAt()) return r;
    var due = Instant.parse(r.getSendDueAt());
    var at =
        r.hasSubmittedAt()
            ? Instant.parse(r.getSubmittedAt())
            : r.getState() == STATE_REJECTED ? Instant.parse(r.getDecidedAt()) : now();
    return r.toBuilder().setOverdue(at.isAfter(due)).build();
  }

  Mono<Refund> getRefund(GetRefundRpcRequest request) {
    UUID tenant = id(request.getTenantId());
    return access
        .authorize(tenant, "getRefund", false)
        .flatMap(v -> transactions.execute(db -> get(db, tenant, id(request.getRefundId()))))
        .map(row -> view(row.refund()));
  }

  Mono<RefundPage> listRefunds(ListRefundsRpcRequest request) {
    UUID tenant = id(request.getTenantId());
    return access
        .authorize(tenant, "listRefunds", false)
        .flatMap(
            v -> {
              var page = request.getPage();
              int limit = page.getLimit() == 0 ? 50 : page.getLimit();
              if (limit < 1 || limit > 100) throw invalid();
              UUID invoice = request.hasInvoiceId() ? id(request.getInvoiceId()) : null;
              String binding =
                  "refunds/" + tenant + "/" + v.actorId() + "/" + invoice + "/" + limit;
              var after = page.hasCursor() ? cursors.decode(page.getCursor(), binding) : null;
              return transactions.execute(
                  db -> {
                    var q =
                        db.sql(
                                """
                                SELECT page.snapshot,excess.* FROM (
                                  SELECT * FROM (
                                    SELECT id,tenant_id,invoice_id,requested_at,snapshot FROM taska.invoice_refund_requests
                                    UNION ALL
                                    SELECT id,tenant_id,invoice_id,evidence_completed_at,NULL::bytea FROM taska.excess_return_details
                                  ) source WHERE tenant_id=:tenant
                                """
                                    + (invoice == null ? "" : " AND invoice_id=:invoice")
                                    + (after == null ? "" : " AND (requested_at,id)<(:at,:id)")
                                    + " "
                                    + """
                                    ORDER BY requested_at DESC,id DESC LIMIT :n
                                    ) page LEFT JOIN taska.excess_return_details excess ON page.tenant_id=excess.tenant_id
                                    AND page.id=excess.id AND page.snapshot IS NULL
                                    ORDER BY page.requested_at DESC,page.id DESC
                                    """)
                            .bind("tenant", tenant)
                            .bind("n", limit + 1);
                    if (invoice != null) q = q.bind("invoice", invoice);
                    if (after != null)
                      q =
                          q.bind("at", after.createdAt().atOffset(ZoneOffset.UTC))
                              .bind("id", after.periodId());
                    return q.fetch()
                        .all()
                        .map(
                            row ->
                                view(
                                    row.get("snapshot") == null
                                        ? ExcessRefunds.project(row)
                                        : parse(ExcessRefunds.bytes(row.get("snapshot")))))
                        .collectList()
                        .map(
                            rows -> {
                              var out =
                                  RefundPage.newBuilder()
                                      .addAllItems(rows.subList(0, Math.min(limit, rows.size())));
                              if (rows.size() > limit) {
                                var last = rows.get(limit - 1);
                                out.setNextCursor(
                                    cursors.encode(
                                        binding,
                                        1,
                                        Instant.parse(last.getRequestedAt()),
                                        id(last.getId())));
                              }
                              return out.build();
                            });
                  });
            });
  }

  private Mono<Command> command(
      String tenantId,
      String action,
      String refundId,
      MutationOptions mutation,
      Message payload,
      String reason,
      String evidence) {
    UUID tenant = id(tenantId);
    return access
        .authorize(tenant, action, true)
        .map(
            v -> {
              var claims = RpcContextBridge.details(v).getContext();
              boolean admin =
                  AdministrativeAccess.selectedWeb(claims)
                      && claims.getAdministrativeLevel() == AdminGrant.LevelValue.LEVEL_MODIFY;
              boolean operation = !"requestFullSubscriptionRefund".equals(action);
              if (operation && !admin) throw fail(DomainStatus.PERMISSION_DENIED, "SCOPE_DENIED");
              String version = mutation.getExpectedVersion();
              if (operation) {
                id(refundId);
                if (!version.matches("[1-9][0-9]{0,18}")) throw invalid();
              } else if (!version.isEmpty()) throw invalid();
              if (!payload.getUnknownFields().asMap().isEmpty()) throw invalid();
              var fingerprint =
                  hash(
                      action
                          + "/"
                          + refundId
                          + "/"
                          + version
                          + "/"
                          + Base64.getEncoder().encodeToString(payload.toByteArray()));
              return new Command(
                  tenant,
                  id(v.actorId()),
                  id(mutation.getIdempotencyKey()),
                  action,
                  version,
                  fingerprint,
                  reason,
                  evidence);
            });
  }

  private Mono<Refund> execute(Command c, BiFunction<DatabaseClient, Command, Mono<Refund>> work) {
    return transactions.execute(
        db ->
            BillingProfiles.lock(db, c.tenant())
                .then(replay(db, c))
                .switchIfEmpty(
                    Mono.defer(
                        () ->
                            work.apply(db, c)
                                .map(this::view)
                                .flatMap(result -> audit(db, c, result)))));
  }

  private Mono<Stored> current(DatabaseClient db, Command c, String refundId) {
    return get(db, c.tenant(), id(refundId))
        .map(
            row -> {
              if (!row.refund().getVersion().equals(c.expectedVersion()))
                throw fail(DomainStatus.ABORTED, "VERSION_CONFLICT");
              return row;
            });
  }

  Mono<Refund> requestFullSubscriptionRefund(RequestFullSubscriptionRefundRpcRequest request) {
    var p = request.getPayload();
    return command(
            request.getTenantId(),
            "requestFullSubscriptionRefund",
            "",
            request.getMutation(),
            p,
            "",
            "")
        .flatMap(
            c ->
                execute(
                    c,
                    (db, cmd) -> {
                      confirmed(p.getConfirmed());
                      text(p.getReason());
                      if (p.getReasonCodeValue() < 1
                          || p.getReasonCodeValue() > 3
                          || p.getInvoiceId().isEmpty() == p.getPaymentId().isEmpty())
                        throw invalid();
                      boolean byInvoice = !p.getInvoiceId().isEmpty();
                      var query =
                          byInvoice
                              ? "SELECT id AS invoice FROM taska.invoices WHERE tenant_id=:t AND"
                                  + " id=:id"
                              : "SELECT invoice_id AS invoice FROM taska.payment_allocations WHERE"
                                  + " tenant_id=:t AND payment_fact_id=:id";
                      return db.sql(query)
                          .bind("t", cmd.tenant())
                          .bind("id", id(byInvoice ? p.getInvoiceId() : p.getPaymentId()))
                          .map((row, meta) -> row.get("invoice", UUID.class))
                          .one()
                          .switchIfEmpty(
                              Mono.error(fail(DomainStatus.NOT_FOUND, "RESOURCE_NOT_FOUND")))
                          .flatMap(
                              invoice ->
                                  db.sql(
                                          """
                                          SELECT snapshot FROM taska.invoice_refund_requests WHERE tenant_id=:t AND invoice_id=:invoice
                                            AND state NOT IN ('FAILED','REJECTED','CONFIRMED')
                                          """)
                                      .bind("t", cmd.tenant())
                                      .bind("invoice", invoice)
                                      .map((row, meta) -> parse(row.get("snapshot", byte[].class)))
                                      .one()
                                      .switchIfEmpty(
                                          Mono.defer(
                                              () ->
                                                  RefundPrincipal.lock(db, cmd.tenant(), invoice)
                                                      .flatMap(
                                                          parts ->
                                                              insert(
                                                                  db,
                                                                  requested(
                                                                      cmd, p, invoice, parts))))));
                    }));
  }

  private Refund requested(
      Command cmd, RefundRequest p, UUID invoice, List<RefundPrincipal.Part> parts) {
    var head = parts.getFirst();
    long total = parts.stream().mapToLong(RefundPrincipal.Part::amount).reduce(0, Math::addExact);
    var amount =
        Money.newBuilder()
            .setAmountMinor(Long.toString(total))
            .setExponent(2)
            .setCurrency(Money.CurrencyValue.valueOf("CURRENCY_" + head.currency()));
    var r =
        Refund.newBuilder()
            .setTenantId(cmd.tenant().toString())
            .setId(UUID.randomUUID().toString())
            .setRequestedBy(cmd.actor().toString())
            .setRequestedAt(now().toString())
            .setReason(p.getReason())
            .setReasonCode(p.getReasonCode())
            .setKind(Refund.KindValue.KIND_SUBSCRIPTION_FULL)
            .setSourceMethod(Refund.SourceMethodValue.valueOf("SOURCE_METHOD_" + head.method()))
            .setAmount(amount)
            .setInvoiceId(invoice.toString())
            .setPaymentId(head.payment().toString())
            .addAllPaymentIds(parts.stream().map(x -> x.payment().toString()).toList())
            .setVersion("1")
            .setState(STATE_REQUESTED);
    if (head.method().equals("WIRE"))
      r.setAwaitingEvidence(true).setFeeBearer(RefundSlaSnapshot.FeeBearerValue.FEE_BEARER_TASKA);
    return r.build();
  }

  private static Refund.Builder next(Refund r, Refund.StateValue state) {
    return r.toBuilder()
        .setState(state)
        .setVersion(Long.toString(Math.incrementExact(Long.parseLong(r.getVersion()))));
  }

  Mono<Refund> decideRefund(DecideRefundRpcRequest request) {
    var p = request.getPayload();
    String key = request.getRefundId();
    var check =
        command(
            request.getTenantId(),
            "decideRefund",
            key,
            request.getMutation(),
            p,
            p.getReason(),
            p.getEvidenceReference());
    return check.flatMap(
        c ->
            transactions
                .execute(db -> replay(db, c))
                .switchIfEmpty(
                    Mono.defer(
                        () -> {
                          Mono<MerchantConfigurationSnapshot> source =
                              p.hasEvidenceReference()
                                  ? configurations.current().onErrorResume(e -> Mono.empty())
                                  : Mono.empty();
                          return source
                              .defaultIfEmpty(MerchantConfigurationSnapshot.getDefaultInstance())
                              .flatMap(
                                  config ->
                                      check.flatMap(
                                          valid ->
                                              execute(
                                                  valid,
                                                  (db, cmd) ->
                                                      current(db, cmd, key)
                                                          .flatMap(
                                                              row ->
                                                                  decide(
                                                                      db,
                                                                      cmd,
                                                                      row.refund(),
                                                                      p,
                                                                      config)))));
                        })));
  }

  private Mono<Refund> decide(
      DatabaseClient db,
      Command c,
      Refund r,
      RefundDecisionRequest p,
      MerchantConfigurationSnapshot profile) {
    confirmed(p.getConfirmed());
    text(p.getReason());
    if (ExcessRefunds.excess(r)) {
      if (r.getState() != STATE_REQUESTED
          || p.hasEvidenceReference()
          || (p.hasReasonCode() && p.getReasonCode() != r.getReasonCode())) throw conflict();
      var decision = ManageSettlementCaseRequest.newBuilder();
      switch (p.getDecision()) {
        case DECISION_APPROVE ->
            decision.setAction(ManageSettlementCaseRequest.Action.APPROVE_RETURN);
        case DECISION_REJECT ->
            decision
                .setAction(ManageSettlementCaseRequest.Action.REJECT_RETURN)
                .setReasonCode(p.getReason());
        default -> throw invalid();
      }
      return excess.change(db, r, decision);
    }
    if (r.getState() != STATE_REQUESTED || r.getRequestedBy().equals(c.actor().toString()))
      throw conflict();
    if (p.hasReasonCode() && p.getReasonCode() != r.getReasonCode()) throw invalid();
    Instant at = now();
    if (p.getDecisionValue() == 2) {
      return update(
          db,
          next(r, STATE_REJECTED).setDecidedAt(at.toString()).setAwaitingEvidence(false).build(),
          null);
    }
    boolean evidenceOnly = p.getDecisionValue() == 3;
    if (!evidenceOnly && p.getDecisionValue() != 1) throw invalid();
    boolean need = wire(r) && !r.hasEvidenceCompletedAt();
    if (evidenceOnly && !need || !need && p.hasEvidenceReference()) throw conflict();
    if (need) reference(p.getEvidenceReference());
    return RefundPrincipal.lock(db, c.tenant(), id(r.getInvoiceId()))
        .flatMap(
            parts -> {
              var previous =
                  need
                      ? WireRefundCalendar.freeze(
                          db, r, profile, parts.getFirst().environment(), at)
                      : Mono.just(r);
              return previous.flatMap(
                  frozen -> {
                    var result = next(frozen, evidenceOnly ? STATE_REQUESTED : STATE_APPROVED);
                    if (!evidenceOnly) result.setDecidedAt(at.toString());
                    return update(db, result.build(), null);
                  });
            });
  }

  private record Submission(Refund receipt, RefundPrincipal.Part source) {}

  private record Adapter(
      PaymentProvider provider, PaymentProvider.Merchant merchant, PaymentProvider.Money money) {}

  private Adapter adapter(RefundPrincipal.Part part) {
    if (providers == null || part.version() == null) throw WireRefundCalendar.unavailable();
    var env =
        part.environment().equals("LIVE")
            ? PaymentProvider.Environment.LIVE
            : PaymentProvider.Environment.TEST;
    var merchant = new PaymentProvider.Merchant(part.account(), env);
    try {
      return new Adapter(
          providers.require(part.provider(), merchant, part.version()),
          merchant,
          new PaymentProvider.Money(part.amount(), part.currency()));
    } catch (ru.taska.billing.payment.ProviderException e) {
      throw WireRefundCalendar.unavailable();
    }
  }

  Mono<Refund> submitRefund(SubmitRefundRpcRequest request) {
    var p = request.getPayload();
    var rid = request.getRefundId();
    return command(
            request.getTenantId(),
            "submitRefund",
            rid,
            request.getMutation(),
            p,
            "",
            p.getEvidenceReference())
        .flatMap(
            c ->
                transactions.execute(
                    db ->
                        BillingProfiles.lock(db, c.tenant())
                            .then(replay(db, c))
                            .map(old -> new Submission(old, null))
                            .switchIfEmpty(
                                Mono.defer(
                                    () ->
                                        current(db, c, rid)
                                            .flatMap(row -> submit(db, c, row.refund(), p))))))
        .flatMap(this::dispatch);
  }

  private Mono<Submission> submit(
      DatabaseClient db, Command c, Refund r, RefundSubmissionRequest payload) {
    confirmed(payload.getConfirmed());
    reference(payload.getExternalReference());
    reference(payload.getEvidenceReference());
    if (ExcessRefunds.excess(r)) {
      if (r.getState() != STATE_APPROVED) throw conflict();
      return excess
          .change(
              db,
              r,
              ManageSettlementCaseRequest.newBuilder()
                  .setAction(ManageSettlementCaseRequest.Action.RECORD_SUBMISSION)
                  .setSubmissionReferenceSha256(digest(payload.getExternalReference())))
          .map(this::view)
          .flatMap(receipt -> audit(db, c, receipt))
          .map(receipt -> new Submission(receipt, null));
    }
    if (r.getState() != STATE_APPROVED || r.getRequestedBy().equals(c.actor().toString()))
      throw conflict();
    return RefundPrincipal.lockForSubmission(db, c.tenant(), id(r.getInvoiceId()))
        .flatMap(
            parts -> {
              var source = parts.getFirst();
              if (!wire(r)) adapter(source);
              var started = next(r, STATE_SUBMITTING).setSubmittedAt(now().toString()).build();
              return update(db, view(started), wire(r) ? payload.getExternalReference() : null)
                  .flatMap(receipt -> audit(db, c, receipt))
                  .map(receipt -> new Submission(receipt, wire(r) ? null : source));
            });
  }

  /**
   * The command receipt is always the committed SUBMITTING state. GET returns subsequent outcomes.
   */
  private Mono<Refund> dispatch(Submission sent) {
    var receipt = sent.receipt();
    var part = sent.source();
    if (part == null) return Mono.just(receipt);
    var a = adapter(part);
    var key = "refund-" + receipt.getId();
    return Mono.defer(
            () ->
                a.provider()
                    .refund(a.merchant(), part.external(), a.money(), id(receipt.getId()), key))
        .timeout(Duration.ofSeconds(5))
        .filter(result -> key.equals(result.providerIdempotencyKey()) && matches(result, part))
        .onErrorResume(error -> Mono.empty())
        .singleOptional()
        .flatMap(
            result -> {
              var state =
                  result
                      .map(PaymentProvider.Refund::state)
                      .orElse(PaymentProvider.RefundState.UNKNOWN);
              var outcome =
                  switch (state) {
                    case DECLINED -> STATE_FAILED;
                    case UNKNOWN -> STATE_UNKNOWN;
                    case PENDING, SUCCEEDED -> STATE_SUBMITTING;
                  };
              // Even a positive dispatch is reconciled against the original PSP before crediting
              // money.
              String providerReference =
                  result.map(PaymentProvider.Refund::providerRefundId).orElse("");
              return transactions.execute(
                  db ->
                      BillingProfiles.lock(db, id(receipt.getTenantId()))
                          .then(get(db, id(receipt.getTenantId()), id(receipt.getId())))
                          .flatMap(
                              current ->
                                  current.refund().getVersion().equals(receipt.getVersion())
                                      ? update(
                                          db, next(receipt, outcome).build(), providerReference)
                                      : Mono.just(current.refund())));
            })
        .thenReturn(receipt);
  }

  private boolean matches(PaymentProvider.Refund result, RefundPrincipal.Part part) {
    return result.providerRefundId() != null
        && result.providerRefundId().matches("[A-Za-z0-9._:/-]{1,200}")
        && part.external().equals(result.providerPaymentId())
        && result.amount() != null
        && result.amount().amountMinor() == part.amount()
        && part.currency().equals(result.amount().currency());
  }

  private record Check(Stored row, RefundPrincipal.Part part) {}

  Mono<Refund> confirmRefund(ConfirmRefundRpcRequest request) {
    var p = request.getPayload();
    var rid = request.getRefundId();
    var check =
        command(
            request.getTenantId(),
            "confirmRefund",
            rid,
            request.getMutation(),
            p,
            "",
            p.getEvidenceReference());
    return check.flatMap(
        c ->
            transactions
                .execute(db -> replay(db, c))
                .switchIfEmpty(
                    Mono.defer(
                        () -> {
                          confirmed(p.getConfirmed());
                          reference(p.getEvidenceReference());
                          reference(p.getExternalReference());
                          return transactions
                              .execute(
                                  db ->
                                      BillingProfiles.lock(db, c.tenant())
                                          .then(current(db, c, rid))
                                          .flatMap(row -> checkConfirmation(db, c, row, p)))
                              .flatMap(input -> verified(input, p.getExternalReference()))
                              .flatMap(
                                  state ->
                                      check.flatMap(
                                          valid ->
                                              execute(
                                                  valid,
                                                  (db, cmd) ->
                                                      current(db, cmd, rid)
                                                          .flatMap(
                                                              row ->
                                                                  confirm(
                                                                      db,
                                                                      cmd,
                                                                      row.refund(),
                                                                      p,
                                                                      state)))));
                        })));
  }

  private Mono<Check> checkConfirmation(
      DatabaseClient db, Command c, Stored row, RefundConfirmationRequest p) {
    var r = row.refund();
    if (ExcessRefunds.excess(r)) {
      if (r.getState() != STATE_SUBMITTING) throw conflict();
      return Mono.just(new Check(row, null));
    }
    if ((r.getState() != STATE_SUBMITTING && r.getState() != STATE_UNKNOWN)
        || r.getRequestedBy().equals(c.actor().toString())
        || row.reference() != null && !p.getExternalReference().equals(row.reference()))
      throw conflict();
    return RefundPrincipal.lock(db, c.tenant(), id(r.getInvoiceId()))
        .map(parts -> new Check(row, parts.getFirst()));
  }

  private Mono<PaymentProvider.RefundState> verified(Check input, String external) {
    if (wire(input.row().refund())) return Mono.just(PaymentProvider.RefundState.SUCCEEDED);
    var part = input.part();
    var a = adapter(part);
    return a.provider()
        .fetchRefund(a.merchant(), part.external(), external)
        .timeout(Duration.ofSeconds(5))
        .filter(result -> matches(result, part) && external.equals(result.providerRefundId()))
        .map(PaymentProvider.Refund::state)
        .onErrorReturn(PaymentProvider.RefundState.UNKNOWN)
        .defaultIfEmpty(PaymentProvider.RefundState.UNKNOWN);
  }

  private Mono<Refund> confirm(
      DatabaseClient db,
      Command c,
      Refund r,
      RefundConfirmationRequest p,
      PaymentProvider.RefundState state) {
    if (state != PaymentProvider.RefundState.SUCCEEDED) {
      var outcome = state == PaymentProvider.RefundState.DECLINED ? STATE_FAILED : STATE_UNKNOWN;
      return update(db, next(r, outcome).build(), null);
    }
    Instant at = now();
    Instant occurrence;
    try {
      occurrence = Instant.parse(p.getConfirmedAt());
    } catch (DateTimeException e) {
      throw invalid();
    }
    if (occurrence.getNano() % 1000 != 0
        || occurrence.isAfter(at)
        || occurrence.isBefore(Instant.parse(r.getSubmittedAt()))) throw invalid();
    if (ExcessRefunds.excess(r)) return excess.confirm(db, r, p, c.actor(), occurrence, at);
    var result = next(r, STATE_CONFIRMED).setConfirmedAt(occurrence.toString()).build();
    return RefundPrincipal.lock(db, c.tenant(), id(r.getInvoiceId()))
        .flatMap(
            parts ->
                principal
                    .confirm(
                        db,
                        r,
                        parts,
                        c.actor(),
                        p.getExternalReference(),
                        p.getEvidenceReference(),
                        occurrence,
                        at)
                    .then(update(db, result, p.getExternalReference())));
  }
}
