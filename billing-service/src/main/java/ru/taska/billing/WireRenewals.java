package ru.taska.billing;

import static ru.taska.billing.CatalogErrors.*;

import java.time.*;
import java.time.temporal.ChronoUnit;
import java.util.*;
import org.springframework.r2dbc.core.DatabaseClient;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.exception.DomainStatus;
import ru.taska.r2dbc.TenantTransactionExecutor;
import ru.taska.security.tenant.*;

/** Billing owns the obligation and admission receipt. The delivery service owns recipient data. */
final class WireRenewals {
  interface Sender {
    Mono<NotificationAdmission> send(UUID tenant, UUID notice);
  }

  record Candidate(UUID tenant, UUID period, CreateInvoiceRequest payload) {}

  private final TenantTransactionExecutor tx;
  private final InvoiceStore invoices;
  private final WirePolicy policy;
  private final PaymentSettlementDependencies.TenantAuthority root;
  private final Sender sender;
  private final Clock clock;
  private final Duration lead;
  private final Duration validity;

  WireRenewals(
      SubscriptionStore subscriptions,
      InvoiceStore invoices,
      WirePolicy policy,
      PaymentSettlementDependencies.TenantAuthority root,
      Sender sender,
      Clock clock,
      Duration lead,
      Duration validity) {
    this.tx = subscriptions.transactions();
    this.invoices = invoices;
    this.policy = policy;
    this.root = root;
    this.sender = sender;
    this.clock = clock;
    if (lead.isNegative()
        || lead.isZero()
        || lead.compareTo(Duration.ofDays(31)) > 0
        || validity.compareTo(Duration.ofDays(1)) < 0
        || validity.compareTo(Duration.ofDays(30)) > 0)
      throw new IllegalArgumentException("Invalid WIRE renewal timing");
    this.lead = lead;
    this.validity = validity;
  }

  private Instant now() {
    return clock.instant().truncatedTo(ChronoUnit.MICROS);
  }

  Mono<Integer> run(UUID tenant) {
    return VerifiedTenantContext.current()
        .flatMap(
            v -> {
              var c = RpcContextBridge.details(v).getContext();
              if (!tenant.toString().equals(v.tenantId())
                  || !"issueRenewalInvoice".equals(v.action())
                  || c.getCredentialKind() != CredentialKind.CREDENTIAL_KIND_SERVICE
                  || !"billing-service".equals(c.getIssuerService())
                  || !"billing-service".equals(c.getServiceIdentity())
                  || !"BILLING_WIRE_RENEWAL".equals(c.getServicePurpose())
                  || !v.scopes().equals(Set.of("write")))
                throw fail(DomainStatus.PERMISSION_DENIED, "SCOPE_DENIED");
              // Drain committed notices even while issuance is disabled or no longer in the lead
              // window.
              return dispatch(tenant)
                  .flatMap(
                      first ->
                          candidate(tenant)
                              .flatMap(this::issue)
                              .then(dispatch(tenant))
                              .map(second -> first + second));
            });
  }

  private Mono<Candidate> candidate(UUID tenant) {
    return tx.execute(
        db ->
            due(db, tenant, now())
                .flatMap(
                    row -> {
                      var period = (UUID) row.get("id");
                      return PlanTermsStore.renewalPlan(
                              db,
                              tenant,
                              (UUID) row.get("plan_version_id"),
                              WireBook.at(row, "ends_at"))
                          .flatMap(
                              plan ->
                                  BillingProfiles.load(db, tenant)
                                      .map(
                                          profile -> {
                                            var builder =
                                                CreateInvoiceRequest.newBuilder()
                                                    .setPlanVersionId(plan.toString())
                                                    .setPurpose(
                                                        CreateInvoiceRequest.PurposeValue
                                                            .PURPOSE_RENEWAL)
                                                    .setCurrency(
                                                        CreateInvoiceRequest.CurrencyValue
                                                            .CURRENCY_EUR)
                                                    .setPaymentMethod(
                                                        CreateInvoiceRequest.PaymentMethodValue
                                                            .PAYMENT_METHOD_WIRE);
                                            if (!profile.hasBuyer()
                                                && "0".equals(profile.getVersion()))
                                              builder.setBuyer(
                                                  InvoiceStore.parsed((String) row.get("snapshot"))
                                                      .getBuyer());
                                            return new Candidate(
                                                tenant,
                                                period,
                                                BillingProfiles.bind(profile, builder.build()));
                                          }));
                    }));
  }

  private Mono<Map<String, Object>> due(DatabaseClient db, UUID tenant, Instant now) {
    return db.sql(
            """
             SELECT p.id,p.plan_version_id,p.ends_at,i.snapshot FROM taska.subscriptions s
               JOIN taska.subscription_periods p ON p.tenant_id=s.tenant_id
               JOIN taska.invoices i ON i.tenant_id=p.tenant_id AND i.id=p.invoice_id
              WHERE s.tenant_id=:t AND s.renewal_enabled AND NOT s.renewal_cancelled
                AND s.ownership_transfer_id IS NULL AND s.active_plan_change_id IS NULL
                AND p.status='GRANTED' AND p.payment_source='WIRE' AND p.starts_at<=:now
                AND p.ends_at>:now AND p.ends_at<=:boundary
                AND NOT EXISTS(SELECT 1 FROM taska.subscription_periods later
                   WHERE later.tenant_id=s.tenant_id AND later.status='GRANTED' AND later.ends_at>p.ends_at)
                AND NOT EXISTS(SELECT 1 FROM taska.wire_renewal_notices n
                   WHERE n.tenant_id=s.tenant_id AND n.source_period_id=p.id)
              ORDER BY p.ends_at DESC,p.id LIMIT 1
            """)
        .bind("t", tenant)
        .bind("now", WireBook.offset(now))
        .bind("boundary", WireBook.offset(now.plus(lead)))
        .fetch()
        .one();
  }

  private Mono<Void> issue(Candidate candidate) {
    var tenant = candidate.tenant();
    return policy
        .current()
        .filter(settings -> settings.live(now()))
        .flatMap(
            settings ->
                root.current(tenant)
                    .filter(
                        state ->
                            tenant.toString().equals(state.getTenantId())
                                && state.getLifecycle() == Tenant.LifecycleValue.LIFECYCLE_ACTIVE
                                && state.getRestrictionVersion().matches("[1-9][0-9]{0,18}")
                                && state.getIndependentRestrictionsList().stream()
                                    .noneMatch(
                                        r ->
                                            r == RestrictionCode.RESTRICTION_CODE_PLATFORM_BLOCK
                                                || r == RestrictionCode.RESTRICTION_CODE_UNSPECIFIED
                                                || r == RestrictionCode.UNRECOGNIZED))
                    .flatMap(state -> invoices.prepare(tenant, candidate.payload()))
                    .flatMap(
                        quote ->
                            tx.execute(
                                db ->
                                    BillingProfiles.lock(db, tenant)
                                        .then(Mono.defer(() -> due(db, tenant, now())))
                                        .filter(
                                            row ->
                                                settings.live(now())
                                                    && candidate.period().equals(row.get("id")))
                                        .flatMap(
                                            ignored ->
                                                invoices.issueWire(
                                                    db, candidate, quote, now(), validity))
                                        .filter(
                                            invoice ->
                                                invoice.getPaymentMethod()
                                                    == Invoice.PaymentMethodValue
                                                        .PAYMENT_METHOD_WIRE)
                                        .flatMap(invoice -> enqueue(db, candidate, invoice)))))
        .then();
  }

  private Mono<Void> enqueue(DatabaseClient db, Candidate candidate, Invoice invoice) {
    return db.sql(
            """
            INSERT INTO taska.wire_renewal_notices(tenant_id,notice_id,source_period_id,invoice_id,issued_at)
             SELECT tenant_id,gen_random_uuid(),:source,id,issued_at FROM taska.invoices
             WHERE tenant_id=:t AND id=:invoice AND method='WIRE' AND purpose='RENEWAL'
               AND state IN ('OPEN','PARTIALLY_PAID') AND payable_until>=:now
             ON CONFLICT(tenant_id,source_period_id) DO NOTHING
            """)
        .bind("t", candidate.tenant())
        .bind("source", candidate.period())
        .bind("invoice", UUID.fromString(invoice.getId()))
        .bind("now", WireBook.offset(now()))
        .fetch()
        .rowsUpdated()
        .then();
  }

  private Mono<Integer> dispatch(UUID tenant) {
    return tx.execute(
            db ->
                db.sql(
                        """
                         SELECT n.notice_id FROM taska.wire_renewal_notices n
                          LEFT JOIN taska.wire_renewal_receipts r USING(tenant_id,notice_id)
                          WHERE n.tenant_id=:t AND r.notice_id IS NULL ORDER BY n.issued_at,n.notice_id LIMIT 5
                        """)
                    .bind("t", tenant)
                    .map((r, m) -> r.get("notice_id", UUID.class))
                    .all()
                    .collectList())
        .flatMapMany(Flux::fromIterable)
        .concatMap(
            id ->
                sender
                    .send(tenant, id)
                    .switchIfEmpty(Mono.error(unavailable()))
                    .flatMap(receipt -> acknowledge(tenant, id, receipt)))
        .reduce(0, Integer::sum);
  }

  private Mono<Integer> acknowledge(UUID tenant, UUID notice, NotificationAdmission receipt) {
    if (!notice.toString().equals(receipt.getEventId())
        || receipt.getInboxCreated() != 1
        || receipt.getDeliveryRequestsCreated() < 1
        || !receipt.hasMandatoryInboxId()
        || !receipt.hasInboxCreatedAt()) return Mono.error(unavailable());
    var created = WireBook.instant(receipt.getInboxCreatedAt());
    if (created.isAfter(now().plusSeconds(30))) throw unavailable();
    var inbox = PlanTermsAuthority.uuid(receipt.getMandatoryInboxId());
    // Concurrent acknowledgements can collide on either the notice or the inbox key.
    return tx.execute(
        db ->
            db.sql(
                    """
                    INSERT INTO taska.wire_renewal_receipts(tenant_id,notice_id,inbox_id,created_at)
                      VALUES(:t,:notice,:inbox,:time) ON CONFLICT DO NOTHING
                    """)
                .bind("t", tenant)
                .bind("notice", notice)
                .bind("inbox", inbox)
                .bind("time", WireBook.offset(created))
                .fetch()
                .rowsUpdated()
                .flatMap(
                    written -> {
                      if (written == 1L) return Mono.just(1);
                      // A separate READ COMMITTED statement sees the winning transaction.
                      return db.sql(
                              """
                              SELECT 1 FROM taska.wire_renewal_receipts
                               WHERE tenant_id=:t AND notice_id=:notice
                                 AND inbox_id=:inbox AND created_at=:time
                              """)
                          .bind("t", tenant)
                          .bind("notice", notice)
                          .bind("inbox", inbox)
                          .bind("time", WireBook.offset(created))
                          .map((row, metadata) -> 0)
                          .one()
                          .switchIfEmpty(Mono.error(unavailable()));
                    }));
  }

  private static RuntimeException unavailable() {
    return fail(DomainStatus.UNAVAILABLE, "MANDATORY_INBOX_RECEIPT_REQUIRED");
  }
}
