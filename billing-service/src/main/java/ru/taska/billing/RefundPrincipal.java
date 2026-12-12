package ru.taska.billing;

import static ru.taska.billing.CatalogErrors.fail;

import java.time.*;
import java.util.*;
import org.springframework.r2dbc.core.DatabaseClient;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.Refund;
import ru.taska.billing.FinancialLedgerDependencies.*;
import ru.taska.billing.FinancialLedgerDependencies.Currency;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;

/**
 * Re-read immutable allocations and remaining principal while holding every original payment lock.
 */
final class RefundPrincipal {
  record Part(
      UUID allocation,
      UUID payment,
      String method,
      String provider,
      String account,
      String environment,
      String external,
      String payer,
      long amount,
      String currency,
      String version) {}

  static DomainException conflict() {
    return fail(DomainStatus.FAILED_PRECONDITION, "INVALID_STATE");
  }

  static Mono<List<Part>> lockForSubmission(DatabaseClient db, UUID tenant, UUID invoice) {
    return lock(db, tenant, invoice)
        .flatMap(
            parts ->
                db.sql(
                        """
                        SELECT EXISTS (
                          SELECT 1 FROM taska.disputes
                          WHERE tenant_id=:t AND invoice_id=:i AND final_outcome IS NULL
                        ) disputed
                        """)
                    .bind("t", tenant)
                    .bind("i", invoice)
                    .map((r, m) -> r.get("disputed", Boolean.class))
                    .one()
                    .flatMap(disputed -> disputed ? Mono.error(conflict()) : Mono.just(parts)));
  }

  static Mono<List<Part>> lock(DatabaseClient db, UUID tenant, UUID invoice) {
    return db.sql(
            """
            SELECT total_minor FROM taska.invoices
             WHERE tenant_id=:t AND id=:i AND state='PAID' FOR UPDATE
            """)
        .bind("t", tenant)
        .bind("i", invoice)
        .map((r, m) -> r.get("total_minor", Long.class))
        .one()
        .switchIfEmpty(Mono.error(conflict()))
        .flatMap(
            total ->
                db.sql(
                        """
                        SELECT p.id FROM taska.payment_allocations a
                        JOIN taska.payment_facts p ON p.tenant_id=a.tenant_id AND p.id=a.payment_fact_id
                        WHERE a.tenant_id=:t AND a.invoice_id=:i ORDER BY p.id FOR UPDATE OF p
                        """)
                    .bind("t", tenant)
                    .bind("i", invoice)
                    .fetch()
                    .all()
                    .then()
                    .then(Mono.defer(() -> parts(db, tenant, invoice, total))));
  }

  private static Mono<List<Part>> parts(DatabaseClient db, UUID tenant, UUID invoice, long total) {
    return db.sql(
            """
            SELECT a.id allocation,p.id payment,p.provider,p.provider_account_id,p.environment,
                   p.external_fact_id,p.payer_ref,p.source_method,a.amount_minor,p.currency,
                   i.pricing_snapshot->>'profileVersion' merchant_version,
                   (SELECT coalesce(sum(CASE WHEN f.fact_kind='CHARGEBACK_REVERSAL' THEN -f.amount_minor::numeric
                            ELSE f.amount_minor::numeric END),0) FROM taska.payment_facts f
                    WHERE f.tenant_id=a.tenant_id AND f.allocation_id=a.id) returned
            FROM taska.payment_allocations a
            JOIN taska.invoices i ON i.tenant_id=a.tenant_id AND i.id=a.invoice_id
            JOIN taska.payment_facts p ON p.tenant_id=a.tenant_id AND p.id=a.payment_fact_id
            WHERE a.tenant_id=:t AND a.invoice_id=:i ORDER BY p.id,a.id
            """)
        .bind("t", tenant)
        .bind("i", invoice)
        .map(
            (r, m) -> {
              if (r.get("returned", java.math.BigDecimal.class).signum() != 0) throw conflict();
              return new Part(
                  r.get("allocation", UUID.class),
                  r.get("payment", UUID.class),
                  r.get("source_method", String.class),
                  r.get("provider", String.class),
                  r.get("provider_account_id", String.class),
                  r.get("environment", String.class),
                  r.get("external_fact_id", String.class),
                  r.get("payer_ref", String.class),
                  r.get("amount_minor", Long.class),
                  r.get("currency", String.class),
                  r.get("merchant_version", String.class));
            })
        .all()
        .collectList()
        .map(
            parts -> {
              if (parts.isEmpty()
                  || parts.stream().mapToLong(Part::amount).reduce(0, Math::addExact) != total)
                throw conflict();
              var head = parts.getFirst();
              for (var p : parts) {
                if (!p.method.equals(head.method)
                    || !p.environment.equals(head.environment)
                    || !p.currency.equals(head.currency)
                    || !p.account.equals(head.account)
                    || !p.provider.equals(head.provider)
                    || !Objects.equals(p.payer, head.payer)) throw conflict();
              }
              // A PSP operation is scoped to one charge. Split bank payments share one bank return.
              if (head.method.equals("PSP") && parts.size() != 1) throw conflict();
              return List.copyOf(parts);
            });
  }

  private final FinancialLedger ledger;
  private final SubscriptionStore subscriptions;

  RefundPrincipal(FinancialLedger ledger, SubscriptionStore subscriptions) {
    this.ledger = ledger;
    this.subscriptions = subscriptions;
  }

  Mono<Void> confirm(
      DatabaseClient db,
      Refund r,
      List<Part> parts,
      UUID actor,
      String external,
      String evidence,
      Instant occurred,
      Instant now) {
    UUID tenant = UUID.fromString(r.getTenantId());
    return Flux.fromIterable(parts)
        .concatMap(
            p -> {
              String id =
                  p.method.equals("WIRE")
                      ? "bank-return:" + SubscriptionRefunds.digest(external) + ":" + p.allocation
                      : external;
              var source =
                  new Source(
                      p.provider,
                      p.account,
                      Environment.valueOf(p.environment),
                      id,
                      Method.valueOf(p.method));
              var movement =
                  new Movement(
                      tenant,
                      source,
                      Kind.REFUND,
                      p.payment,
                      p.allocation,
                      p.amount,
                      Currency.valueOf(p.currency),
                      new Occurrence(Precision.EXACT, occurred, null, null),
                      now,
                      now,
                      actor,
                      p.payer,
                      evidence,
                      SubscriptionRefunds.digest(evidence));
              return ledger.recordConfirmed(db, tenant, movement);
            })
        .then(Mono.defer(() -> revoke(db, tenant, r, now)));
  }

  private Mono<Void> revoke(DatabaseClient db, UUID tenant, Refund r, Instant now) {
    var invoice = UUID.fromString(r.getInvoiceId());
    return revokeLinked(
        db,
        tenant,
        invoice,
        subscriptions,
        now,
        Map.of("invoiceId", r.getInvoiceId(), "refundId", r.getId()));
  }

  static Mono<Void> revokeLinked(
      DatabaseClient db,
      UUID tenant,
      UUID invoice,
      SubscriptionStore subscriptions,
      Instant now,
      Map<String, String> facts) {
    return db.sql(
            """
            UPDATE taska.subscription_periods SET status='REVOKED'
            WHERE tenant_id=:t AND invoice_id=:invoice AND status='GRANTED'
            RETURNING starts_at<=:at AND ends_at>:at AND NOT EXISTS (
              SELECT 1 FROM taska.subscription_periods other
              WHERE other.tenant_id=:t AND other.invoice_id<>:invoice AND other.status='GRANTED'
                AND other.starts_at<=:at AND other.ends_at>:at
            ) AS active
            """)
        .bind("t", tenant)
        .bind("invoice", invoice)
        .bind("at", now.atOffset(ZoneOffset.UTC))
        .map((row, meta) -> row.get("active", Boolean.class))
        .all()
        .collectList()
        .flatMap(
            active -> {
              if (active.isEmpty()) return Mono.empty();
              var consent =
                  active.contains(true)
                      ? AutopayStore.revokeAt(
                              db,
                              tenant,
                              facts.containsKey("disputeId")
                                  ? "PAYMENT_DISPUTE_LOST"
                                  : "SUBSCRIPTION_REFUNDED",
                              now.atOffset(ZoneOffset.UTC))
                          .then()
                      : Mono.<Void>empty();
              return consent
                  .then(
                      db.sql(
                              """
                              UPDATE taska.subscriptions SET version=version+1,updated_at=now(),
                                 renewal_enabled=CASE WHEN :active THEN false ELSE renewal_enabled END,
                                 autopay_state=CASE WHEN :active THEN 'DISABLED' ELSE autopay_state END
                              WHERE tenant_id=:t RETURNING version
                              """)
                          .bind("active", active.contains(true))
                          .bind("t", tenant)
                          .map((row, meta) -> row.get("version", Long.class))
                          .one())
                  .flatMap(
                      version ->
                          subscriptions.event(
                              db, tenant, version, "SubscriptionCoverageRevoked", facts));
            });
  }
}
