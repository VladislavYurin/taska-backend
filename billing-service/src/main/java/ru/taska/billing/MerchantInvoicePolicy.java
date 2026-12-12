package ru.taska.billing;

import static ru.taska.billing.CatalogErrors.fail;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.springframework.r2dbc.core.DatabaseClient;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.billing.InvoiceDependencies.CommercialPolicy;
import ru.taska.billing.InvoiceDependencies.CommercialQuote;
import ru.taska.billing.commercial.CommercialReadiness;
import ru.taska.exception.DomainStatus;

/** Only public invoice fields cross from the operator configuration into the immutable snapshot. */
final class MerchantInvoicePolicy implements CommercialPolicy {
  private final CommercialReadiness commercial;

  private final WirePolicy wire;

  MerchantInvoicePolicy(CommercialReadiness commercial, WirePolicy wire) {
    this.wire = wire;
    this.commercial = commercial;
  }

  @Override
  public Mono<CommercialPolicy> prepare(CreateInvoiceRequest request) {
    if (request.getPaymentMethod() != CreateInvoiceRequest.PaymentMethodValue.PAYMENT_METHOD_WIRE)
      return prepareMerchant(request);
    return wire.current()
        .flatMap(
            settings ->
                prepareMerchant(request)
                    .map(
                        quoted ->
                            (db, plan, payload, now) ->
                                settings.live(now)
                                    ? quoted.quote(db, plan, payload, now)
                                    : Mono.error(
                                        fail(
                                            DomainStatus.FAILED_PRECONDITION,
                                            "PAYMENT_METHOD_DISABLED"))));
  }

  private Mono<CommercialPolicy> prepareMerchant(CreateInvoiceRequest request) {
    var buyer = request.getBuyer();
    var selection =
        new CommercialReadiness.Selection(
            buyer.getAddress().getCountry(),
            CommercialBuyerType.forNumber(buyer.getKindValue()),
            CommercialCurrency.forNumber(request.getCurrencyValue()),
            CommercialMethod.forNumber(request.getPaymentMethodValue()));
    return commercial
        .prepare(selection)
        .map(
            prepared ->
                (db, plan, current, now) -> {
                  if (!current.equals(request))
                    return Mono.error(fail(DomainStatus.ABORTED, "VERSION_CONFLICT"));
                  return prepared.invoice(db, plan).map(t -> snapshot(plan, t, prepared.bank()));
                });
  }

  @Override
  public Mono<CommercialQuote> quote(
      DatabaseClient transaction, PlanVersion plan, CreateInvoiceRequest request, Instant now) {
    return Mono.error(fail(DomainStatus.UNAVAILABLE, "POLICY_NOT_CONFIGURED"));
  }

  private static Money money(CommercialReadiness.InvoiceTerms t, long minor) {
    return Money.newBuilder()
        .setCurrencyValue(t.selection().currency().getNumber())
        .setAmountMinor(Long.toString(minor))
        .setExponent(2)
        .build();
  }

  private static CommercialQuote snapshot(
      PlanVersion plan, CommercialReadiness.InvoiceTerms t, CommercialBank bank) {
    var s = t.seller();
    var seller =
        SellerSnapshot.newBuilder()
            .setLegalName(s.getLegalName())
            .setRegistrationId(s.getRegistrationId())
            .setAddress(
                BillingAddress.newBuilder()
                    .setCountry(s.getCountry())
                    .setPostalCode(s.getPostalCode())
                    .setCity(s.getCity())
                    .setLine1(s.getAddressLine()));
    if (!s.getTaxId().isBlank()) seller.setTaxId(s.getTaxId());
    var line =
        InvoiceLine.newBuilder()
            .setDescription(plan.getName())
            .setQuantity(1)
            .setNet(money(t, t.netMinor()))
            .setTotal(money(t, t.grossMinor()))
            .addTaxes(
                TaxLine.newBuilder()
                    .setLabel(t.taxLabel())
                    .setRate(t.taxRate())
                    .setAmount(money(t, t.taxMinor())))
            .build();
    FxQuote fx = null;
    if (t.fx() != null) {
      var q = t.fx().observation();
      fx =
          FxQuote.newBuilder()
              .setBaseCurrency(FxQuote.BaseCurrencyValue.BASE_CURRENCY_EUR)
              .setQuoteCurrency(FxQuote.QuoteCurrencyValue.QUOTE_CURRENCY_USD)
              .setRate(q.rate().toPlainString())
              .setSource(q.source())
              .setObservedAt(q.quotedAt().toString())
              .setExpiresAt(q.validUntil().toString())
              .build();
    }
    WireInstructions wire = null;
    if (t.selection().method() == CommercialMethod.COMMERCIAL_METHOD_WIRE) {
      wire =
          WireInstructions.newBuilder()
              .setBeneficiaryName(bank.getBeneficiary())
              .setIban(bank.getIban())
              .setBic(bank.getBic())
              .setBankName(bank.getBankName())
              .setReference(UUID.randomUUID().toString())
              .build();
    }
    return new CommercialQuote(
        t.configurationVersion(), seller.build(), List.of(line), fx, wire, Duration.ofDays(7), t);
  }
}
