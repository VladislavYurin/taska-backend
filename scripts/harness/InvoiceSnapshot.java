import java.util.Base64;
import ru.taska.api.b2b.v1.*;

/** A synthetic immutable invoice for the isolated document harness. */
class InvoiceSnapshot {
  public static void main(String[] args) {
    var price = Money.newBuilder().setCurrency(Money.CurrencyValue.CURRENCY_EUR)
        .setAmountMinor("2000").setExponent(2);
    var address = BillingAddress.newBuilder().setLine1("Test only").setCity("Madrid")
        .setCountry("ES").setPostalCode("28001");
    var invoice = Invoice.newBuilder().setTenantId(args[0]).setId(args[1]).setNumber("TEST-PDF-1")
        .setPurpose(Invoice.PurposeValue.PURPOSE_INITIAL).setState(Invoice.StateValue.STATE_OPEN)
        .setVersion("1").setTotal(price).setPaymentMethod(Invoice.PaymentMethodValue.PAYMENT_METHOD_PSP)
        .setIssuedAt("2026-01-03T00:00:00Z").setDueAt("2026-01-10T00:00:00Z")
        .setBuyer(BuyerDetails.newBuilder().setName("Owned buyer").setAddress(address))
        .setSeller(SellerSnapshot.newBuilder().setLegalName("Test seller").setRegistrationId("test")
            .setTaxId("test").setAddress(address))
        .addLines(InvoiceLine.newBuilder().setQuantity(1).setDescription("Test only")
            .setNet(price).setTotal(price)).build();
    System.out.print(Base64.getEncoder().encodeToString(invoice.toByteArray()));
  }
}
