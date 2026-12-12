package ru.taska.billing.payment;

import org.junit.jupiter.api.Test;
import reactor.test.StepVerifier;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static ru.taska.billing.payment.PaymentProvider.Capabilities;
import static ru.taska.billing.payment.PaymentProvider.Checkout;
import static ru.taska.billing.payment.PaymentProvider.Environment;
import static ru.taska.billing.payment.PaymentProvider.Invoice;
import static ru.taska.billing.payment.PaymentProvider.Merchant;
import static ru.taska.billing.payment.PaymentProvider.Money;
import static ru.taska.billing.payment.PaymentProvider.Refund;
import static ru.taska.billing.payment.PaymentProvider.RefundState;
import static ru.taska.billing.payment.PaymentProvider.State;
import static ru.taska.billing.payment.PaymentProvider.VerifiedEvent;
import static ru.taska.billing.payment.ProviderException.Reason.IDEMPOTENCY_CONFLICT;
import static ru.taska.billing.payment.ProviderException.Reason.INVALID_STATE;
import static ru.taska.billing.payment.ProviderException.Reason.INVALID_WEBHOOK;
import static ru.taska.billing.payment.ProviderException.Reason.NOT_FOUND;
import static ru.taska.billing.payment.ProviderException.Reason.UNKNOWN_OUTCOME;
import static ru.taska.billing.payment.ProviderException.Reason.UNSUPPORTED_CAPABILITY;

class FakePaymentProviderTest extends PaymentProviderContractTest {
    private final FakePaymentProvider fake = new FakePaymentProvider("a fixture key with at least thirty-two bytes".getBytes(StandardCharsets.UTF_8));
    private final Merchant merchant = new Merchant("merchant-A", Environment.TEST);
    private final Invoice invoice = new Invoice(UUID.randomUUID(), new Money(2000, "EUR"));
    private final UUID operation = UUID.randomUUID();

    @Override protected Fixture fixture() { return new Fixture(fake, merchant, invoice); }

    @Test void repeatUsesOneProviderPaymentAndRejectsChangedInvoice() {
        Checkout first = fake.createCheckout(merchant, invoice, operation, "payment-1").block();
        Checkout repeated = fake.createCheckout(merchant, invoice, operation, "payment-1").block();
        assertEquals(first, repeated);
        assertEquals(invoice.total(), fake.fetchPayment(merchant, first.providerPaymentId()).block().amount());
        Invoice changed = new Invoice(invoice.invoiceId(), new Money(2500, "EUR"));
        StepVerifier.create(fake.createCheckout(merchant, changed, operation, "payment-1"))
                .expectErrorSatisfies(error -> assertReason(error, IDEMPOTENCY_CONFLICT)).verify();
        assertEquals(invoice.total(), fake.fetchPayment(merchant, first.providerPaymentId()).block().amount());
    }

    @Test void timeoutCanBeReconciledAndLateWebhookMustBeVerified() {
        fake.nextPayment(FakePaymentProvider.Scenario.TIMEOUT_ACCEPTED);
        StepVerifier.create(fake.createCheckout(merchant, invoice, operation, "payment-2"))
                .expectErrorSatisfies(error -> assertReason(error, UNKNOWN_OUTCOME)).verify();
        Checkout replay = fake.createCheckout(merchant, invoice, operation, "payment-2").block();
        assertEquals(State.PENDING, replay.state());
        assertEquals(State.PENDING, fake.fetchPayment(merchant, replay.providerPaymentId()).block().state());
        var webhook = fake.confirmPayment(merchant, replay.providerPaymentId(), State.SUCCEEDED, "event-1");
        assertEquals(State.SUCCEEDED, fake.fetchPayment(merchant, replay.providerPaymentId()).block().state());
        VerifiedEvent verified = fake.verifyWebhook(merchant, webhook.rawBody(), webhook.signature()).block();
        assertEquals(invoice.total(), verified.amount());
        assertEquals("event-1", verified.providerEventId());
        assertEquals(State.SUCCEEDED, verified.paymentState());
        assertEquals(verified, fake.verifyWebhook(merchant, webhook.rawBody(), webhook.signature()).block());
        assertReason(assertThrows(ProviderException.class, () -> fake.confirmPayment(merchant, replay.providerPaymentId(), State.DECLINED, "event-1")), INVALID_STATE);
        assertEquals(State.SUCCEEDED, fake.fetchPayment(merchant, replay.providerPaymentId()).block().state());
        byte[] tampered = webhook.rawBody(); tampered[0] ^= 1;
        StepVerifier.create(fake.verifyWebhook(merchant, tampered, webhook.signature()))
                .expectErrorSatisfies(error -> assertReason(error, INVALID_WEBHOOK)).verify();
        StepVerifier.create(fake.verifyWebhook(new Merchant("merchant-B", Environment.TEST), webhook.rawBody(), webhook.signature()))
                .expectErrorSatisfies(error -> assertReason(error, INVALID_WEBHOOK)).verify();
    }

    @Test void declineAndUnknownDoNotBecomeSuccess() {
        fake.nextPayment(FakePaymentProvider.Scenario.DECLINE);
        Checkout declined = fake.createCheckout(merchant, invoice, operation, "decline").block();
        assertEquals(State.DECLINED, fake.fetchPayment(merchant, declined.providerPaymentId()).block().state());
        StepVerifier.create(fake.refund(merchant, declined.providerPaymentId(), invoice.total(), UUID.randomUUID(), "refund-declined"))
                .expectErrorSatisfies(error -> assertReason(error, INVALID_STATE)).verify();
        fake.nextPayment(FakePaymentProvider.Scenario.UNKNOWN);
        UUID unknownOperation = UUID.randomUUID();
        StepVerifier.create(fake.createCheckout(merchant, invoice, unknownOperation, "unknown"))
                .expectErrorSatisfies(error -> assertReason(error, UNKNOWN_OUTCOME)).verify();
        Checkout unknown = fake.createCheckout(merchant, invoice, unknownOperation, "unknown").block();
        assertEquals(State.UNKNOWN, unknown.state());
        assertEquals(State.UNKNOWN, fake.fetchPayment(merchant, unknown.providerPaymentId()).block().state());
        assertEquals(unknown.providerPaymentId(), fake.createCheckout(merchant, invoice, unknownOperation, "unknown").block().providerPaymentId());
    }

    @Test void refundWaitsForConfirmedPaymentAndLeavesNoReservationOnRefusal() {
        fake.nextPayment(FakePaymentProvider.Scenario.TIMEOUT_ACCEPTED);
        StepVerifier.create(fake.createCheckout(merchant, invoice, operation, "pending"))
                .expectErrorSatisfies(error -> assertReason(error, UNKNOWN_OUTCOME)).verify();
        Checkout pending = fake.createCheckout(merchant, invoice, operation, "pending").block();
        UUID refundOperation = UUID.randomUUID();
        StepVerifier.create(fake.refund(merchant, pending.providerPaymentId(), invoice.total(), refundOperation, "refund-after-payment"))
                .expectErrorSatisfies(error -> assertReason(error, INVALID_STATE)).verify();
        fake.confirmPayment(merchant, pending.providerPaymentId(), State.SUCCEEDED, "payment-confirmed");
        assertEquals(RefundState.SUCCEEDED, fake.refund(merchant, pending.providerPaymentId(), invoice.total(), refundOperation,
                "refund-after-payment").block().state());
    }

    @Test void refundIsFullIdempotentAndCanConfirmLater() {
        Checkout paid = fake.createCheckout(merchant, invoice, operation, "paid").block();
        UUID refundOp = UUID.randomUUID();
        fake.nextRefund(FakePaymentProvider.Scenario.TIMEOUT_ACCEPTED);
        StepVerifier.create(fake.refund(merchant, paid.providerPaymentId(), invoice.total(), refundOp, "refund-1"))
                .expectErrorSatisfies(error -> assertReason(error, UNKNOWN_OUTCOME)).verify();
        Refund replay = fake.refund(merchant, paid.providerPaymentId(), invoice.total(), refundOp, "refund-1").block();
        assertEquals(RefundState.PENDING, replay.state());
        assertEquals(replay, fake.fetchRefund(merchant, paid.providerPaymentId(), replay.providerRefundId()).block());
        StepVerifier.create(fake.fetchRefund(merchant, paid.providerPaymentId(), "wrong-ref"))
                .expectError(ProviderException.class).verify();
        var webhook = fake.confirmRefund(merchant, "refund-1", RefundState.SUCCEEDED, "refund-event");
        assertEquals(RefundState.SUCCEEDED, fake.verifyWebhook(merchant, webhook.rawBody(), webhook.signature()).block().refundState());
        assertEquals(RefundState.SUCCEEDED, fake.refund(merchant, paid.providerPaymentId(), invoice.total(), refundOp, "refund-1").block().state());
        StepVerifier.create(fake.refund(merchant, paid.providerPaymentId(), new Money(1000, "EUR"), refundOp, "refund-1"))
                .expectErrorSatisfies(error -> assertReason(error, IDEMPOTENCY_CONFLICT)).verify();
        StepVerifier.create(fake.refund(merchant, paid.providerPaymentId(), invoice.total(), UUID.randomUUID(), "second-refund"))
                .expectErrorSatisfies(error -> assertReason(error, INVALID_STATE)).verify();
        StepVerifier.create(fake.refund(merchant, paid.providerPaymentId(), new Money(1000, "EUR"), UUID.randomUUID(), "partial"))
                .expectErrorSatisfies(error -> assertReason(error, UNSUPPORTED_CAPABILITY)).verify();
    }

    @Test void testAdapterRejectsLiveAndCrossMerchantAccess() {
        Merchant live = new Merchant("merchant-A", Environment.LIVE);
        StepVerifier.create(fake.capabilities(live)).expectErrorSatisfies(error -> assertReason(error, UNSUPPORTED_CAPABILITY)).verify();
        StepVerifier.create(fake.createCheckout(live, invoice, operation, "live"))
                .expectErrorSatisfies(error -> assertReason(error, UNSUPPORTED_CAPABILITY)).verify();
        Capabilities capabilities = fake.capabilities(merchant).block();
        assertTrue(capabilities.fullRefunds());
        assertFalse(capabilities.partialRefunds());
        assertFalse(capabilities.recurring());
        Checkout paid = fake.createCheckout(merchant, invoice, operation, "test").block();
        Merchant otherMerchant = new Merchant("merchant-B", Environment.TEST);
        StepVerifier.create(fake.fetchPayment(otherMerchant, paid.providerPaymentId()))
                .expectErrorSatisfies(error -> assertReason(error, NOT_FOUND)).verify();
        StepVerifier.create(fake.refund(otherMerchant, paid.providerPaymentId(), invoice.total(), UUID.randomUUID(), "other-refund"))
                .expectErrorSatisfies(error -> assertReason(error, NOT_FOUND)).verify();
        assertEquals(State.SUCCEEDED, fake.fetchPayment(merchant, paid.providerPaymentId()).block().state());
    }

    @Test void moneyRejectsInvalidAmountAndCurrency() {
        assertThrows(IllegalArgumentException.class, () -> new Money(0, "EUR"));
        assertThrows(IllegalArgumentException.class, () -> new Money(-1, "EUR"));
        assertThrows(IllegalArgumentException.class, () -> new Money(2000, "GBP"));
    }

    private static void assertReason(Throwable error, ProviderException.Reason reason) {
        assertInstanceOf(ProviderException.class, error);
        assertEquals(reason, ((ProviderException) error).reason());
    }
}
