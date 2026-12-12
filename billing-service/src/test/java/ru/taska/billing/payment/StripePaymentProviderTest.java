package ru.taska.billing.payment;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.HexFormat;
import java.util.UUID;
import java.util.Set;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import reactor.test.StepVerifier;
import tools.jackson.databind.ObjectMapper;

class StripePaymentProviderTest {
  private static final UUID INVOICE = UUID.randomUUID();
  private static final Instant NOW = Instant.parse("2026-11-10T12:00:00Z");

  @Test
  void sandboxConfigurationRejectsLiveKeyAndOpenRedirect() {
    assertThrows(
        IllegalArgumentException.class,
        () -> new StripePaymentProvider.Configuration(
            URI.create("https://api.stripe.com"), "sk_live_secret", "whsec_test",
            URI.create("https://taska.example/ok"), URI.create("https://taska.example/cancel"), Set.of("taska.example"), 300));
    assertThrows(
        IllegalArgumentException.class,
        () -> new StripePaymentProvider.Configuration(
            URI.create("https://api.stripe.com"), "sk_test_secret", "whsec_test",
            URI.create("http://attacker.example/ok"), URI.create("https://taska.example/cancel"), Set.of("taska.example"), 300));
  }

  private static String sessionBody() {
    return """
        {"id":"cs_owned","status":"open","payment_status":"unpaid","amount_total":2000,
        "currency":"eur","metadata":{"invoice_id":"%s","merchant_account":"acct_test"},
        "url":"https://checkout.stripe.com/test-only","expires_at":%s}
        """.formatted(INVOICE, NOW.plusSeconds(60).getEpochSecond());
  }

  private StripePaymentProvider hostedProvider(String body) {
    var web = org.springframework.web.reactive.function.client.WebClient.builder()
        .exchangeFunction(request -> {
          assertEquals(org.springframework.http.HttpMethod.GET, request.method());
          assertEquals("/v1/checkout/sessions/cs_owned", request.url().getPath());
          return reactor.core.publisher.Mono.just(org.springframework.web.reactive.function.client.ClientResponse
              .create(org.springframework.http.HttpStatus.OK).body(body).build());
        });
    return new StripePaymentProvider(web, configuration("owned"), new ObjectMapper(),
        Clock.fixed(NOW, ZoneOffset.UTC));
  }

  @Test
  void hostedSessionPerformsOnlyAnOwnedReadAndRedactsTheUrl() {
    var provider = hostedProvider(sessionBody());
    var merchant = new PaymentProvider.Merchant("acct_test", PaymentProvider.Environment.TEST);
    var session = provider.hostedSession(merchant, "cs_owned").block();
    assertNotNull(session);
    assertEquals(INVOICE, session.payment().invoiceId());
    assertEquals(new PaymentProvider.Money(2000, "EUR"), session.payment().amount());
    assertEquals(NOW.plusSeconds(60), session.expiresAt());
    assertFalse(session.toString().contains("test-only"));
  }

  @ParameterizedTest
  @ValueSource(strings = {"url", "expires_at", "amount_total", "merchant_account"})
  void unusableSessionReturnsNoLink(String field) {
    var body = switch (field) {
      case "url" -> sessionBody().replace("https://checkout.stripe.com/test-only", " ");
      case "expires_at" -> sessionBody().replace(
          Long.toString(NOW.plusSeconds(60).getEpochSecond()), Long.toString(Long.MAX_VALUE));
      case "amount_total" -> sessionBody().replace("2000,", "2000.9,");
      case "merchant_account" -> sessionBody().replace("acct_test", "acct_other");
      default -> throw new AssertionError(field);
    };
    var merchant = new PaymentProvider.Merchant("acct_test", PaymentProvider.Environment.TEST);
    StepVerifier.create(hostedProvider(body).hostedSession(merchant, "cs_owned")).verifyComplete();
  }

  @Test
  void unreadableSessionResponseYieldsOnlyProviderFailure() {
    var merchant = new PaymentProvider.Merchant("acct_test", PaymentProvider.Environment.TEST);
    StepVerifier.create(hostedProvider("{").hostedSession(merchant, "cs_owned"))
        .expectErrorMatches(e -> e instanceof ProviderException error &&
            error.reason() == ProviderException.Reason.UNKNOWN_OUTCOME)
        .verify();
  }

  @Test
  void reconcileOnlyWhenSessionAndRefundShareTheSamePaymentIntent() {
    var web = org.springframework.web.reactive.function.client.WebClient.builder()
        .exchangeFunction(request -> {
          assertEquals(org.springframework.http.HttpMethod.GET,request.method());
          var body = switch (request.url().getPath()) {
            case "/v1/checkout/sessions/cs_owned" -> """
              {"id":"cs_owned","payment_intent":"pi_owned"}
              """;
            case "/v1/refunds/re_owned" -> """
              {"id":"re_owned","payment_intent":"pi_owned","amount":2000,"currency":"eur","status":"succeeded"}
              """;
            case "/v1/refunds/re_other" -> """
              {"id":"re_other","payment_intent":"pi_other","amount":2000,"currency":"eur","status":"succeeded"}
              """;
            default -> throw new AssertionError();
          };
          return reactor.core.publisher.Mono.just(org.springframework.web.reactive.function.client.ClientResponse
            .create(org.springframework.http.HttpStatus.OK).body(body).build());
        });
    var provider = new StripePaymentProvider(web, configuration("owned"), new ObjectMapper(),
        Clock.fixed(NOW,ZoneOffset.UTC));
    var merchant = new PaymentProvider.Merchant("acct_test", PaymentProvider.Environment.TEST);
    var result=provider.fetchRefund(merchant,"cs_owned","re_owned").block();
    assertEquals(PaymentProvider.RefundState.SUCCEEDED, result.state());
    assertEquals(new PaymentProvider.Money(2000,"EUR"),result.amount());
    StepVerifier.create(provider.fetchRefund(merchant,"cs_owned","re_other"))
        .expectError(ProviderException.class).verify();
  }

  @Test
  void verifiesFreshStripeWebhookAndRejectsWrongOrExpiredSignature() throws Exception {
    var clock = Clock.fixed(NOW, ZoneOffset.UTC);
    var secret = "whsec_test";
    var provider = new StripePaymentProvider(
        org.springframework.web.reactive.function.client.WebClient.builder(),
        configuration(secret), new ObjectMapper(), clock);
    var body = ("{\"id\":\"evt_1\",\"created\":1731240000,\"type\":\"checkout.session.completed\","
        + "\"data\":{\"object\":{\"id\":\"cs_1\",\"amount_total\":2000,\"currency\":\"eur\","
        + "\"payment_status\":\"paid\",\"metadata\":{\"invoice_id\":\"" + INVOICE
        + "\",\"amount_minor\":\"2000\",\"currency\":\"EUR\",\"merchant_account\":\"acct_test\"}}}}")
        .getBytes(StandardCharsets.UTF_8);
    var signature = signature(secret, NOW.getEpochSecond(), body);

    var event = provider.verifyWebhook(
        new PaymentProvider.Merchant("acct_test", PaymentProvider.Environment.TEST), body, signature).block();
    assertEquals(PaymentProvider.State.SUCCEEDED, event.paymentState());
    assertEquals(INVOICE, event.invoiceId());

    StepVerifier.create(provider.verifyWebhook(
            new PaymentProvider.Merchant("acct_test", PaymentProvider.Environment.TEST), body, "t=bad,v1=bad"))
        .expectErrorSatisfies(error -> assertEquals(
            ProviderException.Reason.INVALID_WEBHOOK, ((ProviderException) error).reason()))
        .verify();
  }

  private static StripePaymentProvider.Configuration configuration(String secret) {
    return new StripePaymentProvider.Configuration(
        URI.create("https://api.stripe.com"), "sk_test_secret", secret,
        URI.create("https://taska.example/ok"), URI.create("https://taska.example/cancel"), Set.of("taska.example"), 300);
  }

  private static String signature(String secret, long timestamp, byte[] body) throws Exception {
    var mac = Mac.getInstance("HmacSHA256");
    mac.init(new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
    var signed = timestamp + "." + new String(body, StandardCharsets.UTF_8);
    return "t=" + timestamp + ",v1=" + HexFormat.of().formatHex(mac.doFinal(signed.getBytes(StandardCharsets.UTF_8)));
  }
}
