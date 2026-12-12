package ru.taska.controller;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import java.util.UUID;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webflux.test.autoconfigure.WebFluxTest;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.domain.EndpointSecurity;
import ru.taska.domain.GatewayContext;
import ru.taska.error.*;
import ru.taska.filter.*;
import ru.taska.service.TenantManagementClient;

@WebFluxTest(controllers = WireReceiptController.class)
@Import({
  GatewayRequestExecutor.class,
  RequestIdProvider.class,
  GatewayErrorHandler.class,
  RestErrorMapper.class,
  GatewayWebExceptionHandler.class,
  GatewayValidationExceptionHandler.class
})
@Timeout(20)
class WireReceiptControllerTest {
  @Autowired WebTestClient http;
  @MockitoBean GatewayContextFactory contexts;
  @MockitoBean TenantManagementClient client;
  private static final String PATH = "/api/v1/admin/billing/wire-receipts";
  private static final String BODY =
      """
      {"bankReference":"ref","providerAccountId":"seller","amount":{"amountMinor":"2000","currency":"EUR","exponent":2},
       "evidenceReference":"receipt","occurredAt":"2026-01-31T12:34:56Z","occurredPrecision":"EXACT","payerRef":"opaque"}
      """;

  @BeforeEach
  void reset() {
    when(contexts.buildContext(anyString(), any(), eq(EndpointSecurity.PROTECTED)))
        .thenReturn(
            Mono.just(
                new GatewayContext(UUID.randomUUID().toString(), "api-gateway", null, null, null)));
  }

  PaymentFact fact() {
    var money =
        Money.newBuilder()
            .setAmountMinor("2000")
            .setCurrency(Money.CurrencyValue.CURRENCY_EUR)
            .setExponent(2)
            .build();
    return PaymentFact.newBuilder()
        .setId(UUID.randomUUID().toString())
        .setSource(PaymentFact.SourceValue.SOURCE_WIRE)
        .setState(PaymentFact.StateValue.STATE_CONFIRMED)
        .setOccurredPrecision(OccurrencePrecision.OCCURRENCE_PRECISION_EXACT)
        .setAmount(money)
        .setUnallocated(money.toBuilder().setAmountMinor("0"))
        .setMatchedUnallocated(money.toBuilder().setAmountMinor("0"))
        .build();
  }

  @Test
  void excessIsBoundToOnePaymentWithNoClientAmountOrBeneficiary() {
    var id = UUID.randomUUID().toString();
    var path = "/api/v1/admin/billing/unallocated-returns";
    var result =
        Refund.newBuilder()
            .setId(UUID.randomUUID().toString())
            .setKind(Refund.KindValue.KIND_UNALLOCATED_RETURN)
            .setPaymentId(id)
            .setReasonCode(RefundReasonCode.REFUND_REASON_CODE_EXCESS)
            .setSourceMethod(Refund.SourceMethodValue.SOURCE_METHOD_WIRE)
            .setState(Refund.StateValue.STATE_REQUESTED)
            .build();
    when(client.returnUnallocatedReceipt(any(), any(), any())).thenReturn(Mono.just(result));
    var payload = new java.util.HashMap<String, Object>();
    payload.put("paymentFactId", id);
    payload.put("reasonCode", "EXCESS");
    payload.put("confirmed", true);
    http.post()
        .uri(path)
        .header("Idempotency-Key", UUID.randomUUID().toString())
        .contentType(MediaType.APPLICATION_JSON)
        .bodyValue(payload)
        .exchange()
        .expectStatus()
        .isCreated()
        .expectHeader()
        .valueMatches("Cache-Control", ".*no-store.*")
        .expectBody()
        .jsonPath("$.kind")
        .isEqualTo("UNALLOCATED_RETURN")
        .jsonPath("$.paymentId")
        .isEqualTo(id);
    for (String key : java.util.List.of("amount", "payerRef")) {
      var invalid = new java.util.HashMap<>(payload);
      invalid.put(key, "foreign");
      http.post()
          .uri(path)
          .header("Idempotency-Key", UUID.randomUUID().toString())
          .contentType(MediaType.APPLICATION_JSON)
          .bodyValue(invalid)
          .exchange()
          .expectStatus()
          .isBadRequest();
    }
    verify(client).returnUnallocatedReceipt(any(), any(), any());
  }

  @Test
  void strictDocumentAndNoStore() {
    when(client.recordWireReceipt(any(), any(), any())).thenReturn(Mono.just(fact()));
    http.post()
        .uri(PATH)
        .header("Idempotency-Key", UUID.randomUUID().toString())
        .contentType(MediaType.APPLICATION_JSON)
        .bodyValue(BODY)
        .exchange()
        .expectStatus()
        .isCreated()
        .expectHeader()
        .valueMatches("Cache-Control", ".*no-store.*")
        .expectBody()
        .jsonPath("$.source")
        .isEqualTo("WIRE")
        .jsonPath("$.amount.amountMinor")
        .isEqualTo("2000")
        .jsonPath("$.occurredPrecision")
        .isEqualTo("EXACT")
        .jsonPath("$.context")
        .doesNotExist();
    verify(client)
        .recordWireReceipt(
            argThat(q -> "ref".equals(q.getBankReference()) && q.getAmount().getExponent() == 2),
            any(),
            any());
  }

  @Test
  void confirmHasNoIfMatchAndNeedsExplicitConsent() {
    var fact = fact();
    var path = PATH + "/" + fact.getId() + "/confirm";
    when(client.confirmWireReceipt(any(), any(), any(), any()))
        .thenReturn(
            Mono.just(
                WireReconciliationResult.newBuilder()
                    .setPayment(fact)
                    .setOutcome(WireReconciliationResult.OutcomeValue.OUTCOME_PAID)
                    .build()));
    http.post()
        .uri(path)
        .header("Idempotency-Key", UUID.randomUUID().toString())
        .contentType(MediaType.APPLICATION_JSON)
        .bodyValue("{\"evidenceReference\":\"statement\",\"confirmed\":true}")
        .exchange()
        .expectStatus()
        .isOk()
        .expectBody()
        .jsonPath("$.outcome")
        .isEqualTo("PAID");
    http.post()
        .uri(path)
        .header("Idempotency-Key", UUID.randomUUID().toString())
        .contentType(MediaType.APPLICATION_JSON)
        .bodyValue("{\"evidenceReference\":\"statement\",\"confirmed\":false}")
        .exchange()
        .expectStatus()
        .isBadRequest();
    verify(client)
        .confirmWireReceipt(
            eq(UUID.fromString(fact.getId())),
            any(),
            argThat(key -> !key.hasExpectedVersion()),
            any());
  }

  @Test
  void noKeyWrongCurrencyUnknownFieldAndDayWithInventedTimeAreRejected() {
    http.post()
        .uri(PATH)
        .contentType(MediaType.APPLICATION_JSON)
        .bodyValue(BODY)
        .exchange()
        .expectStatus()
        .isBadRequest();
    for (String wrong :
        new String[] {
          BODY.replace("EUR", "USD"),
          BODY.replace("EXACT", "DAY"),
          BODY.replace("\"ref\"", "\"ref\",\"success\":true")
        }) {
      http.post()
          .uri(PATH)
          .header("Idempotency-Key", UUID.randomUUID().toString())
          .contentType(MediaType.APPLICATION_JSON)
          .bodyValue(wrong)
          .exchange()
          .expectStatus()
          .isBadRequest();
    }
    verifyNoInteractions(client);
  }

  @Test
  void unknownSourceAcceptsMissingPayerButNeedsDigestAndExplicitConsentToAssign() {
    var path = "/api/v1/admin/billing/unmatched-wire-receipts";
    var source = fact();
    when(client.recordUnmatchedWireReceipt(any(), any(), any()))
        .thenReturn(
            Mono.just(
                UnmatchedWireReceipt.newBuilder()
                    .setId(source.getId())
                    .setState(UnmatchedWireReceipt.StateValue.STATE_UNMATCHED)
                    .setAmount(source.getAmount())
                    .setOccurredPrecision(OccurrencePrecision.OCCURRENCE_PRECISION_EXACT)
                    .setOccurredAt("2026-01-31T12:34:56Z")
                    .setEvidenceReference("receipt")
                    .setEvidenceDigest("f".repeat(64))
                    .setBankReference("ref")
                    .setProviderAccountId("seller")
                    .setObservedAt("2026-02-01T10:00:00Z")
                    .build()));
    when(client.assignUnmatchedWireReceipt(any(), any(), any(), any()))
        .thenReturn(Mono.just(source));
    var body =
        BODY.replace("\"payerRef\":\"opaque\"", "\"evidenceDigest\":\"" + "f".repeat(64) + "\"");
    http.post()
        .uri(path)
        .header("Idempotency-Key", UUID.randomUUID().toString())
        .contentType(MediaType.APPLICATION_JSON)
        .bodyValue(body)
        .exchange()
        .expectStatus()
        .isCreated()
        .expectHeader()
        .valueMatches("Cache-Control", ".*no-store.*")
        .expectBody()
        .jsonPath("$.state")
        .isEqualTo("UNMATCHED")
        .jsonPath("$.payerRef")
        .doesNotExist();
    http.post()
        .uri(path)
        .header("Idempotency-Key", UUID.randomUUID().toString())
        .contentType(MediaType.APPLICATION_JSON)
        .bodyValue(body.replace("f".repeat(64), "invalid"))
        .exchange()
        .expectStatus()
        .isBadRequest();
    var assign =
        """
        {"invoiceId":"%s","payerRef":"verified","evidenceReference":"bank","evidenceDigest":"%s","confirmed":true}
        """
            .formatted(UUID.randomUUID(), "a".repeat(64));
    http.post()
        .uri(path + "/" + source.getId() + "/assignment")
        .header("Idempotency-Key", UUID.randomUUID().toString())
        .contentType(MediaType.APPLICATION_JSON)
        .bodyValue(assign.replace("true", "false"))
        .exchange()
        .expectStatus()
        .isBadRequest();
    http.post()
        .uri(path + "/" + source.getId() + "/assignment")
        .header("Idempotency-Key", UUID.randomUUID().toString())
        .contentType(MediaType.APPLICATION_JSON)
        .bodyValue(assign)
        .exchange()
        .expectStatus()
        .isCreated()
        .expectBody()
        .jsonPath("$.id")
        .isEqualTo(source.getId());
    verify(client, times(1))
        .assignUnmatchedWireReceipt(eq(UUID.fromString(source.getId())), any(), any(), any());
  }
}
