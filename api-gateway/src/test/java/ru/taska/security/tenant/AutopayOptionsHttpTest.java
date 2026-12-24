package ru.taska.security.tenant;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.AutopayOptions;
import ru.taska.api.b2b.v1.AutopayPaymentMethod;
import ru.taska.api.b2b.v1.PaymentMethodSetup;

class AutopayOptionsHttpTest {
  final TenantManagementHttpTest fixture = new TenantManagementHttpTest();
  @BeforeEach void setup() { fixture.setup(); }

  @Test void firstReadAndEmptyStateHaveExplicitSafeProjectionAndNoCache() {
    var result = AutopayOptions.newBuilder().setTermsVersion("1:test").setTermsText("Тестовый текст")
        .setUnavailableReason("NO_ELIGIBLE_PAYMENT_METHOD").build();
    when(fixture.client.getAutopayOptions(eq(fixture.tenant), any())).thenReturn(Mono.just(result));
    fixture.http.get().uri("/api/v1/tenants/" + fixture.tenant + "/billing/autopay/options")
        .exchange().expectStatus().isOk().expectHeader().valueEquals("Cache-Control","private, no-store")
        .expectBody().jsonPath("$.available").isEqualTo(false).jsonPath("$.paymentMethods").isArray()
        .jsonPath("$.termsText").isEqualTo(result.getTermsText())
        .jsonPath("$.unavailableReason").isEqualTo("NO_ELIGIBLE_PAYMENT_METHOD")
        .jsonPath("$.providerMethodRef").doesNotExist();
    var method = AutopayPaymentMethod.newBuilder().setPaymentMethodId(UUID.randomUUID().toString()).setDisplayName("Карта •••• 4242").build();
    when(fixture.client.getAutopayOptions(eq(fixture.tenant), any()))
        .thenReturn(Mono.just(result.toBuilder().setAvailable(true).clearUnavailableReason().addPaymentMethods(method).build()));
    fixture.http.get().uri("/api/v1/tenants/" + fixture.tenant + "/billing/autopay/options")
        .exchange().expectStatus().isOk().expectBody().jsonPath("$.paymentMethods[0].paymentMethodId")
        .isEqualTo(method.getPaymentMethodId()).jsonPath("$.paymentMethods[0].displayName").isEqualTo(method.getDisplayName());
  }

  @Test void setupDoesNotAcceptBrowserReferencesOrUrls() {
    var path = "/api/v1/tenants/" + fixture.tenant + "/billing/payment-methods/setups";
    var key = UUID.randomUUID().toString();
    for (var body : java.util.List.of(Map.of("providerMethodRef","private"), Map.of("redirectUrl","https://invalid.invalid"), Map.of("ownerId",UUID.randomUUID().toString()))) {
      fixture.http.post().uri(path).header("Idempotency-Key",key).contentType(MediaType.APPLICATION_JSON)
          .bodyValue(body).exchange().expectStatus().isBadRequest();
    }
    verifyNoInteractions(fixture.client);
    var setup = PaymentMethodSetup.newBuilder().setSetupId(UUID.randomUUID().toString()).setState("READY")
        .setRedirectUrl("https://owned-provider.invalid/setup").setExpiresAt("2099-01-01T00:00:00Z").build();
    when(fixture.client.createPaymentMethodSetup(eq(fixture.tenant),any(),any())).thenReturn(Mono.just(setup));
    fixture.http.post().uri(path).header("Idempotency-Key",key).contentType(MediaType.APPLICATION_JSON)
        .bodyValue(Map.of()).exchange().expectStatus().isOk().expectHeader().valueEquals("Cache-Control","private, no-store")
        .expectBody().jsonPath("$.setupId").isEqualTo(setup.getSetupId()).jsonPath("$.providerReference").doesNotExist();
  }
}
