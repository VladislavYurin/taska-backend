package ru.taska.controller;

import static ru.taska.controller.TenantRestInput.*;

import ru.taska.api.b2b.v1.AutopayConsentRequest;
import ru.taska.api.b2b.v1.ChangePlanRequest;
import ru.taska.api.b2b.v1.CheckoutRequest;
import ru.taska.api.b2b.v1.CreateInvoiceRequest;
import tools.jackson.databind.JsonNode;

final class BillingOwnerInput {
  private BillingOwnerInput() {}

  private static String identifier(JsonNode json, String field) {
    return uuid(text(json, field, 36), field).toString();
  }

  private static <T extends Enum<T>> T value(
      JsonNode json, String field, String prefix, Class<T> type) {
    String raw = text(json, field, 24);
    if ("UNSPECIFIED".equals(raw)) throw invalid(field);
    try {
      return Enum.valueOf(type, prefix + raw);
    } catch (IllegalArgumentException unknown) {
      throw invalid(field);
    }
  }

  static CheckoutRequest checkout(JsonNode json) {
    if (!confirmed(json)) throw invalid("confirmed");
    return CheckoutRequest.newBuilder()
        .setReturnTarget(
            value(json, "returnTarget", "RETURN_TARGET_", CheckoutRequest.ReturnTargetValue.class))
        .setConfirmed(true)
        .build();
  }

  static ChangePlanRequest plan(JsonNode json) {
    var request =
        ChangePlanRequest.newBuilder()
            .setConfirmed(confirmed(json))
            .setPlanVersionId(identifier(json, "planVersionId"));
    if (json.has("currency"))
      request.setCurrency(
          value(json, "currency", "CURRENCY_", ChangePlanRequest.CurrencyValue.class));
    if (json.has("paymentMethod"))
      request.setPaymentMethod(
          value(
              json,
              "paymentMethod",
              "PAYMENT_METHOD_",
              ChangePlanRequest.PaymentMethodValue.class));
    return request.build();
  }

  static CreateInvoiceRequest invoice(JsonNode json) {
    var request =
        CreateInvoiceRequest.newBuilder()
            .setPlanVersionId(identifier(json, "planVersionId"))
            .setPurpose(value(json, "purpose", "PURPOSE_", CreateInvoiceRequest.PurposeValue.class))
            .setCurrency(
                value(json, "currency", "CURRENCY_", CreateInvoiceRequest.CurrencyValue.class))
            .setPaymentMethod(
                value(
                    json,
                    "paymentMethod",
                    "PAYMENT_METHOD_",
                    CreateInvoiceRequest.PaymentMethodValue.class));
    if (json.has("buyer")) request.setBuyer(buyer(json));
    if (json.has("billingProfileVersion")) {
      String version = text(json, "billingProfileVersion", 19);
      if (!version.matches("0|[1-9][0-9]{0,18}")) throw invalid("billingProfileVersion");
      request.setBillingProfileVersion(version);
    }
    if (!request.hasBuyer() && !request.hasBillingProfileVersion())
      throw invalid("billingProfileVersion", "REQUIRED");
    return request.build();
  }

  static AutopayConsentRequest consent(JsonNode json) {
    if (!json.path("consent").isBoolean()) throw invalid("consent");
    var request =
        AutopayConsentRequest.newBuilder()
            .setConsent(json.path("consent").asBoolean())
            .setConfirmed(confirmed(json));
    if (request.getConsent()) {
      request
          .setPaymentMethodId(identifier(json, "paymentMethodId"))
          .setTermsVersion(text(json, "termsVersion", 80));
    } else if (json.has("paymentMethodId") || json.has("termsVersion")) throw invalid("consent");
    return request.build();
  }
}
