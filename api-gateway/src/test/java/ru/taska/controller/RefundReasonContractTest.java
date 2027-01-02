package ru.taska.controller;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;
import mapper.GrpcExceptionMapper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.http.MediaType;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import org.springframework.test.util.ReflectionTestUtils;
import org.yaml.snakeyaml.LoaderOptions;
import org.yaml.snakeyaml.Yaml;
import org.yaml.snakeyaml.constructor.SafeConstructor;
import ru.taska.error.GatewayErrorHandler;
import ru.taska.error.RestErrorMapper;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

class RefundReasonContractTest {
  private static final String PATH = "/api/v1/tenants/{tenantId}/billing/refunds";
  private static final JsonMapper JSON = JsonMapper.builder().build();

  static void verify(JsonNode contract) {
    var schemas = contract.path("components").path("schemas");
    var dto = schemas.path("RefundRequestDto");
    assertThat(dto.path("properties").propertyNames())
        .containsExactlyInAnyOrder("invoiceId", "paymentId", "reasonCode", "reason", "confirmed");
    assertThat(dto.path("required").toString())
        .isEqualTo("[\"reason\",\"reasonCode\",\"confirmed\"]");
    var reason = dto.path("properties").path("reason");
    assertThat(reason.path("type").asString()).isEqualTo("string");
    assertThat(reason.path("minLength").asInt()).isEqualTo(1);
    assertThat(reason.path("maxLength").asInt()).isEqualTo(1000);
    assertThat(reason.has("pattern")).isFalse();
    assertThat(reason.path("description").asString())
        .contains(
            "UTF-16", "String.isBlank", "U+0000–U+001F", "U+007F–U+009F", "TAB", "LF", "CR", "DEL");
    String example = reason.path("example").asString();
    assertThat(example.isBlank()).isFalse();
    assertThat(example.length()).isBetween(1, 1000);
    assertThat(example.chars().anyMatch(Character::isISOControl)).isFalse();
    assertThat(schemas.path("RefundDecisionDto").path("properties").path("reason"))
        .isEqualTo(JSON.readTree("{\"type\":\"string\",\"minLength\":1,\"maxLength\":1000}"));
    var response = contract.path("paths").path(PATH).path("post").path("responses").path("400");
    assertThat(response.has("$ref")).isFalse();
    for (String media : new String[] {"application/json", "application/problem+json"}) {
      var content = response.path("content").path(media);
      assertThat(content.path("schema").path("$ref").asString())
          .isEqualTo("#/components/schemas/RestErrorResponse");
      assertThat(content.path("examples").path("invalidReason").path("value")
              .path("details").path("code").asString())
          .isEqualTo("VALIDATION_FAILED");
    }
  }

  @Test
  void sourceDocumentsTheExistingRuleWithoutChangingDtoFields() throws Exception {
    verify(contract());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void publishedErrorExampleMatchesTheActualGrpcErrorWithoutThePrivateReason(boolean trusted)
      throws Exception {
    var handler = new GatewayErrorHandler(JSON, new RestErrorMapper());
    ReflectionTestUtils.setField(handler, "trustedEnabled", trusted);
    var exchange =
        MockServerWebExchange.from(
            MockServerHttpRequest.post(
                PATH.replace("{tenantId}", "00000000-0000-0000-0000-000000000628")));
    var error =
        GrpcExceptionMapper.toStatusRuntimeException(
            new DomainException(
                DomainStatus.INVALID_ARGUMENT,
                "VALIDATION_FAILED",
                Map.of("code", "VALIDATION_FAILED")));
    handler.handleError(exchange, error, "refund-validation-example").block();
    MediaType media = trusted ? MediaType.APPLICATION_PROBLEM_JSON : MediaType.APPLICATION_JSON;
    assertThat(exchange.getResponse().getStatusCode().value()).isEqualTo(400);
    assertThat(exchange.getResponse().getHeaders().getContentType()).isEqualTo(media);
    assertThat(exchange.getResponse().getHeaders().getFirst("X-Request-Id"))
        .isEqualTo("refund-validation-example");
    var actual = JSON.readTree(exchange.getResponse().getBodyAsString().block());
    var example =
        contract().path("paths").path(PATH).path("post").path("responses").path("400")
            .path("content").path(media.toString()).path("examples")
            .path("invalidReason").path("value");
    for (String key : example.propertyNames()) {
      assertThat(actual.path(key)).as(key).isEqualTo(example.path(key));
    }
    assertThat(actual.has("reason")).isFalse();
    assertThat(actual.path("details").propertyNames()).containsExactly("code");
  }

  private static JsonNode contract() throws Exception {
    try (var input = RefundReasonContractTest.class.getResourceAsStream("/static/openapi.yml")) {
      Map<String, Object> source = new Yaml(new SafeConstructor(new LoaderOptions())).load(input);
      return JSON.valueToTree(source);
    }
  }
}
