package ru.taska.controller;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;
import mapper.GrpcExceptionMapper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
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

class BillingProfileConflictContractTest {
  private static final String PATH = "/api/v1/tenants/{tenantId}/billing/profile";
  private static final String PENDING = "OWNERSHIP_TRANSFER_PENDING";
  private static final JsonMapper JSON = JsonMapper.builder().build();

  static void verify(JsonNode contract) {
    var schemas = contract.path("components").path("schemas");
    assertThat(schemas.path("ErrorCodeDto").path("enum").toString()).contains('"' + PENDING + '"');
    assertThat(schemas.path("CapabilityDenialCode").path("enum").toString()).doesNotContain(PENDING);
    var profile = contract.path("paths").path(PATH);
    for (String method : new String[] {"get", "put"}) {
      var response = profile.path(method).path("responses").path("409");
      assertThat(response.has("$ref")).isFalse();
      assertThat(response.path("description").asString()).contains(PENDING, "ABORTED");
      assertThat(response.path("headers").path("X-Request-Id").path("$ref").asString())
          .isEqualTo("#/components/headers/X-RequestId-Header");
      for (String media : new String[] {"application/json", "application/problem+json"}) {
        var content = response.path("content").path(media);
        assertThat(content.path("schema").path("$ref").asString())
            .isEqualTo("#/components/schemas/RestErrorResponse");
        var example = content.path("examples").path("ownershipTransferPending").path("value");
        assertThat(example.path("details").path("code").asString()).isEqualTo(PENDING);
        assertThat(example.has("buyer")).isFalse();
      }
      assertThat(profile.path(method).path("responses").path("403").path("$ref").asString())
          .isEqualTo("#/components/responses/ErrorResponse");
    }
    assertThat(profile.path("put").path("responses").path("409").path("description").asString())
        .contains("IDEMPOTENCY_CONFLICT", "VERSION_CONFLICT", "412");
    assertThat(profile.path("put").path("responses").path("412").path("$ref").asString())
        .isEqualTo("#/components/responses/ErrorResponse");
    assertThat(profile.path("put").path("requestBody").path("content").path("application/json")
        .path("schema").path("$ref").asString()).isEqualTo("#/components/schemas/PutBillingProfileDto");
  }

  @Test
  void sourceDocumentsBothOperationsAndOnlyTheRestEnumExtension() throws Exception {
    verify(contract());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void examplesMatchTheActualGrpcMappingForBothOperations(boolean trusted) throws Exception {
    var handler = new GatewayErrorHandler(JSON, new RestErrorMapper());
    ReflectionTestUtils.setField(handler, "trustedEnabled", trusted);
    var error = GrpcExceptionMapper.toStatusRuntimeException(
        new DomainException(DomainStatus.ABORTED, PENDING, Map.of("code", PENDING)));
    String media = trusted ? "application/problem+json" : "application/json";
    for (String method : new String[] {"get", "put"}) {
      String path = PATH.replace("{tenantId}", "00000000-0000-0000-0000-000000000630");
      var request = method.equals("get") ? MockServerHttpRequest.get(path)
          : MockServerHttpRequest.put(path);
      var exchange = MockServerWebExchange.from(request);
      handler.handleError(exchange, error, "billing-profile-conflict-example").block();
      assertThat(exchange.getResponse().getStatusCode().value()).isEqualTo(409);
      assertThat(exchange.getResponse().getHeaders().getContentType().toString()).isEqualTo(media);
      var actual = JSON.readTree(exchange.getResponse().getBodyAsString().block());
      var example = contract().path("paths").path(PATH).path(method).path("responses")
          .path("409").path("content").path(media).path("examples")
          .path("ownershipTransferPending").path("value");
      for (String key : example.propertyNames()) {
        assertThat(actual.path(key)).as(method + " " + key).isEqualTo(example.path(key));
      }
      assertThat(actual.path("details").propertyNames()).containsExactly("code");
    }
  }

  private static JsonNode contract() throws Exception {
    try (var input = BillingProfileConflictContractTest.class.getResourceAsStream("/static/openapi.yml")) {
      Map<String, Object> source = new Yaml(new SafeConstructor(new LoaderOptions())).load(input);
      return JSON.valueToTree(source);
    }
  }
}
