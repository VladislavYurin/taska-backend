package ru.taska.error;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.grpc.Status;
import jakarta.validation.ConstraintViolation;
import jakarta.validation.ConstraintViolationException;
import jakarta.validation.Path;
import java.util.LinkedHashSet;
import java.util.Map;
import mapper.GrpcErrorDetails;
import org.junit.jupiter.api.Test;
import org.springframework.core.MethodParameter;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.validation.BeanPropertyBindingResult;
import org.springframework.web.bind.support.WebExchangeBindException;
import ru.taska.domain.dto.AdminGrantRequestDto;
import ru.taska.filter.RequestIdProvider;
import tools.jackson.databind.ObjectMapper;

class AdminGrantProblemContractTest {
  private static final String ROOT = "/api/v1/admin/integration-grants";

  @Test
  void missingAndStalePreconditionsUsePublishedStatuses() {
    var mapper = new ObjectMapper();
    var handler = new GatewayErrorHandler(mapper, new RestErrorMapper());
    ReflectionTestUtils.setField(handler, "trustedEnabled", true);
    for (var entry : Map.of(Status.FAILED_PRECONDITION, 428, Status.ABORTED, 412).entrySet()) {
      var exchange = MockServerWebExchange.from(MockServerHttpRequest.put(ROOT + "/id"));
      handler.handleError(exchange, entry.getKey().asRuntimeException(
          GrpcErrorDetails.encode(Map.of("code", "VERSION_CONFLICT"))), "owned-request").block();
      var body = mapper.readTree(exchange.getResponse().getBodyAsString().block());
      assertThat(exchange.getResponse().getStatusCode().value()).isEqualTo(entry.getValue());
      assertThat(exchange.getResponse().getHeaders().getContentType()).isEqualTo(MediaType.APPLICATION_PROBLEM_JSON);
      assertThat(body.path("code").asText()).isEqualTo("VERSION_CONFLICT");
      assertThat(body.path("status").asInt()).isEqualTo(entry.getValue());
    }
  }

  @Test
  void remoteValidationKeepsSafeFieldViolation() {
    var mapper = new ObjectMapper();
    var handler = new GatewayErrorHandler(mapper, new RestErrorMapper());
    ReflectionTestUtils.setField(handler, "trustedEnabled", true);
    var exchange = MockServerWebExchange.from(MockServerHttpRequest.post(ROOT));
    handler.handleError(exchange, Status.INVALID_ARGUMENT.asRuntimeException(GrpcErrorDetails.encode(
        Map.of("code", "VALIDATION_FAILED", "field", "oauthClientId"))), "owned-request").block();
    var body = mapper.readTree(exchange.getResponse().getBodyAsString().block());
    assertThat(exchange.getResponse().getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    assertThat(body.path("violations").get(0).path("field").asText()).isEqualTo("oauthClientId");
    assertThat(body.path("code").asText()).isEqualTo("VALIDATION_FAILED");
    assertThat(body.path("requestId").asText()).isEqualTo("owned-request");
  }

  @Test
  void beanValidationUsesProblemWithoutRejectedValueOrValidationMessage() throws Exception {
    var request = new AdminGrantRequestDto().oauthClientId("private-rejected-value");
    var errors = new BeanPropertyBindingResult(request, "body");
    errors.rejectValue("oauthClientId", "Size", "message-containing-private-rejected-value");
    var method = AdminGrantProblemContractTest.class.getDeclaredMethod("input", AdminGrantRequestDto.class);
    var error = new WebExchangeBindException(new MethodParameter(method, 0), errors);
    var exchange = MockServerWebExchange.from(MockServerHttpRequest.post(ROOT));
    var response = new GatewayValidationExceptionHandler(new RequestIdProvider())
        .handleValidationException(error, exchange);
    assertThat(response.getHeaders().getContentType()).isEqualTo(MediaType.APPLICATION_PROBLEM_JSON);
    assertThat(response.getBody().getCode()).isEqualTo("VALIDATION_FAILED");
    assertThat(response.getBody().getViolations().getFirst().getField()).isEqualTo("oauthClientId");
    assertThat(new ObjectMapper().writeValueAsString(response.getBody())).doesNotContain("private-rejected-value");
  }

  private void input(AdminGrantRequestDto ignored) {}

  @Test
  void absentRequiredMemberUsesRequiredViolation() throws Exception {
    var errors = new BeanPropertyBindingResult(new AdminGrantRequestDto(), "body");
    errors.rejectValue("name", "NotNull", "private-validator-message");
    var method = AdminGrantProblemContractTest.class.getDeclaredMethod("input", AdminGrantRequestDto.class);
    var error = new WebExchangeBindException(new MethodParameter(method, 0), errors);
    var exchange = MockServerWebExchange.from(MockServerHttpRequest.post(ROOT));
    var response = new GatewayValidationExceptionHandler(new RequestIdProvider())
        .handleValidationException(error, exchange);
    assertThat(response.getBody().getViolations().getFirst().getField()).isEqualTo("name");
    assertThat(response.getBody().getViolations().getFirst().getCode()).isEqualTo("REQUIRED");
  }

  @Test
  @SuppressWarnings("unchecked")
  void violationCodeBelongsToTheSelectedFieldWhenSeveralFieldsFail() {
    ConstraintViolation<Object> malformed = mock(ConstraintViolation.class);
    ConstraintViolation<Object> absent = mock(ConstraintViolation.class);
    var clientPath = mock(Path.class);
    var namePath = mock(Path.class);
    when(clientPath.toString()).thenReturn("createAdminIntegrationGrant.oauthClientId");
    when(namePath.toString()).thenReturn("createAdminIntegrationGrant.name");
    when(malformed.getPropertyPath()).thenReturn(clientPath);
    when(absent.getPropertyPath()).thenReturn(namePath);
    when(malformed.getInvalidValue()).thenReturn("private-rejected-value");
    var violations = new LinkedHashSet<ConstraintViolation<?>>();
    violations.add(malformed);
    violations.add(absent);
    var error = mock(ConstraintViolationException.class);
    when(error.getConstraintViolations()).thenReturn(violations);
    var handler = new GatewayValidationExceptionHandler(new RequestIdProvider());
    var exchange = MockServerWebExchange.from(MockServerHttpRequest.post(ROOT));
    var first = handler.handleValidationException(error, exchange).getBody().getViolations().getFirst();
    assertThat(first.getField()).isEqualTo("oauthClientId");
    assertThat(first.getCode()).isEqualTo("INVALID_VALUE");
    violations.clear();
    violations.add(absent);
    violations.add(malformed);
    var second = handler.handleValidationException(error, exchange).getBody().getViolations().getFirst();
    assertThat(second.getField()).isEqualTo("name");
    assertThat(second.getCode()).isEqualTo("REQUIRED");
  }

  @Test
  void routeFamilyDoesNotChangeUnpublishedNestedOrNeighbourRoutes() {
    for (String path : new String[] {ROOT, ROOT + "/id"}) {
      var exchange = MockServerWebExchange.from(MockServerHttpRequest.get(path));
      assertThat(RestErrorContract.usesProblemContract(exchange, Map.of())).isTrue();
      assertThat(GatewayValidationExceptionHandler.isAdminGrantRoute(exchange)).isTrue();
    }
    for (String path : new String[] {ROOT + "/id/credentials", ROOT + "-other", "/api/v1/projects/id"}) {
      var exchange = MockServerWebExchange.from(MockServerHttpRequest.get(path));
      assertThat(RestErrorContract.usesProblemContract(exchange, Map.of())).isFalse();
      assertThat(GatewayValidationExceptionHandler.isAdminGrantRoute(exchange)).isFalse();
    }
  }
}
