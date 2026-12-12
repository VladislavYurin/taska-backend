package ru.taska.security.tenant;

import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import java.util.*;
import org.junit.jupiter.api.*;
import org.springframework.http.MediaType;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.controller.AccountEmailChangeController;
import ru.taska.domain.*;
import ru.taska.error.*;
import ru.taska.filter.*;
import ru.taska.security.SignupClientAddress;
import ru.taska.service.TenantManagementClient;

class AccountEmailChangeHttpTest {
  TenantManagementClient client;
  WebTestClient http;
  final UUID id = UUID.randomUUID();

  @BeforeEach
  void setup() {
    client = mock(TenantManagementClient.class);
    var contexts = mock(GatewayContextFactory.class);
    when(contexts.buildContext(anyString(), any(), eq(EndpointSecurity.JWT_SESSION_REQUIRED)))
        .thenReturn(Mono.just(new GatewayContext("request", "api-gateway", null)));
    var errors =
        new GatewayErrorHandler(
            tools.jackson.databind.json.JsonMapper.builder().build(), new RestErrorMapper());
    org.springframework.test.util.ReflectionTestUtils.setField(errors, "trustedEnabled", true);
    http =
        WebTestClient.bindToController(
                new AccountEmailChangeController(
                    new GatewayRequestExecutor(new RequestIdProvider(), contexts),
                    client,
                    new SignupClientAddress("")))
            .webFilter(
                (e, c) -> c.filter(e).onErrorResume(error -> errors.handleError(e, error, "trace")))
            .build();
  }

  EmailChangeChallenge challenge() {
    return EmailChangeChallenge.newBuilder()
        .setChallengeId(id.toString())
        .setPurpose("CHANGE_EMAIL")
        .setExpiresAt("2026-12-08T10:10:00Z")
        .setDelivery("EMAIL")
        .setMaskedDestination("n***@example.invalid")
        .setRetryAfterSeconds(60)
        .setResendsRemaining(3)
        .build();
  }

  WebTestClient.RequestBodySpec post(String suffix) {
    return http.post()
        .uri("/api/v1/account/email-changes" + suffix)
        .header("Idempotency-Key", UUID.randomUUID().toString())
        .contentType(MediaType.APPLICATION_JSON);
  }

  @Test
  void socialStartAllowsAbsentPasswordAndNeverForwardsClientAddress() {
    when(client.startEmailChange(eq("new@example.invalid"), eq(""), eq("unknown"), any(), any()))
        .thenReturn(Mono.just(challenge()));
    post("")
        .header("X-Forwarded-For", "attacker")
        .bodyValue(Map.of("newEmail", "new@example.invalid"))
        .exchange()
        .expectStatus()
        .isCreated()
        .expectBody()
        .jsonPath("$.purpose")
        .isEqualTo("CHANGE_EMAIL")
        .jsonPath("$.retryAfterSeconds")
        .isEqualTo(60)
        .jsonPath("$.resendsRemaining")
        .isEqualTo(3)
        .jsonPath("$.code")
        .doesNotExist();
  }

  @Test
  void strictShapeCanonicalUuidAndCodeAreValidated() {
    for (String body :
        List.of(
            "{}",
            "{\"newEmail\":\"a@example.invalid\",\"accountId\":\"other\"}",
            "{\"newEmail\":\"a@example.invalid\",\"newEmail\":\"b@example.invalid\"}",
            "{\"newEmail\":\"a@example.invalid\",\"currentPassword\":null}"))
      post("").bodyValue(body).exchange().expectStatus().isBadRequest();
    post("/confirm")
        .bodyValue(Map.of("challengeId", id.toString(), "code", "1234abcd"))
        .exchange()
        .expectStatus()
        .isBadRequest();
    post("/confirm")
        .bodyValue(Map.of("challengeId", "1-1-1-1-1", "code", "12345678"))
        .exchange()
        .expectStatus()
        .isBadRequest();
    post("/" + id + "/resend").bodyValue("{}").exchange().expectStatus().is4xxClientError();
    verifyNoInteractions(client);
  }

  @Test
  void confirmHasNoSessionResponseAndResendHasNoBody() {
    when(client.confirmEmailChange(eq(id.toString()), eq("12345678"), any(), any()))
        .thenReturn(Mono.empty());
    post("/confirm")
        .bodyValue(Map.of("challengeId", id.toString(), "code", "12345678"))
        .exchange()
        .expectStatus()
        .isNoContent()
        .expectBody()
        .isEmpty();
    when(client.resendEmailChange(eq(id.toString()), any(), any()))
        .thenReturn(Mono.just(challenge()));
    post("/" + id + "/resend")
        .exchange()
        .expectStatus()
        .isCreated()
        .expectBody()
        .jsonPath("$.challengeId")
        .isEqualTo(id.toString());
  }

  @Test
  void currentPasswordFailureIs400AndOccupiedEmail409() {
    for (var entry :
        Map.of(
                "VALIDATION_FAILED",
                400,
                "EMAIL_IN_USE",
                409,
                "OPERATOR_REQUIRED",
                403,
                "CONFIRMATION_EXPIRED",
                422)
            .entrySet()) {
      var domainStatus =
          switch (entry.getKey()) {
            case "EMAIL_IN_USE" -> ru.taska.exception.DomainStatus.ALREADY_EXISTS;
            case "OPERATOR_REQUIRED" -> ru.taska.exception.DomainStatus.PERMISSION_DENIED;
            case "CONFIRMATION_EXPIRED" -> ru.taska.exception.DomainStatus.FAILED_PRECONDITION;
            default -> ru.taska.exception.DomainStatus.INVALID_ARGUMENT;
          };
      when(client.startEmailChange(anyString(), anyString(), anyString(), any(), any()))
          .thenReturn(
              Mono.error(
                  new ru.taska.exception.DomainException(
                      domainStatus,
                      entry.getKey(),
                      Map.of("code", entry.getKey(), "field", "currentPassword"))));
      post("")
          .bodyValue(Map.of("newEmail", "new@example.invalid", "currentPassword", "wrong"))
          .exchange()
          .expectStatus()
          .value(
              status ->
                  org.junit.jupiter.api.Assertions.assertEquals(
                      entry.getValue().intValue(), status))
          .expectHeader()
          .contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON)
          .expectBody()
          .jsonPath("$.code")
          .isEqualTo(entry.getKey());
      if (entry.getKey().equals("VALIDATION_FAILED"))
        post("")
            .bodyValue(Map.of("newEmail", "new@example.invalid", "currentPassword", "wrong"))
            .exchange()
            .expectBody()
            .jsonPath("$.violations[0].field")
            .isEqualTo("currentPassword");
    }
  }

  @Test
  void fieldViolationReasonsAndReauthenticationArePreserved() {
    for (var entry :
        Map.of(
                "REQUIRED",
                "This field is required",
                "FORMAT",
                "Invalid format",
                "MISMATCH",
                "The value does not match",
                "REAUTH_REQUIRED",
                "Sign in again to continue")
            .entrySet()) {
      when(client.startEmailChange(anyString(), anyString(), anyString(), any(), any()))
          .thenReturn(
              Mono.error(
                  new ru.taska.exception.DomainException(
                      ru.taska.exception.DomainStatus.INVALID_ARGUMENT,
                      "VALIDATION_FAILED",
                      Map.of(
                          "code",
                          "VALIDATION_FAILED",
                          "field",
                          "currentPassword",
                          "violation",
                          entry.getKey()))));
      post("")
          .bodyValue(Map.of("newEmail", "a@example.invalid"))
          .exchange()
          .expectStatus()
          .isBadRequest()
          .expectBody()
          .jsonPath("$.violations[0].code")
          .isEqualTo(entry.getKey())
          .jsonPath("$.violations[0].message")
          .isEqualTo(entry.getValue());
    }
    when(client.startEmailChange(anyString(), anyString(), anyString(), any(), any()))
        .thenReturn(
            Mono.error(
                new ru.taska.exception.DomainException(
                    ru.taska.exception.DomainStatus.PERMISSION_DENIED,
                    "REAUTHENTICATION_REQUIRED",
                    Map.of("code", "REAUTHENTICATION_REQUIRED"))));
    post("")
        .bodyValue(Map.of("newEmail", "a@example.invalid"))
        .exchange()
        .expectStatus()
        .isForbidden()
        .expectBody()
        .jsonPath("$.code")
        .isEqualTo("REAUTHENTICATION_REQUIRED");
  }

  @Test
  void inputDistinguishesRequiredFromFormatBeforeDispatch() {
    post("")
        .bodyValue(Map.of())
        .exchange()
        .expectStatus()
        .isBadRequest()
        .expectBody()
        .jsonPath("$.violations[0].field")
        .isEqualTo("newEmail")
        .jsonPath("$.violations[0].code")
        .isEqualTo("REQUIRED");
    post("")
        .bodyValue(Map.of("newEmail", " "))
        .exchange()
        .expectStatus()
        .isBadRequest()
        .expectBody()
        .jsonPath("$.violations[0].code")
        .isEqualTo("REQUIRED");
    post("")
        .bodyValue(Map.of("newEmail", 42))
        .exchange()
        .expectStatus()
        .isBadRequest()
        .expectBody()
        .jsonPath("$.violations[0].code")
        .isEqualTo("FORMAT");
    post("/confirm")
        .bodyValue(Map.of())
        .exchange()
        .expectStatus()
        .isBadRequest()
        .expectBody()
        .jsonPath("$.violations[0].field")
        .isEqualTo("challengeId")
        .jsonPath("$.violations[0].code")
        .isEqualTo("REQUIRED");
    post("/confirm")
        .bodyValue(Map.of("challengeId", id.toString()))
        .exchange()
        .expectStatus()
        .isBadRequest()
        .expectBody()
        .jsonPath("$.violations[0].field")
        .isEqualTo("code")
        .jsonPath("$.violations[0].code")
        .isEqualTo("REQUIRED");
    http.post()
        .uri("/api/v1/account/email-changes")
        .contentType(MediaType.APPLICATION_JSON)
        .bodyValue(Map.of("newEmail", "a@example.invalid"))
        .exchange()
        .expectStatus()
        .isBadRequest()
        .expectBody()
        .jsonPath("$.violations[0].field")
        .isEqualTo("Idempotency-Key")
        .jsonPath("$.violations[0].code")
        .isEqualTo("REQUIRED");
    verifyNoInteractions(client);
  }

  @Test
  void resendLimitHasNoRetryHeaderAndDeadlineIs504() {
    when(client.resendEmailChange(anyString(), any(), any()))
        .thenReturn(
            Mono.error(
                new ru.taska.exception.DomainException(
                    ru.taska.exception.DomainStatus.RESOURCE_EXHAUSTED,
                    "RATE_LIMITED",
                    Map.of("code", "RATE_LIMITED", "reason", "RESEND_LIMIT"))));
    post("/" + id + "/resend")
        .exchange()
        .expectStatus()
        .isEqualTo(429)
        .expectHeader()
        .doesNotExist("Retry-After")
        .expectBody()
        .jsonPath("$.details.reason")
        .isEqualTo("RESEND_LIMIT");
    when(client.resendEmailChange(anyString(), any(), any()))
        .thenReturn(
            Mono.error(
                new ru.taska.exception.DomainException(
                    ru.taska.exception.DomainStatus.RESOURCE_EXHAUSTED,
                    "RATE_LIMITED",
                    Map.of("code", "RATE_LIMITED", "retryAfterSeconds", "21"))));
    post("/" + id + "/resend")
        .exchange()
        .expectStatus()
        .isEqualTo(429)
        .expectHeader()
        .valueEquals("Retry-After", "21");
    when(client.resendEmailChange(anyString(), any(), any()))
        .thenReturn(Mono.error(io.grpc.Status.DEADLINE_EXCEEDED.asRuntimeException()));
    post("/" + id + "/resend").exchange().expectStatus().isEqualTo(504);
  }
}
