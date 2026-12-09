package ru.taska.security.tenant;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import java.util.*;
import org.junit.jupiter.api.*;
import org.springframework.http.MediaType;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.controller.PasswordRecoveryController;
import ru.taska.domain.*;
import ru.taska.error.*;
import ru.taska.filter.*;
import ru.taska.security.SignupClientAddress;
import ru.taska.service.PasswordRecoveryClient;

class PasswordRecoveryHttpTest {
  PasswordRecoveryClient client;
  WebTestClient http;

  @BeforeEach
  void setup() {
    client = mock(PasswordRecoveryClient.class);
    var contexts = mock(GatewayContextFactory.class);
    when(contexts.buildContext(anyString(), any(), eq(EndpointSecurity.PUBLIC)))
        .thenReturn(Mono.just(new GatewayContext("request", "api-gateway", null)));
    var errors =
        new GatewayErrorHandler(
            tools.jackson.databind.json.JsonMapper.builder().build(), new RestErrorMapper());
    org.springframework.test.util.ReflectionTestUtils.setField(errors, "trustedEnabled", true);
    http =
        WebTestClient.bindToController(
                new PasswordRecoveryController(
                    new GatewayRequestExecutor(new RequestIdProvider(), contexts),
                    client,
                    new SignupClientAddress("")))
            .webFilter(
                (e, c) -> c.filter(e).onErrorResume(error -> errors.handleError(e, error, "trace")))
            .build();
  }

  @Test
  void anonymousRequestDoesNotForwardSpoofedAddressOrRequireSession() {
    when(client.request(eq("unknown@example.invalid"), eq("unknown"), any()))
        .thenReturn(
            Mono.just(
                PasswordRecoveryAcknowledgement.newBuilder()
                    .setAccepted(true)
                    .setRetryAfterSeconds(60)
                    .build()));
    http.post()
        .uri("/api/v1/auth/password-recovery")
        .header("Idempotency-Key", UUID.randomUUID().toString())
        .header("X-Forwarded-For", "attacker")
        .contentType(MediaType.APPLICATION_JSON)
        .bodyValue(Map.of("email", "unknown@example.invalid"))
        .exchange()
        .expectStatus()
        .isAccepted()
        .expectHeader()
        .valueEquals("Cache-Control", "no-store")
        .expectBody()
        .json("{\"accepted\":true,\"retryAfterSeconds\":60}");
    verify(client).request(eq("unknown@example.invalid"), eq("unknown"), any());
  }

  @Test
  void strictShapeCanonicalKeyAndDuplicateFieldsAreRejected() {
    for (String body :
        List.of(
            "{\"email\":\"a@example.invalid\",\"tenantId\":\"other\"}",
            "{\"email\":\"a@example.invalid\",\"email\":\"b@example.invalid\"}",
            "{}"))
      http.post()
          .uri("/api/v1/auth/password-recovery")
          .header("Idempotency-Key", UUID.randomUUID().toString())
          .contentType(MediaType.APPLICATION_JSON)
          .bodyValue(body)
          .exchange()
          .expectStatus()
          .isBadRequest();
    http.post()
        .uri("/api/v1/auth/password-recovery")
        .contentType(MediaType.APPLICATION_JSON)
        .bodyValue(Map.of("email", "a@example.invalid"))
        .exchange()
        .expectStatus()
        .isBadRequest();
    verifyNoInteractions(client);
  }

  @Test
  void completeReturnsNoSessionAndUsesUnifiedProblemStatus() {
    when(client.complete(anyString(), anyString(), any(), anyString())).thenReturn(Mono.empty());
    http.post()
        .uri("/api/v1/auth/password-recovery/complete")
        .header("Idempotency-Key", UUID.randomUUID().toString())
        .contentType(MediaType.APPLICATION_JSON)
        .bodyValue(Map.of("token", "limited-proof", "newPassword", "Replacement1!"))
        .exchange()
        .expectStatus()
        .isNoContent()
        .expectBody()
        .isEmpty();
    when(client.complete(anyString(), anyString(), any(), anyString()))
        .thenReturn(
            Mono.error(
                new ru.taska.exception.DomainException(
                    ru.taska.exception.DomainStatus.FAILED_PRECONDITION,
                    "CONFIRMATION_EXPIRED",
                    Map.of("code", "CONFIRMATION_EXPIRED"))));
    http.post()
        .uri("/api/v1/auth/password-recovery/complete")
        .header("Idempotency-Key", UUID.randomUUID().toString())
        .contentType(MediaType.APPLICATION_JSON)
        .bodyValue(Map.of("token", "invalid-proof", "newPassword", "Replacement1!"))
        .exchange()
        .expectStatus()
        .value(status -> assertThat(status).isEqualTo(422))
        .expectHeader()
        .contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON)
        .expectBody()
        .jsonPath("$.code")
        .isEqualTo("CONFIRMATION_EXPIRED");
  }
}
