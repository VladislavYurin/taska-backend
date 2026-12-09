package ru.taska.security.tenant;

import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import java.util.*;
import org.junit.jupiter.api.*;
import org.springframework.http.MediaType;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.controller.AccountDeletionController;
import ru.taska.domain.*;
import ru.taska.error.*;
import ru.taska.filter.*;
import ru.taska.security.SignupClientAddress;
import ru.taska.service.AccountDeletionClient;

class AccountDeletionHttpTest {
  AccountDeletionClient client;
  WebTestClient http;
  final UUID id = UUID.randomUUID();

  @BeforeEach
  void setup() {
    client = mock(AccountDeletionClient.class);
    var contexts = mock(GatewayContextFactory.class);
    when(contexts.buildContext(anyString(), any(), eq(EndpointSecurity.PUBLIC)))
        .thenReturn(Mono.just(new GatewayContext("request", "api-gateway", null)));
    var errors =
        new GatewayErrorHandler(
            tools.jackson.databind.json.JsonMapper.builder().build(), new RestErrorMapper());
    org.springframework.test.util.ReflectionTestUtils.setField(errors, "trustedEnabled", true);
    http =
        WebTestClient.bindToController(
                new AccountDeletionController(
                    new GatewayRequestExecutor(new RequestIdProvider(), contexts),
                    client,
                    new BearerTokenExtractor(),
                    new SignupClientAddress("")))
            .webFilter(
                (e, c) -> c.filter(e).onErrorResume(error -> errors.handleError(e, error, "trace")))
            .build();
  }

  WebTestClient.RequestBodySpec post(String path) {
    return http.post()
        .uri("/api/v1/account/" + path)
        .header("Authorization", "Bearer owned")
        .header("Idempotency-Key", UUID.randomUUID().toString())
        .contentType(MediaType.APPLICATION_JSON);
  }

  Map<String, Object> body() {
    return Map.of("challengeId", id.toString(), "code", "12345678", "confirmed", true);
  }

  @Test
  void ownerBearerIsPrivateAndPublicFieldsAreStrict() {
    when(client.start(eq("owned"), eq("TELEGRAM"), eq("unknown"), any()))
        .thenReturn(
            Mono.just(
                AccountDeletionChallenge.newBuilder()
                    .setChallengeId(id.toString())
                    .setPurpose("DELETE_ACCOUNT")
                    .setDelivery("TELEGRAM")
                    .setExpiresAt("2026-12-08T10:10:00Z")
                    .build()));
    post("deletion-challenges")
        .header("X-Forwarded-For", "attacker")
        .bodyValue(Map.of("channel", "TELEGRAM"))
        .exchange()
        .expectStatus()
        .isCreated()
        .expectHeader()
        .valueEquals("Cache-Control", "no-store")
        .expectBody()
        .jsonPath("$.delivery")
        .isEqualTo("TELEGRAM")
        .jsonPath("$.maskedDestination")
        .doesNotExist()
        .jsonPath("$.code")
        .doesNotExist()
        .jsonPath("$.bearer")
        .doesNotExist();
    for (String invalid :
        List.of(
            "{}",
            "{\"channel\":\"SMS\"}",
            "{\"channel\":\"EMAIL\",\"userId\":\"other\"}",
            "{\"channel\":\"EMAIL\",\"channel\":\"TELEGRAM\"}"))
      post("deletion-challenges").bodyValue(invalid).exchange().expectStatus().isBadRequest();
  }

  @Test
  void confirmationAndIdempotencyShapeCannotBeForged() {
    for (Map<String, Object> invalid :
        List.of(
            Map.<String, Object>of(
                "challengeId", id.toString(), "code", "1234abcd", "confirmed", true),
            Map.<String, Object>of(
                "challengeId", id.toString(), "code", "12345678", "confirmed", false),
            Map.<String, Object>of(
                "challengeId",
                id.toString(),
                "code",
                "12345678",
                "confirmed",
                true,
                "accountId",
                UUID.randomUUID().toString())))
      post("deletion").bodyValue(invalid).exchange().expectStatus().isBadRequest();
    http.post()
        .uri("/api/v1/account/deletion")
        .header("Authorization", "Bearer owned")
        .contentType(MediaType.APPLICATION_JSON)
        .bodyValue(body())
        .exchange()
        .expectStatus()
        .isBadRequest();
    verifyNoInteractions(client);
  }

  @Test
  void deletionIs202WithOperationAndNoNewCredential() {
    when(client.confirm(eq("owned"), eq(id.toString()), eq("12345678"), any()))
        .thenReturn(
            Mono.just(
                Operation.newBuilder()
                    .setId(UUID.randomUUID().toString())
                    .setType("DELETE_ACCOUNT")
                    .setState(Operation.StateValue.STATE_RUNNING)
                    .setCreatedAt("2026-12-08T10:00:00Z")
                    .setUpdatedAt("2026-12-08T10:00:00Z")
                    .build()));
    post("deletion")
        .bodyValue(body())
        .exchange()
        .expectStatus()
        .isAccepted()
        .expectHeader()
        .valueEquals("Cache-Control", "no-store")
        .expectBody()
        .jsonPath("$.state")
        .isEqualTo("RUNNING")
        .jsonPath("$.type")
        .isEqualTo("DELETE_ACCOUNT")
        .jsonPath("$.accessToken")
        .doesNotExist();
  }

  @Test
  void ambiguousMutationDeadlineIs504AndBusinessErrorsKeepCodes() {
    when(client.confirm(anyString(), anyString(), anyString(), any()))
        .thenReturn(
            Mono.error(
                io.grpc.Status.DEADLINE_EXCEEDED.asRuntimeException(
                    mapper.GrpcErrorDetails.encode(Map.of("code", "DEPENDENCY_UNAVAILABLE")))));
    post("deletion").bodyValue(body()).exchange().expectStatus().isEqualTo(504);
    for (var e :
        Map.of(
                "OWNER_MEMBERSHIP_PROTECTED",
                409,
                "LAST_ADMIN",
                409,
                "CONFIRMATION_EXPIRED",
                422,
                "RESOURCE_NOT_FOUND",
                404,
                "SESSION_REQUIRED",
                403)
            .entrySet()) {
      var status =
          switch (e.getKey()) {
            case "CONFIRMATION_EXPIRED" -> ru.taska.exception.DomainStatus.FAILED_PRECONDITION;
            case "RESOURCE_NOT_FOUND" -> ru.taska.exception.DomainStatus.NOT_FOUND;
            case "SESSION_REQUIRED" -> ru.taska.exception.DomainStatus.PERMISSION_DENIED;
            default -> ru.taska.exception.DomainStatus.ALREADY_EXISTS;
          };
      when(client.confirm(anyString(), anyString(), anyString(), any()))
          .thenReturn(
              Mono.error(
                  new ru.taska.exception.DomainException(
                      status, e.getKey(), Map.of("code", e.getKey()))));
      post("deletion")
          .bodyValue(body())
          .exchange()
          .expectStatus()
          .value(
              statusCode ->
                  org.junit.jupiter.api.Assertions.assertEquals(
                      e.getValue().intValue(), statusCode))
          .expectBody()
          .jsonPath("$.code")
          .isEqualTo(e.getKey());
    }
  }

  @Test
  void bearerIsMandatoryEvenForReceiptAndEmptyMembershipReadIs200() {
    http.get()
        .uri("/api/v1/account/deletion-prerequisites")
        .exchange()
        .expectStatus()
        .isUnauthorized();
    http.get()
        .uri("/api/v1/account/deletion-prerequisites")
        .header("Authorization", "Bearer a", "Bearer b")
        .exchange()
        .expectStatus()
        .isUnauthorized();
    verifyNoInteractions(client);
    when(client.prerequisites("owned"))
        .thenReturn(
            Mono.just(
                AccountDeletionPrerequisites.newBuilder()
                    .setJson(
                        "{\"allowed\":true,\"ownedTenantCount\":\"0\",\"lastAdminTenantCount\":\"0\",\"channels\":[]}")
                    .build()));
    http.get()
        .uri("/api/v1/account/deletion-prerequisites")
        .header("Authorization", "Bearer owned")
        .exchange()
        .expectStatus()
        .isOk()
        .expectBody()
        .jsonPath("$.ownedTenantCount")
        .isEqualTo("0");
  }

  @Test
  void everyDeletion503IncludesAnOutcomeAndPolicyRefusalIsNotApplied() {
    for (String code : List.of("POLICY_NOT_CONFIGURED", "DEPENDENCY_UNAVAILABLE")) {
      var failure =
          new ru.taska.exception.DomainException(
              ru.taska.exception.DomainStatus.UNAVAILABLE, code, Map.of("code", code));
      when(client.start(anyString(), anyString(), anyString(), any()))
          .thenReturn(Mono.error(failure));
      when(client.confirm(anyString(), anyString(), anyString(), any()))
          .thenReturn(Mono.error(failure));
      when(client.prerequisites(anyString())).thenReturn(Mono.error(failure));
      String expected = code.equals("POLICY_NOT_CONFIGURED") ? "NOT_APPLIED" : "UNKNOWN";
      post("deletion-challenges")
          .bodyValue(Map.of("channel", "EMAIL"))
          .exchange()
          .expectStatus()
          .isEqualTo(503)
          .expectBody()
          .jsonPath("$.details.outcome")
          .isEqualTo(expected);
      post("deletion")
          .bodyValue(body())
          .exchange()
          .expectStatus()
          .isEqualTo(503)
          .expectBody()
          .jsonPath("$.details.outcome")
          .isEqualTo(expected);
      http.get()
          .uri("/api/v1/account/deletion-prerequisites")
          .header("Authorization", "Bearer owned")
          .exchange()
          .expectStatus()
          .isEqualTo(503)
          .expectBody()
          .jsonPath("$.details.outcome")
          .isEqualTo(expected);
    }
  }
}
