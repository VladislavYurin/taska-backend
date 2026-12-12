package ru.taska.controller;

import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import java.util.*;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webflux.test.autoconfigure.WebFluxTest;
import org.springframework.context.annotation.Import;
import org.springframework.http.HttpHeaders;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.core.publisher.Mono;
import ru.taska.api.auth.v1.ValidateAccessTokenResponse;
import ru.taska.api.b2b.v1.AdminAccount;
import ru.taska.api.b2b.v1.AdminAccountRequest;
import ru.taska.api.common.v1.UserContext;
import ru.taska.domain.*;
import ru.taska.error.*;
import ru.taska.filter.*;
import ru.taska.mapper.ContextMapper;
import ru.taska.service.TenantManagementClient;
import ru.taska.transport.grpc.GrpcAuthServiceClient;

@WebFluxTest(controllers = GlobalAccountController.class)
@Import({
  GatewayRequestExecutor.class,
  GatewayContextFactory.class,
  RequestIdProvider.class,
  BearerTokenExtractor.class,
  GatewayErrorHandler.class,
  RestErrorMapper.class
})
class GlobalAccountControllerTest {
  @Autowired WebTestClient http;
  @Autowired GatewayErrorHandler errors;
  @MockitoBean TenantManagementClient client;
  @MockitoBean GrpcAuthServiceClient auth;
  @MockitoBean ContextMapper contexts;
  final UUID tenant = UUID.randomUUID(), actor = UUID.randomUUID();
  final String key = UUID.randomUUID().toString();

  String path() {
    return "/api/v1/admin/accounts/" + tenant;
  }

  @BeforeEach
  void setup() {
    org.springframework.test.util.ReflectionTestUtils.setField(errors, "trustedEnabled", true);
    when(auth.validateAccessToken(any(), any(), any()))
        .thenReturn(
            Mono.just(
                ValidateAccessTokenResponse.newBuilder()
                    .setUserContext(UserContext.newBuilder().setUserId(actor.toString()))
                    .build()));
    when(contexts.mapToGatewayUserContext(any()))
        .thenReturn(
            GatewayUserContext.builder()
                .userId(actor.toString())
                .email("fixture@harness.invalid")
                .status(GatewayUserStatus.ACTIVE)
                .globalRole(GlobalRole.USER)
                .build());
  }

  @AfterEach
  void resetErrorProfile() {
    org.springframework.test.util.ReflectionTestUtils.setField(errors, "trustedEnabled", false);
  }

  @Test
  void readAndMutationReturnOnlyTargetMetadataAndForwardTheExpectedVersion() {
    var account =
        AdminAccount.newBuilder()
            .setUserId(tenant.toString())
            .setState(AdminAccount.StateValue.STATE_ACTIVE)
            .setRole(AdminAccount.RoleValue.ROLE_USER)
            .setVersion("7")
            .build();
    when(client.getGlobalAccount(eq(tenant), any())).thenReturn(Mono.just(account));
    http.get()
        .uri(path())
        .header(HttpHeaders.AUTHORIZATION, "Bearer fixture")
        .exchange()
        .expectStatus()
        .isOk()
        .expectHeader()
        .valueEquals(HttpHeaders.CACHE_CONTROL, "private, no-store")
        .expectBody()
        .jsonPath("$.userId")
        .isEqualTo(tenant.toString())
        .jsonPath("$.email")
        .doesNotExist()
        .jsonPath("$.version")
        .isEqualTo("7");
    var blocked =
        account.toBuilder().setState(AdminAccount.StateValue.STATE_BLOCKED).setVersion("8").build();
    when(client.changeGlobalAccount(eq(tenant), any(), any(), any()))
        .thenReturn(Mono.just(blocked));
    http.post()
        .uri(path() + "/actions")
        .header(HttpHeaders.AUTHORIZATION, "Bearer fixture")
        .header("If-Match", "\"7\"")
        .header("Idempotency-Key", key)
        .bodyValue(Map.of("action", "BLOCK", "confirmed", true, "reason", "private audit"))
        .exchange()
        .expectStatus()
        .isOk()
        .expectBody()
        .jsonPath("$.state")
        .isEqualTo("BLOCKED")
        .jsonPath("$.reason")
        .doesNotExist();
    verify(client)
        .changeGlobalAccount(
            eq(tenant),
            argThat(
                p ->
                    p.getConfirmed()
                        && p.getAction() == AdminAccountRequest.ActionValue.ACTION_BLOCK),
            argThat(m -> m.getExpectedVersion().equals("7") && m.getIdempotencyKey().equals(key)),
            any());
  }

  @Test
  void missingVersionMalformedVersionAndMissingConfirmationDoNotReachAuth() {
    var request = Map.of("action", "BLOCK", "confirmed", true, "reason", "case");
    http.post()
        .uri(path() + "/actions")
        .header(HttpHeaders.AUTHORIZATION, "Bearer fixture")
        .header("Idempotency-Key", key)
        .bodyValue(request)
        .exchange()
        .expectStatus()
        .isEqualTo(428);
    for (String invalid : List.of("7", "W/\"7\"", "\"0\"", "\"9223372036854775808\"")) {
      http.post()
          .uri(path() + "/actions")
          .header(HttpHeaders.AUTHORIZATION, "Bearer fixture")
          .header("Idempotency-Key", key)
          .header("If-Match", invalid)
          .bodyValue(request)
          .exchange()
          .expectStatus()
          .isBadRequest();
    }
    http.post()
        .uri(path() + "/actions")
        .header(HttpHeaders.AUTHORIZATION, "Bearer fixture")
        .header("Idempotency-Key", key)
        .header("If-Match", "\"7\"")
        .bodyValue(Map.of("action", "BLOCK", "confirmed", false, "reason", "case"))
        .exchange()
        .expectStatus()
        .isBadRequest();
    verifyNoInteractions(client);
  }

  @Test
  void operatorDeletionRequiresMatchingStrongVersionAndReturnsAcceptedOperation() {
    var body = Map.of("confirmed", true, "reason", "evidence", "expectedAccountVersion", "7");
    http.post()
        .uri(path() + "/deletion")
        .header(HttpHeaders.AUTHORIZATION, "Bearer fixture")
        .header("Idempotency-Key", key)
        .bodyValue(body)
        .exchange()
        .expectStatus()
        .isEqualTo(428);
    http.post()
        .uri(path() + "/deletion")
        .header(HttpHeaders.AUTHORIZATION, "Bearer fixture")
        .header("Idempotency-Key", key)
        .header("If-Match", "\"8\"")
        .bodyValue(body)
        .exchange()
        .expectStatus()
        .isBadRequest();
    org.mockito.Mockito.verifyNoInteractions(client);
    var id = UUID.randomUUID();
    var op =
        ru.taska.api.b2b.v1.Operation.newBuilder()
            .setId(id.toString())
            .setType("DELETE_ACCOUNT")
            .setState(ru.taska.api.b2b.v1.Operation.StateValue.STATE_RUNNING)
            .setCreatedAt("2026-12-01T10:00:00Z")
            .setUpdatedAt("2026-12-01T10:00:00Z")
            .build();
    when(client.adminDeleteAccount(eq(tenant), any(), any(), any())).thenReturn(Mono.just(op));
    http.post()
        .uri(path() + "/deletion")
        .header(HttpHeaders.AUTHORIZATION, "Bearer fixture")
        .header("Idempotency-Key", key)
        .header("If-Match", "\"7\"")
        .bodyValue(body)
        .exchange()
        .expectStatus()
        .isAccepted()
        .expectBody()
        .jsonPath("$.id")
        .isEqualTo(id.toString())
        .jsonPath("$.state")
        .isEqualTo("RUNNING")
        .jsonPath("$.reason")
        .doesNotExist();
  }
}
