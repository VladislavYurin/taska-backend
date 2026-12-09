package ru.taska.controller;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.Empty;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.Status;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.core.publisher.Mono;
import ru.taska.api.auth.v1.ReactorAuthServiceGrpc;
import ru.taska.api.auth.v1.ValidateAccessTokenRequest;
import ru.taska.api.auth.v1.ValidateAccessTokenResponse;
import ru.taska.api.common.v1.AccessTokenKind;
import ru.taska.api.common.v1.GlobalRoleProto;
import ru.taska.api.common.v1.UserContext;
import ru.taska.api.common.v1.UserStatus;
import ru.taska.api.oauth.v1.ConnectedApp;
import ru.taska.api.oauth.v1.ListConnectedAppsRequest;
import ru.taska.api.oauth.v1.ListConnectedAppsResponse;
import ru.taska.api.oauth.v1.ReactorConnectedAppsServiceGrpc;
import ru.taska.api.oauth.v1.RevokeConnectedAppRequest;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class ConnectedAppsWireIntegrationTest {
  static final String OWNER = "00000000-0000-0000-0000-000000000042",
      APP = "00000000-0000-0000-0000-000000000043";
  static final java.util.concurrent.atomic.AtomicReference<String> REVOKED_TENANT = new java.util.concurrent.atomic.AtomicReference<>();
  static final AtomicInteger CALLS = new AtomicInteger();
  static final Server SERVER = start();
  @LocalServerPort int port;

  @DynamicPropertySource
  static void properties(DynamicPropertyRegistry p) {
    p.add("grpc.client.auth-service.host", () -> "localhost");
    p.add("grpc.client.auth-service.port", SERVER::getPort);
  }

  @AfterAll
  static void stop() {
    SERVER.shutdownNow();
  }

  @Test
  void tenantMetadataAndScopedRevocationSurviveRealHttpAndGrpc() {
    http().get().uri("/api/v1/users/me/connected-apps").headers(h -> h.setBearerAuth("jwt"))
        .exchange().expectStatus().isOk().expectBody().jsonPath("$.items[0].tenantId").isEqualTo(OWNER);
    http().delete().uri("/api/v1/users/me/connected-apps/" + APP + "?tenantId=" + OWNER)
        .headers(h -> h.setBearerAuth("jwt")).exchange().expectStatus().isNoContent();
    assertThat(REVOKED_TENANT.get()).isEqualTo(OWNER);
    int before = CALLS.get();
    http().delete().uri("/api/v1/users/me/connected-apps/" + APP + "?tenantId=bad")
        .headers(h -> h.setBearerAuth("jwt")).exchange().expectStatus().isBadRequest();
    for (String query : new String[]{"?tenantId=", "?tenantId=" + OWNER + "&tenantId=" + OWNER})
      http().delete().uri("/api/v1/users/me/connected-apps/" + APP + query)
          .headers(h -> h.setBearerAuth("jwt")).exchange().expectStatus().isBadRequest();
    assertThat(CALLS.get()).isEqualTo(before);
    http().delete().uri("/api/v1/users/me/connected-apps/" + APP)
        .headers(h -> h.setBearerAuth("jwt")).exchange().expectStatus().isNoContent();
    assertThat(REVOKED_TENANT.get()).isNull();
  }

  @Test
  void jwtListAndRevokeUseOwnerSessionAndPreserveOpenScopes() {
    http()
        .get()
        .uri("/api/v1/users/me/connected-apps")
        .headers(h -> h.setBearerAuth("jwt"))
        .exchange()
        .expectStatus()
        .isOk()
        .expectHeader()
        .valueEquals("Cache-Control", "no-store")
        .expectBody()
        .jsonPath("$.available")
        .isEqualTo(true)
        .jsonPath("$.items[0].appId")
        .isEqualTo(APP)
        .jsonPath("$.items[0].scopes[1]")
        .isEqualTo("future")
        .jsonPath("$.items[0].metadataUrl")
        .isEmpty();
    http()
        .delete()
        .uri("/api/v1/users/me/connected-apps/" + APP)
        .headers(h -> h.setBearerAuth("jwt"))
        .exchange()
        .expectStatus()
        .isNoContent();
  }

  @Test
  void withoutTenantDoesNotFallBackToAllScopesWhenAuthServiceIsOlder() {
    int before = CALLS.get();
    String path = "/api/v1/users/me/connected-apps/" + APP + "/without-tenant";
    http().delete().uri(path).headers(h -> h.setBearerAuth("jwt"))
        .exchange().expectStatus().isEqualTo(501);
    for (String token : new String[] {"pat", "delegation"}) {
      http().delete().uri(path).headers(h -> h.setBearerAuth(token))
          .exchange().expectStatus().isForbidden()
          .expectBody().jsonPath("$.details.reason").isEqualTo("SESSION_REQUIRED");
    }
    assertThat(CALLS.get()).isEqualTo(before);
  }

  @Test
  void patAndDelegationCannotListOrRevokeAndUnavailableKeepsRequestId() {
    int before = CALLS.get();
    for (String token : new String[] {"pat", "delegation"}) {
      http()
          .get()
          .uri("/api/v1/users/me/connected-apps")
          .headers(h -> h.setBearerAuth(token))
          .exchange()
          .expectStatus()
          .isForbidden()
          .expectBody()
          .jsonPath("$.details.reason")
          .isEqualTo("SESSION_REQUIRED");
      http()
          .delete()
          .uri("/api/v1/users/me/connected-apps/" + APP)
          .headers(h -> h.setBearerAuth(token))
          .exchange()
          .expectStatus()
          .isForbidden()
          .expectBody()
          .jsonPath("$.details.reason")
          .isEqualTo("SESSION_REQUIRED");
    }
    assertThat(CALLS.get()).isEqualTo(before);
    http()
        .get()
        .uri("/api/v1/users/me/connected-apps")
        .header("X-Request-Id", "apps-unavailable")
        .headers(h -> h.setBearerAuth("outage"))
        .exchange()
        .expectStatus()
        .isEqualTo(503)
        .expectHeader()
        .valueEquals("X-Request-Id", "apps-unavailable")
        .expectBody()
        .jsonPath("$.code")
        .isEqualTo("UNAVAILABLE");
  }

  WebTestClient http() {
    return WebTestClient.bindToServer().baseUrl("http://localhost:" + port).build();
  }

  static Server start() {
    try {
      return ServerBuilder.forPort(0)
          .addService(
              new ReactorAuthServiceGrpc.AuthServiceImplBase() {
                @Override
                public Mono<ValidateAccessTokenResponse> validateAccessToken(
                    Mono<ValidateAccessTokenRequest> input) {
                  return input.map(
                      req ->
                          ValidateAccessTokenResponse.newBuilder()
                              .setUserContext(
                                  UserContext.newBuilder()
                                      .setUserId(OWNER)
                                      .setTokenId(OWNER)
                                      .setStatus(UserStatus.USER_STATUS_ACTIVE)
                                      .setGlobalRole(GlobalRoleProto.GLOBAL_ROLE_USER)
                                      .addScopes("read")
                                      .setTokenKind(
                                          req.getBody().getAccessToken().equals("pat")
                                              ? AccessTokenKind.ACCESS_TOKEN_KIND_PAT
                                              : req.getBody().getAccessToken().equals("delegation")
                                                  ? AccessTokenKind.ACCESS_TOKEN_KIND_DELEGATION
                                                  : AccessTokenKind.ACCESS_TOKEN_KIND_JWT))
                              .build());
                }
              })
          .addService(
              new ReactorConnectedAppsServiceGrpc.ConnectedAppsServiceImplBase() {
                @Override
                public Mono<ListConnectedAppsResponse> listConnectedApps(
                    Mono<ListConnectedAppsRequest> input) {
                  return input.flatMap(
                      req -> {
                        CALLS.incrementAndGet();
                        assertThat(req.getUserId()).isEqualTo(OWNER);
                        if (req.getSessionAccessToken().equals("outage"))
                          return Mono.error(Status.UNAVAILABLE.asRuntimeException());
                        assertThat(req.getSessionAccessToken()).isEqualTo("jwt");
                        var time =
                            com.google.protobuf.Timestamp.newBuilder()
                                .setSeconds(1700000000)
                                .build();
                        return Mono.just(
                            ListConnectedAppsResponse.newBuilder()
                                .setAvailable(true)
                                .addItems(
                                    ConnectedApp.newBuilder()
                                        .setAppId(APP)
                                        .setTenantId(OWNER)
                                        .setName("Fixture")
                                        .setHost("client.example.test")
                                        .addScopes("read")
                                        .addScopes("future")
                                        .setConnectedAt(time)
                                        .setLastUsedAt(time)
                                        .setExpiresAt(time))
                                .build());
                      });
                }

                @Override
                public Mono<Empty> revokeConnectedApp(Mono<RevokeConnectedAppRequest> input) {
                  return input.map(
                      req -> {
                        CALLS.incrementAndGet();
                        assertThat(req.getUserId()).isEqualTo(OWNER);
                        assertThat(req.getSessionAccessToken()).isEqualTo("jwt");
                        assertThat(req.getAppId()).isEqualTo(APP);
                        REVOKED_TENANT.set(req.hasTenantId() ? req.getTenantId() : null);
                        return Empty.getDefaultInstance();
                      });
                }
              })
          .build()
          .start();
    } catch (Exception e) {
      throw new ExceptionInInitializerError(e);
    }
  }
}
