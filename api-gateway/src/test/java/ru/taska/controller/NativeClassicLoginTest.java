package ru.taska.controller;

import static org.mockito.Mockito.verifyNoInteractions;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webflux.test.autoconfigure.WebFluxTest;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.test.web.reactive.server.WebTestClient;
import ru.taska.error.*;
import ru.taska.filter.*;
import ru.taska.mapper.ContextMapper;
import ru.taska.service.UserService;
import ru.taska.transport.grpc.GrpcAuthServiceClient;

@WebFluxTest(controllers = AuthController.class, properties = "taska.rpc.context.enabled=true")
@Import({
  ru.taska.security.SignupClientAddress.class,
  GatewayRequestExecutor.class,
  GatewayContextFactory.class,
  RequestIdProvider.class,
  BearerTokenExtractor.class,
  GatewayErrorHandler.class,
  RestErrorMapper.class
})
class NativeClassicLoginTest {
  @Autowired WebTestClient http;
  @Autowired GatewayContextFactory contexts;
  @MockitoBean GrpcAuthServiceClient auth;
  @MockitoBean UserService users;
  @MockitoBean ContextMapper mapper;

  @BeforeEach
  void node() {
    ReflectionTestUtils.setField(contexts, "nodeId", "owned");
  }

  @Test
  void refusesLegacySessionEndpointsBeforeCheckingCredentialsOrConsumingRefresh() {
    for (String action : java.util.List.of("login", "refresh")) {
      http.post()
          .uri("/api/v1/auth/" + action)
          .contentType(MediaType.APPLICATION_JSON)
          .bodyValue(
              action.equals("login")
                  ? java.util.Map.of("email", "owner@example.invalid", "password", "owned")
                  : java.util.Map.of("refreshToken", "owned"))
          .exchange()
          .expectStatus()
          .isForbidden()
          .expectHeader()
          .exists("X-Request-Id")
          .expectHeader()
          .contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON)
          .expectBody()
          .jsonPath("$.code")
          .isEqualTo("SESSION_REQUIRED")
          .jsonPath("$.status")
          .isEqualTo(403)
          .jsonPath("$.accessToken")
          .doesNotExist()
          .jsonPath("$.refreshToken")
          .doesNotExist();
    }
    verifyNoInteractions(auth, users);
  }
}
