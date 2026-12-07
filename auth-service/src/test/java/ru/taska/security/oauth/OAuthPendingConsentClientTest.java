package ru.taska.security.oauth;

import static org.junit.jupiter.api.Assertions.*;

import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.*;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import tools.jackson.databind.json.JsonMapper;

class OAuthPendingConsentClientTest {
  static final UUID ACTOR = UUID.randomUUID();
  static final String STATE = "pending~A_1.b=", CLIENT = "https://client.example.test/client.json";
  static final String SECRET = "fixture-introspection-service-secret-32";
  final JsonMapper json = JsonMapper.builder().build();
  final AtomicReference<Map<String, Object>> response = new AtomicReference<>();
  final AtomicReference<String> body = new AtomicReference<>();
  final AtomicInteger status = new AtomicInteger(200), calls = new AtomicInteger();
  HttpServer server;
  OAuthIntrospectionClient client;

  @BeforeEach
  void prepare() throws Exception {
    response.set(
        new LinkedHashMap<>(
            Map.of(
                "active",
                true,
                "iss",
                "https://auth.example.test",
                "user_id",
                ACTOR.toString(),
                "client_id",
                CLIENT,
                "scopes",
                List.of("read", "write"),
                "expires_at",
                Instant.now().plusSeconds(120).getEpochSecond())));
    server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext(
        "/internal/authorizations/resolve",
        request -> {
          calls.incrementAndGet();
          String basic =
              "Basic "
                  + Base64.getEncoder()
                      .encodeToString(("auth-service:" + SECRET).getBytes(StandardCharsets.UTF_8));
          assertEquals(basic, request.getRequestHeaders().getFirst("Authorization"));
          body.set(new String(request.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
          byte[] bytes = json.writeValueAsBytes(response.get());
          request.getResponseHeaders().set("Content-Type", "application/json");
          request.sendResponseHeaders(status.get(), bytes.length);
          request.getResponseBody().write(bytes);
          request.close();
        });
    server.start();
    String base = "http://127.0.0.1:" + server.getAddress().getPort();
    client =
        new OAuthIntrospectionClient(
            new OAuthBridgeProperties(
                true,
                URI.create("https://auth.example.test"),
                URI.create("https://mcp.example.test/mcp"),
                URI.create(base + "/introspect"),
                URI.create(base + "/parent"),
                "auth-service",
                SECRET,
                "fixture-identity-service-credential-32",
                "fixture-mcp-exchange-credential-32",
                "fixture-delegation-signing-credential-32"));
  }

  @AfterEach
  void cleanup() {
    server.stop(0);
  }

  void denied(DomainStatus expected, String code) {
    var error =
        assertThrows(
            DomainException.class,
            () -> client.resolveConsent(STATE, ACTOR).block(Duration.ofSeconds(5)));
    assertEquals(expected, error.getStatus());
    assertEquals(code, error.getDetails().get("code"));
  }

  @Test
  void derivesFactsThroughAuthenticatedDigestLookupAndDetectsAccountMismatch() throws Exception {
    var pending = client.resolveConsent(STATE, ACTOR).block(Duration.ofSeconds(5));
    assertEquals(CLIENT, pending.clientId());
    assertEquals(List.of("read", "write"), pending.scopes());
    assertFalse(body.get().contains(STATE));
    var request = json.readTree(body.get());
    assertEquals(1, request.size());
    assertEquals(
        java.util.HexFormat.of()
            .formatHex(
                java.security.MessageDigest.getInstance("SHA-256")
                    .digest(STATE.getBytes(StandardCharsets.UTF_8))),
        request.path("state_sha256").asText());
    response.get().put("user_id", UUID.randomUUID().toString());
    denied(DomainStatus.PERMISSION_DENIED, "ACCOUNT_MISMATCH");
  }

  @Test
  void unavailableMalformedAndExpiredFactsFailClosed() {
    status.set(503);
    denied(DomainStatus.UNAVAILABLE, "DEPENDENCY_UNAVAILABLE");
    status.set(200);
    response.get().put("scopes", List.of("write"));
    denied(DomainStatus.UNAVAILABLE, "DEPENDENCY_UNAVAILABLE");
    response.set(Map.of("active", false));
    denied(DomainStatus.ABORTED, "INVALID_STATE");
  }

  @Test
  void invalidBrowserStateDoesNotContactTheServer() {
    for (String value : List.of("", "bad+state", "x".repeat(257))) {
      var error =
          assertThrows(DomainException.class, () -> client.resolveConsent(value, ACTOR).block());
      assertEquals(DomainStatus.INVALID_ARGUMENT, error.getStatus());
    }
    assertEquals(0, calls.get());
  }
}
