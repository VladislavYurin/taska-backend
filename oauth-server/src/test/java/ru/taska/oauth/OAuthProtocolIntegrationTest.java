package ru.taska.oauth;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.authentication;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.csrf;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.httpBasic;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.options;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.forwardedUrl;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.redirectedUrl;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.redirectedUrlPattern;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.mock.web.MockHttpSession;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.oauth2.server.authorization.OAuth2Authorization;
import org.springframework.security.oauth2.server.authorization.OAuth2AuthorizationCode;
import org.springframework.security.oauth2.server.authorization.OAuth2TokenType;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.web.util.UriComponentsBuilder;
import org.testcontainers.containers.PostgreSQLContainer;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

@SpringBootTest
@AutoConfigureMockMvc
@TestMethodOrder(MethodOrderer.MethodName.class)
class OAuthProtocolIntegrationTest {
  static final PostgreSQLContainer<?> DB = new PostgreSQLContainer<>("postgres:16-alpine");

  static {
    DB.start();
  }

  static final String ISSUER = "https://auth.example.test",
      RESOURCE = "https://mcp.example.test/mcp";
  static final String CLIENT = "https://clients.example.test/client.json",
      REDIRECT = "https://client.example.test/callback";
  static final String ACTOR = "d05c5390-7ad0-4acb-b614-307d849f974c",
      SECRET = "fixture-introspection-secret-at-least-32";
  static final String VERIFIER = "A".repeat(43);

  @DynamicPropertySource
  static void properties(DynamicPropertyRegistry p) {
    p.add("spring.datasource.url", DB::getJdbcUrl);
    p.add("spring.datasource.username", DB::getUsername);
    p.add("spring.datasource.password", DB::getPassword);
    p.add("taska.oauth.issuer", () -> ISSUER);
    p.add("taska.oauth.resource", () -> RESOURCE);
    p.add("taska.oauth.metadata-hosts", () -> "clients.example.test");
    p.add("taska.oauth.redirect-uris", () -> REDIRECT);
    p.add("taska.oauth.introspection-client-id", () -> "auth-service");
    p.add("taska.oauth.introspection-secret", () -> SECRET);
    p.add("taska.oauth.auth.service-credential", () -> "fixture-identity-service-credential-32");
    p.add("taska.oauth.dcr-enabled", () -> "true");
  }

  @MockitoBean TaskaIdentityClient identity;
  @MockitoBean CimdDocumentFetcher fetcher;
  @Autowired MockMvc mvc;
  @Autowired OAuthClients clients;
  @Autowired OAuthGrantStore grants;
  @Autowired JdbcTemplate jdbc;
  final JsonMapper mapper = JsonMapper.builder().build();

  @BeforeEach
  void prepare() {
    jdbc.update("DELETE FROM oauth_refresh_history");
    jdbc.update("DELETE FROM oauth2_authorization");
    jdbc.update("DELETE FROM oauth2_authorization_consent");
    when(fetcher.fetch(any()))
        .thenReturn(
            new CimdDocumentFetcher.Document(
                ("{\"client_id\":\""
                        + CLIENT
                        + "\",\"client_name\":\"Test connector\",\"redirect_uris\":[\""
                        + REDIRECT
                        + "\"],\"grant_types\":[\"authorization_code\",\"refresh_token\"]}")
                    .getBytes(StandardCharsets.UTF_8),
                Duration.ofMinutes(5)));
    assertThat(clients.findByClientId(CLIENT)).isNotNull();
    when(identity.validate(any())).thenReturn(ru.taska.api.common.v1.UserContext.newBuilder()
        .setUserId(ACTOR).setEmail("actor@example.invalid").setDisplayName("Actor").setStatus(ru.taska.api.common.v1.UserStatus.USER_STATUS_ACTIVE).build());
  }

  @Test
  void metadataHasFixedIssuerCimdAndS256() throws Exception {
    mvc.perform(get("/.well-known/oauth-authorization-server").header("Host", "evil.example"))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.issuer").value(ISSUER))
        .andExpect(jsonPath("$.client_id_metadata_document_supported").value(true))
        .andExpect(jsonPath("$.authorization_response_iss_parameter_supported").value(true))
        .andExpect(jsonPath("$.token_endpoint_auth_methods_supported")
            .value(org.hamcrest.Matchers.hasItem("none")))
        .andExpect(jsonPath("$.token_endpoint_auth_methods_supported")
            .value(org.hamcrest.Matchers.hasItem("client_secret_basic")))
        .andExpect(jsonPath("$.code_challenge_methods_supported[0]").value("S256"));
  }

  @Test
  void pkceConsentCsrfCodeExchangeIntrospectionAndRevoke() throws Exception {
    String code = authorize();
    var issued = token(code, VERIFIER, RESOURCE, 200);
    assertThat(issued.path("access_token").asText()).matches("tsk_oat_[A-Za-z0-9_-]{43}");
    assertThat(issued.path("refresh_token").asText()).matches("tsk_ort_[A-Za-z0-9_-]{43}");
    var access = introspect(issued.path("access_token").asText());
    assertThat(access.path("active").asBoolean()).isTrue();
    assertThat(access.path("sub").asText()).isEqualTo(ACTOR);
    assertThat(access.path("aud").get(0).asText()).isEqualTo(RESOURCE);
    assertThat(access.path("grant_id").asText()).isNotBlank();
    var parent =
        mapper.readTree(
            mvc.perform(
                    post("/internal/grants/validate")
                        .with(httpBasic("auth-service", SECRET))
                        .contentType("application/json")
                        .content(
                            mapper.writeValueAsString(
                                Map.of(
                                    "grant_id",
                                    access.path("grant_id").asText(),
                                    "token_id",
                                    access.path("jti").asText()))))
                .andExpect(status().isOk())
                .andReturn()
                .getResponse()
                .getContentAsString());
    assertThat(parent.path("active").asBoolean()).isTrue();
    mvc.perform(
            delete("/oauth/grants/" + access.path("grant_id").asText())
                .with(authentication(actor()))
                .with(csrf()))
        .andExpect(status().isNoContent());
    assertThat(introspect(issued.path("access_token").asText()).path("active").asBoolean())
        .isFalse();
  }

  @Test
  void invalidVerifierWrongResourceAndMissingResourceCannotExchange() throws Exception {
    String code = authorize();
    token(code, VERIFIER, "https://other.example/mcp", 400);
    mvc.perform(
            post("/oauth2/token")
                .param("grant_type", "authorization_code")
                .param("client_id", CLIENT)
                .param("code", code)
                .param("redirect_uri", REDIRECT)
                .param("code_verifier", VERIFIER))
        .andExpect(status().isBadRequest());
    token(code, "B".repeat(43), RESOURCE, 400);
  }

  @Test
  void noPlainPkceNoForeignRedirectNoMissingRead() throws Exception {
    for (var values :
        List.of(
            new String[] {"plain", REDIRECT, "read", RESOURCE},
            new String[] {"S256", "https://evil.example/callback", "read", RESOURCE},
            new String[] {"S256", REDIRECT, "write", RESOURCE},
            new String[] {"S256", REDIRECT, "read", "https://other.example/mcp"})) {
      var response =
          mvc.perform(
                  get("/oauth2/authorize")
                      .with(authentication(actor()))
                      .queryParam("response_type", "code")
                      .queryParam("client_id", CLIENT)
                      .queryParam("redirect_uri", values[1])
                      .queryParam("scope", values[2])
                      .queryParam("state", "client-state")
                      .queryParam("resource", values[3])
                      .queryParam("code_challenge", challenge())
                      .queryParam("code_challenge_method", values[0]))
              .andReturn()
              .getResponse();
      assertThat(response.getStatus()).isIn(302, 400);
      if (response.getStatus() == 302)
        assertThat(response.getRedirectedUrl())
            .contains("error=")
            .doesNotContain("code=")
            .startsWith(REDIRECT);
    }
    assertThat(jdbc.queryForObject("SELECT count(*) FROM oauth2_authorization", Integer.class))
        .isZero();
  }

  @Test
  void rotatingRefreshReuseRevokesFamilyIncludingNewToken() throws Exception {
    var original = token(authorize(), VERIFIER, RESOURCE, 200);
    String refresh = original.path("refresh_token").asText();
    var next = refresh(refresh, 200);
    assertThat(next.path("refresh_token").asText()).isNotEqualTo(refresh);
    refresh(refresh, 400);
    assertThat(introspect(next.path("access_token").asText()).path("active").asBoolean()).isFalse();
    refresh(next.path("refresh_token").asText(), 400);
  }

  @Test
  void concurrentCodeRedemptionHasOneWinnerAndReplayRevokesIssuedFamily() throws Exception {
    String code = authorize();
    try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
      var ready = new CountDownLatch(4);
      var start = new CountDownLatch(1);
      Callable<org.springframework.mock.web.MockHttpServletResponse> call =
          () -> {
            ready.countDown();
            start.await();
            return mvc.perform(
                    post("/oauth2/token")
                        .param("grant_type", "authorization_code")
                        .param("client_id", CLIENT)
                        .param("code", code)
                        .param("redirect_uri", REDIRECT)
                        .param("code_verifier", VERIFIER)
                        .param("resource", RESOURCE))
                .andReturn()
                .getResponse();
          };
      var futures = new ArrayList<Future<org.springframework.mock.web.MockHttpServletResponse>>();
      for (int i = 0; i < 4; i++) futures.add(executor.submit(call));
      assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
      start.countDown();
      var responses = new ArrayList<org.springframework.mock.web.MockHttpServletResponse>();
      for (var future : futures) responses.add(future.get(15, TimeUnit.SECONDS));
      assertThat(responses.stream().map(r -> r.getStatus()).toList())
          .containsExactlyInAnyOrder(200, 400, 400, 400);
      var issued =
          mapper.readTree(
              responses.stream()
                  .filter(r -> r.getStatus() == 200)
                  .findFirst()
                  .orElseThrow()
                  .getContentAsString());
      assertThat(introspect(issued.path("access_token").asText()).path("active").asBoolean())
          .isFalse();
      refresh(issued.path("refresh_token").asText(), 400);
    }
    assertThat(jdbc.queryForObject("SELECT count(*) FROM oauth2_authorization", Integer.class))
        .isZero();
  }

  @Test
  void concurrentRefreshOneWinnerThenReplayRevokesFamily() throws Exception {
    String refresh = token(authorize(), VERIFIER, RESOURCE, 200).path("refresh_token").asText();
    try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
      var start = new CountDownLatch(1);
      Callable<Integer> call =
          () -> {
            start.await();
            return mvc.perform(
                    post("/oauth2/token")
                        .param("grant_type", "refresh_token")
                        .param("client_id", CLIENT)
                        .param("refresh_token", refresh)
                        .param("resource", RESOURCE))
                .andReturn()
                .getResponse()
                .getStatus();
          };
      var first = executor.submit(call);
      var second = executor.submit(call);
      start.countDown();
      assertThat(List.of(first.get(), second.get())).containsExactlyInAnyOrder(200, 400);
    }
    assertThat(jdbc.queryForObject("SELECT count(*) FROM oauth2_authorization", Integer.class))
        .isZero();
  }

  @Test
  void serviceCredentialsAndGrantOwnershipFailClosed() throws Exception {
    var issued = token(authorize(), VERIFIER, RESOURCE, 200);
    var access = introspect(issued.path("access_token").asText());
    mvc.perform(post("/internal/grants/validate").contentType("application/json").content("{}"))
        .andExpect(status().isUnauthorized());
    mvc.perform(
            post("/internal/grants/validate")
                .with(httpBasic("auth-service", "wrong"))
                .contentType("application/json")
                .content("{}"))
        .andExpect(status().isUnauthorized());
    mvc.perform(
            delete("/oauth/grants/" + access.path("grant_id").asText())
                .with(
                    authentication(
                        UsernamePasswordAuthenticationToken.authenticated(
                            UUID.randomUUID().toString(),
                            null,
                            List.of(new SimpleGrantedAuthority("USER")))))
                .with(csrf()))
        .andExpect(status().isNotFound());
    mvc.perform(
            delete("/oauth/grants/" + access.path("grant_id").asText())
                .with(authentication(actor())))
        .andExpect(status().isForbidden());
    assertThat(introspect(issued.path("access_token").asText()).path("active").asBoolean())
        .isTrue();
  }

  @Test
  void registrationRejectsUnapprovedRedirectCredentialsAndOversizedJson() throws Exception {
    for (String invalid :
        List.of(
            "{\"client_name\":\"Bad\",\"redirect_uris\":[\"https://evil.example/callback\"]}",
            "{\"client_name\":\"Bad\",\"redirect_uris\":[\""
                + REDIRECT
                + "\"],\"client_secret\":\"attacker\"}"))
      mvc.perform(post("/oauth/register").contentType("application/json").content(invalid))
          .andExpect(status().isBadRequest());
    mvc.perform(post("/oauth/register").contentType("application/json").content("x".repeat(65537)))
        .andExpect(status().isPayloadTooLarge());
    String foreign = "https://evil.example/client.json";
    assertThat(clients.findByClientId(foreign)).isNull();
    verify(fetcher, never()).fetch(URI.create(foreign));
  }

  @Test
  void refreshAbsoluteFamilyExpiryDoesNotExtendAndExpiredFamilyRejects() throws Exception {
    var original = token(authorize(), VERIFIER, RESOURCE, 200);
    var expires =
        jdbc.queryForObject(
            "SELECT family_expires_at FROM oauth_refresh_history WHERE token_hash=?",
            java.sql.Timestamp.class,
            OAuthGrantStore.hash(original.path("refresh_token").asText()));
    var next = refresh(original.path("refresh_token").asText(), 200);
    assertThat(
            jdbc.queryForObject(
                "SELECT family_expires_at FROM oauth_refresh_history WHERE token_hash=?",
                java.sql.Timestamp.class,
                OAuthGrantStore.hash(next.path("refresh_token").asText())))
        .isEqualTo(expires);
    jdbc.update("UPDATE oauth_refresh_history SET family_expires_at=now()-interval '1 second'");
    refresh(next.path("refresh_token").asText(), 400);
    assertThat(introspect(next.path("access_token").asText()).path("active").asBoolean()).isFalse();
  }

  @Test
  void downscopedRefreshStillRotatesOriginalOfflineFamily() throws Exception {
    var original = token(authorize(), VERIFIER, RESOURCE, 200);
    var next =
        mapper.readTree(
            mvc.perform(
                    post("/oauth2/token")
                        .param("grant_type", "refresh_token")
                        .param("client_id", CLIENT)
                        .param("refresh_token", original.path("refresh_token").asText())
                        .param("resource", RESOURCE)
                        .param("scope", "read"))
                .andExpect(status().isOk())
                .andReturn()
                .getResponse()
                .getContentAsString());
    assertThat(next.path("refresh_token").asText()).matches("tsk_ort_[A-Za-z0-9_-]{43}");
    assertThat(introspect(next.path("access_token").asText()).path("scope").asText())
        .isEqualTo("read");
  }

  @Test
  void anotherClientCannotRevokeRefreshFamilyByReplayingItsToken() throws Exception {
    var original = token(authorize(), VERIFIER, RESOURCE, 200);
    var next = refresh(original.path("refresh_token").asText(), 200);
    var other =
        clients.registerDcr(
            mapper.readTree(
                "{\"client_name\":\"Other client\",\"redirect_uris\":[\""
                    + REDIRECT
                    + "\"],\"grant_types\":[\"authorization_code\",\"refresh_token\"]}"));
    mvc.perform(
            post("/oauth2/token")
                .param("grant_type", "refresh_token")
                .param("client_id", other.getClientId())
                .param("refresh_token", original.path("refresh_token").asText())
                .param("resource", RESOURCE))
        .andExpect(status().isBadRequest());
    assertThat(introspect(next.path("access_token").asText()).path("active").asBoolean()).isTrue();
  }

  @Test
  void browserProtocolCorsDoesNotExposeAuthenticatedConsentOrGrantApi() throws Exception {
    mvc.perform(
            get("/.well-known/oauth-authorization-server")
                .header("Origin", "http://localhost:6274"))
        .andExpect(status().isOk())
        .andExpect(header().string("Access-Control-Allow-Origin", "*"));
    mvc.perform(
            options("/oauth2/token")
                .header("Origin", "http://localhost:6274")
                .header("Access-Control-Request-Method", "POST")
                .header("Access-Control-Request-Headers", "content-type"))
        .andExpect(status().isOk())
        .andExpect(header().string("Access-Control-Allow-Origin", "*"))
        .andExpect(header().doesNotExist("Access-Control-Allow-Credentials"));
    mvc.perform(
            get("/oauth/grants")
                .with(authentication(actor()))
                .header("Origin", "https://evil.example"))
        .andExpect(header().doesNotExist("Access-Control-Allow-Origin"));
    mvc.perform(
            options("/internal/grants/validate")
                .header("Origin", "https://evil.example")
                .header("Access-Control-Request-Method", "POST"))
        .andExpect(header().doesNotExist("Access-Control-Allow-Origin"));
  }

  @Test
  void standardRevocationRemovesWholeFamilyAndChecksClientOwnership() throws Exception {
    var issued = token(authorize(), VERIFIER, RESOURCE, 200);
    var other =
        clients.registerDcr(
            mapper.readTree(
                "{\"client_name\":\"Other revoker\",\"redirect_uris\":[\"" + REDIRECT + "\"]}"));
    mvc.perform(
            post("/oauth2/revoke")
                .param("client_id", other.getClientId())
                .param("token", issued.path("access_token").asText()))
        .andExpect(status().isBadRequest());
    assertThat(introspect(issued.path("access_token").asText()).path("active").asBoolean())
        .isTrue();
    mvc.perform(
            post("/oauth2/revoke")
                .param("client_id", CLIENT)
                .param("token", issued.path("access_token").asText()))
        .andExpect(status().isOk());
    assertThat(introspect(issued.path("access_token").asText()).path("active").asBoolean())
        .isFalse();
    refresh(issued.path("refresh_token").asText(), 400);
    assertThat(jdbc.queryForObject("SELECT count(*) FROM oauth2_authorization", Integer.class))
        .isZero();
  }

  @Test
  void codeOnlyPublicClientCanRevokeItsAccessToken() throws Exception {
    var client =
        clients.registerDcr(
            mapper.readTree(
                "{\"client_name\":\"Online client\",\"redirect_uris\":[\"" + REDIRECT + "\"]}"));
    String code = authorize(client.getClientId(), "read");
    var issued =
        mapper.readTree(
            mvc.perform(
                    post("/oauth2/token")
                        .param("grant_type", "authorization_code")
                        .param("client_id", client.getClientId())
                        .param("code", code)
                        .param("redirect_uri", REDIRECT)
                        .param("code_verifier", VERIFIER)
                        .param("resource", RESOURCE))
                .andExpect(status().isOk())
                .andReturn()
                .getResponse()
                .getContentAsString());
    assertThat(issued.has("refresh_token")).isFalse();
    mvc.perform(
            post("/oauth2/revoke")
                .param("client_id", client.getClientId())
                .param("token", issued.path("access_token").asText()))
        .andExpect(status().isOk());
    assertThat(introspect(issued.path("access_token").asText()).path("active").asBoolean())
        .isFalse();
  }

  @Test
  void connectedGrantsOmitAnExpiredCodeOnlyAuthorization() throws Exception {
    var issued = token(authorize(CLIENT, "read"), VERIFIER, RESOURCE, 200);
    assertThat(issued.has("refresh_token")).isFalse();
    String id =
        grants
            .findByToken(issued.path("access_token").asText(), OAuth2TokenType.ACCESS_TOKEN)
            .getId();
    mvc.perform(get("/oauth/grants").with(authentication(actor())))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$[0].grant_id").value(id));
    jdbc.update(
        "UPDATE oauth2_authorization SET access_token_issued_at=now()-interval '20 minutes',"
            + " access_token_expires_at=now()-interval '1 second' WHERE id=?",
        id);
    mvc.perform(get("/oauth/grants").with(authentication(actor())))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$").isEmpty());
  }

  @Test
  void connectedGrantsKeepActiveOfflineRefreshButOmitFullyExpiredOrInvalidatedTokens()
      throws Exception {
    var issued = token(authorize(), VERIFIER, RESOURCE, 200);
    String id =
        grants
            .findByToken(issued.path("access_token").asText(), OAuth2TokenType.ACCESS_TOKEN)
            .getId();
    jdbc.update(
        "UPDATE oauth2_authorization SET access_token_issued_at=now()-interval '20 minutes',"
            + " access_token_expires_at=now()-interval '1 second' WHERE id=?",
        id);
    mvc.perform(get("/oauth/grants").with(authentication(actor())))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$[0].grant_id").value(id));
    jdbc.update(
        "UPDATE oauth2_authorization SET refresh_token_issued_at=now()-interval '2 hours',"
            + " refresh_token_expires_at=now()-interval '1 second' WHERE id=?",
        id);
    mvc.perform(get("/oauth/grants").with(authentication(actor())))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$").isEmpty());
    jdbc.update(
        "UPDATE oauth2_authorization SET refresh_token_expires_at=now()+interval '1 hour' WHERE"
            + " id=?",
        id);
    mvc.perform(get("/oauth/grants").with(authentication(actor())))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$[0].grant_id").value(id));
    var authorization = grants.findById(id);
    grants.save(
        OAuth2Authorization.from(authorization)
            .invalidate(authorization.getRefreshToken().getToken())
            .build());
    mvc.perform(get("/oauth/grants").with(authentication(actor())))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$").isEmpty());
  }

  @Test
  void connectedClientsRejectEmptyAndHostlessRedirects() {
    for (String redirects : List.of("[]", "[\"com.example.app:/cb\"]", "[\"/relative\"]")) {
      var metadata =
          mapper.readTree(
              "{\"client_name\":\"Invalid fixture\",\"redirect_uris\":" + redirects + "}");
      assertThatThrownBy(() -> clients.registerDcr(metadata))
          .isInstanceOf(
              org.springframework.security.oauth2.core.OAuth2AuthenticationException.class);
    }
  }

  @Test
  void connectedAppsAggregateStepUpAndRevokeAllOwnedGrants() throws Exception {
    var first = token(authorize(CLIENT, "read"), VERIFIER, RESOURCE, 200);
    var second = token(authorize(), VERIFIER, RESOURCE, 200);
    String appId = clients.findByClientId(CLIENT).getId();
    String foreign = UUID.randomUUID().toString();
    jdbc.update(
        "INSERT INTO oauth2_authorization(id,"
            + " registered_client_id,principal_name,authorization_grant_type,access_token_value,access_token_expires_at,access_token_issued_at,authorization_code_issued_at,authorized_scopes)"
            + " VALUES (?,?,?,'authorization_code','foreign',now()+interval '1"
            + " hour',now(),now(),'read')",
        foreign,
        appId,
        UUID.randomUUID().toString());
    mvc.perform(get("/internal/users/" + ACTOR + "/apps")).andExpect(status().isUnauthorized());
    mvc.perform(get("/internal/users/" + ACTOR + "/apps").with(httpBasic("auth-service", "wrong")))
        .andExpect(status().isUnauthorized());
    mvc.perform(get("/internal/users/" + ACTOR + "/apps").with(httpBasic("auth-service", SECRET)))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.length()").value(1))
        .andExpect(jsonPath("$[0].appId").value(appId))
        .andExpect(jsonPath("$[0].host").value("client.example.test"))
        .andExpect(jsonPath("$[0].metadataUrl").value(CLIENT))
        .andExpect(jsonPath("$[0].scopes[0]").value("offline_access"))
        .andExpect(jsonPath("$[0].scopes[1]").value("read"))
        .andExpect(jsonPath("$[0].scopes[2]").value("write"))
        .andExpect(jsonPath("$[0].connectedAt").isNotEmpty())
        .andExpect(jsonPath("$[0].lastUsedAt").isNotEmpty())
        .andExpect(jsonPath("$[0].expiresAt").isNotEmpty());
    assertThat(introspect(first.path("access_token").asText()).path("active").asBoolean()).isTrue();
    for (int i = 0; i < 2; i++)
      mvc.perform(
              delete("/internal/users/" + ACTOR + "/apps/" + appId)
                  .with(httpBasic("auth-service", SECRET)))
          .andExpect(status().isNoContent());
    assertThat(introspect(first.path("access_token").asText()).path("active").asBoolean())
        .isFalse();
    assertThat(introspect(second.path("access_token").asText()).path("active").asBoolean())
        .isFalse();
    refresh(second.path("refresh_token").asText(), 400);
    assertThat(
            jdbc.queryForObject(
                "SELECT count(*) FROM oauth2_authorization WHERE id=?", Integer.class, foreign))
        .isEqualTo(1);
    assertThat(
            jdbc.queryForObject(
                "SELECT count(*) FROM oauth2_authorization_consent WHERE principal_name=? AND"
                    + " registered_client_id=?",
                Integer.class,
                ACTOR,
                appId))
        .isZero();
    mvc.perform(get("/internal/users/" + ACTOR + "/apps").with(httpBasic("auth-service", SECRET)))
        .andExpect(status().isOk())
        .andExpect(content().json("[]"));
  }

  @Test
  void connectedAppsOrderingTimesAndDcrMetadataAreStable() throws Exception {
    var metadata =
        mapper.readTree(
            "{\"client_name\":\"DCR fixture\",\"redirect_uris\":[\""
                + REDIRECT
                + "\"],\"grant_types\":[\"authorization_code\",\"refresh_token\"]}");
    var dcr = clients.registerDcr(metadata);
    String appId = dcr.getId();
    String[] ids = {clients.findByClientId(CLIENT).getId(), appId};
    for (String id : ids)
      jdbc.update(
          "INSERT INTO"
              + " oauth2_authorization(id,registered_client_id,principal_name,authorization_grant_type,authorized_scopes,access_token_value,authorization_code_issued_at,access_token_issued_at,access_token_expires_at)"
              + " VALUES (?,?,?,'authorization_code','read,future_scope',?,"
              + " '2026-01-01T00:00:00Z','2026-01-01T01:00:00Z',now()+interval '1 hour')",
          UUID.randomUUID().toString(),
          id,
          ACTOR,
          UUID.randomUUID().toString());
    var body =
        mapper.readTree(
            mvc.perform(
                    get("/internal/users/" + ACTOR + "/apps")
                        .with(httpBasic("auth-service", SECRET)))
                .andExpect(status().isOk())
                .andReturn()
                .getResponse()
                .getContentAsString());
    assertThat(body.size()).isEqualTo(2);
    assertThat(body.get(0).path("appId").asText())
        .isEqualTo(Arrays.stream(ids).max(String::compareTo).orElseThrow());
    for (var app : body) {
      assertThat(app.path("connectedAt").asText()).isEqualTo("2026-01-01T00:00:00Z");
      assertThat(app.path("lastUsedAt").asText()).isEqualTo("2026-01-01T01:00:00Z");
      assertThat(app.path("scopes").get(0).asText()).isEqualTo("future_scope");
      if (app.path("appId").asText().equals(appId))
        assertThat(app.path("metadataUrl").isNull()).isTrue();
    }
    jdbc.update(
        "UPDATE oauth2_authorization SET access_token_expires_at=now()-interval '1 second' WHERE"
            + " principal_name=?",
        ACTOR);
    mvc.perform(get("/internal/users/" + ACTOR + "/apps").with(httpBasic("auth-service", SECRET)))
        .andExpect(status().isOk())
        .andExpect(content().json("[]"));
  }

  @Test
  void loginContextRawCsrfAndCanonicalSavedRequest() throws Exception {
    mvc.perform(get("/assets/product-name.js")).andExpect(status().isOk())
        .andExpect(header().string("Cache-Control", "no-store"))
        .andExpect(content().string(org.hamcrest.Matchers.containsString("window.productBrandName = \"Ladzu\";")));
    mvc.perform(get("/assets/product-brand.js")).andExpect(status().isOk());
    var user = ru.taska.api.common.v1.UserContext.newBuilder().setUserId(ACTOR).setEmail("actor@example.invalid")
        .setDisplayName("Actor").setStatus(ru.taska.api.common.v1.UserStatus.USER_STATUS_ACTIVE).build();
    when(identity.authenticate(any(), any())).thenReturn(user);
    mvc.perform(get("/login")).andExpect(status().isOk()).andExpect(forwardedUrl("/login.html"))
        .andExpect(header().string("X-Frame-Options", "DENY"));
    mvc.perform(get("/assets/oauth.css")).andExpect(status().isOk())
        .andExpect(header().string("Content-Security-Policy", org.hamcrest.Matchers.containsString("form-action 'self' https://client.example.test")));
    var direct = mvc.perform(get("/login/context").accept("application/json")).andExpect(status().isOk())
        .andExpect(jsonPath("$.pending_request").value(false)).andReturn();
    var directSession = (MockHttpSession) direct.getRequest().getSession(false);
    var directJson = mapper.readTree(direct.getResponse().getContentAsString());
    mvc.perform(post("/login").session(directSession).param("username", "actor@example.invalid").param("password", "secret")
        .param(directJson.path("csrf_parameter").asText(), directJson.path("csrf_token").asText()))
        .andExpect(status().is3xxRedirection()).andExpect(redirectedUrl(ISSUER + "/login?done"));
    var session = new MockHttpSession();
    mvc.perform(get("/oauth2/authorize").session(session).header("Host", "attacker.example")
        .queryParam("response_type", "code").queryParam("client_id", CLIENT).queryParam("redirect_uri", REDIRECT)
        .queryParam("scope", "read").queryParam("state", "client-state").queryParam("resource", RESOURCE)
        .queryParam("code_challenge", challenge()).queryParam("code_challenge_method", "S256").accept("text/html"))
        .andExpect(status().is3xxRedirection()).andExpect(redirectedUrl(ISSUER + "/login"));
    var context = mvc.perform(get("/login/context").session(session)).andExpect(status().isOk())
        .andExpect(jsonPath("$.pending_request").value(true)).andReturn();
    var json = mapper.readTree(context.getResponse().getContentAsString());
    String previousSession = session.getId();
    var success = mvc.perform(post("/login").session(session).param("username", "actor@example.invalid").param("password", "secret")
        .param(json.path("csrf_parameter").asText(), json.path("csrf_token").asText()))
        .andExpect(status().is3xxRedirection()).andReturn().getResponse().getRedirectedUrl();
    assertThat(success).startsWith(ISSUER + "/oauth2/authorize?").doesNotContain("attacker.example");
    assertThat(session.getId()).isNotEqualTo(previousSession);
    mvc.perform(get("/login/context").session(session)).andExpect(jsonPath("$.pending_request").value(false));
  }

  @Test
  void loginFailuresAreDistinctAndMissingCsrfExpires() throws Exception {
    for (String kind : List.of("INVALID_CREDENTIALS", "ACCOUNT_LOCKED", "SERVICE_UNAVAILABLE")) {
      var failure = switch (kind) {
        case "ACCOUNT_LOCKED" -> new OAuthAccountLockedException(java.time.Instant.parse("2099-01-01T00:00:00Z"));
        case "SERVICE_UNAVAILABLE" -> new org.springframework.security.authentication.AuthenticationServiceException("Down");
        default -> new org.springframework.security.authentication.BadCredentialsException("Wrong");
      };
      doThrow(failure).when(identity).authenticate(any(), any());
      var contract = mvc.perform(get("/login/context")).andReturn();
      var json = mapper.readTree(contract.getResponse().getContentAsString());
      var target = mvc.perform(post("/login").session((MockHttpSession) contract.getRequest().getSession(false))
          .param("username", "actor@example.invalid").param("password", "secret")
          .param(json.path("csrf_parameter").asText(), json.path("csrf_token").asText()))
          .andExpect(status().is3xxRedirection()).andReturn().getResponse().getRedirectedUrl();
      assertThat(target).startsWith(ISSUER + "/login?error=" + kind).contains("request_id=");
      if (kind.equals("ACCOUNT_LOCKED")) assertThat(target).contains("until=2099-01-01T00:00:00Z");
    }
    mvc.perform(post("/login").param("username", "actor@example.invalid").param("password", "secret"))
        .andExpect(status().is3xxRedirection())
        .andExpect(redirectedUrlPattern(ISSUER + "/login?error=SESSION_EXPIRED&request_id=*"));
    mvc.perform(get("/oauth/consent").param("state", "unknown").accept("application/json"))
        .andExpect(status().isUnauthorized()).andExpect(jsonPath("$.error").value("login_required"));
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(strings = {"deny", "missing", "duplicate"})
  void denyAfterSavedConsentNeverIssuesCodeOrRevokesLiveGrants(String decision) throws Exception {
    var issued = token(authorize(CLIENT, "read"), VERIFIER, RESOURCE, 200);
    var pending = pendingConsent("read write offline_access");
    assertThat(pending.json.path("granted_scopes").get(0).asText()).isEqualTo("read");
    assertThat(pending.json.path("client_host").asText()).isEqualTo("client.example.test");
    assertThat(pending.json.path("redirect_kind").asText()).isEqualTo("web");
    assertThat(pending.json.path("metadata_host").asText()).isEqualTo("clients.example.test");
    assertThat(pending.json.path("account").path("email").asText()).isEqualTo("actor@example.invalid");
    var post = post("/oauth2/authorize").session(pending.session).with(authentication(actor()))
        .param("client_id", CLIENT).param("state", pending.state)
        .param(pending.json.path("csrf_parameter").asText(), pending.json.path("csrf_token").asText());
    if (!decision.equals("deny")) post.param("scope", "read", "write");
    if (!decision.equals("missing")) post.param("decision", decision.equals("duplicate") ? new String[]{"allow", "deny"} : new String[]{"deny"});
    var location = mvc.perform(post).andExpect(status().is3xxRedirection()).andReturn().getResponse().getRedirectedUrl();
    assertThat(location).startsWith(REDIRECT).contains("error=access_denied", "state=client-state", "iss=").doesNotContain("code=");
    assertThat(jdbc.queryForObject("SELECT count(*) FROM oauth2_authorization_consent WHERE principal_name=?", Integer.class, ACTOR)).isZero();
    assertThat(introspect(issued.path("access_token").asText()).path("active").asBoolean()).isTrue();
  }

  @Test
  void logoutDifferentAccountPreservesOnlySessionOwnedPendingRequest() throws Exception {
    var pending = pendingConsent("read");
    var response = mvc.perform(post("/logout").session(pending.session).with(authentication(actor()))
        .param("consent_state", pending.state)
        .param(pending.json.path("csrf_parameter").asText(), pending.json.path("csrf_token").asText()))
        .andExpect(status().is3xxRedirection()).andReturn().getResponse();
    assertThat(response.getRedirectedUrl()).startsWith(ISSUER + "/oauth2/authorize?")
        .contains("client_id=", "scope=read", "code_challenge=", "code_challenge_method=S256", "resource=", "state=client-state");
    assertThat(pending.session.isInvalid()).isTrue();
    var other = pendingConsent("read");
    mvc.perform(post("/logout").session(other.session).with(authentication(actor())).param("consent_state", "someone-elses-state")
        .param(other.json.path("csrf_parameter").asText(), other.json.path("csrf_token").asText()))
        .andExpect(redirectedUrl(ISSUER + "/login?logout"));
  }

  @Test
  void expiredOrCompletedConsentCannotResumeOnLogout() throws Exception {
    for (String kind : List.of("expired", "code")) {
      var pending = pendingConsent("read");
      var grant = grants.findByToken(pending.state, new OAuth2TokenType("state"));
      var builder = org.springframework.security.oauth2.server.authorization.OAuth2Authorization.from(grant);
      if (kind.equals("expired")) builder.attribute(OAuthGrantStore.CONSENT_EXPIRES, "1");
      else builder.token(new org.springframework.security.oauth2.server.authorization.OAuth2AuthorizationCode("issued-code", java.time.Instant.now(), java.time.Instant.now().plusSeconds(300)));
      grants.save(builder.build());
      mvc.perform(get("/oauth/consent").session(pending.session).with(authentication(actor())).param("state", pending.state))
          .andExpect(status().isNotFound());
      mvc.perform(post("/logout").session(pending.session).with(authentication(actor())).param("consent_state", pending.state)
          .param(pending.json.path("csrf_parameter").asText(), pending.json.path("csrf_token").asText()))
          .andExpect(redirectedUrl(ISSUER + "/login?logout"));
    }
  }

  @Test
  void csrfAndPendingStateAreValidatedBeforeConsentScopes() throws Exception {
    var pending = pendingConsent("read write");
    mvc.perform(post("/oauth2/authorize").session(pending.session).with(authentication(actor()))
        .param("state", pending.state).param("scope", "unknown"))
        .andExpect(status().isForbidden()).andExpect(jsonPath("$.error").value("invalid_csrf_token"));
    mvc.perform(post("/oauth2/authorize").session(pending.session).with(authentication(actor()))
        .param("state", "unknown").param("scope", "unknown")
        .param(pending.json.path("csrf_parameter").asText(), pending.json.path("csrf_token").asText()))
        .andExpect(status().isBadRequest()).andExpect(jsonPath("$.error").value("invalid_request"));
    for (String accept : List.of("text/html", "*/*", "")) {
      var request = get("/oauth2/authorize").queryParam("response_type", "code").queryParam("client_id", CLIENT)
          .queryParam("redirect_uri", REDIRECT).queryParam("scope", "read").queryParam("resource", RESOURCE)
          .queryParam("code_challenge", challenge()).queryParam("code_challenge_method", "S256");
      if (!accept.isEmpty()) request.header("Accept", accept);
      mvc.perform(request).andExpect(status().is3xxRedirection()).andExpect(redirectedUrl(ISSUER + "/login"));
    }
  }

  @Test
  void consentScopeWithoutReadIsRejectedAndDcrMetadataHostIsNull() throws Exception {
    var pending = pendingConsent("read write");
    mvc.perform(post("/oauth2/authorize").session(pending.session).with(authentication(actor()))
        .param("client_id", CLIENT).param("state", pending.state).param("decision", "allow").param("scope", "write")
        .param(pending.json.path("csrf_parameter").asText(), pending.json.path("csrf_token").asText()))
        .andExpect(status().isBadRequest()).andExpect(jsonPath("$.error").value("invalid_scope"));
    var metadata = mapper.readTree("{\"client_name\":\"DCR client\",\"redirect_uris\":[\"" + REDIRECT + "\"],\"grant_types\":[\"authorization_code\"]}");
    var dcr = clients.registerDcr(metadata);
    var session = new MockHttpSession();
    var first = mvc.perform(get("/oauth2/authorize").session(session).with(authentication(actor()))
        .queryParam("response_type", "code").queryParam("client_id", dcr.getClientId()).queryParam("redirect_uri", REDIRECT)
        .queryParam("scope", "read").queryParam("state", "dcr-state").queryParam("resource", RESOURCE)
        .queryParam("code_challenge", challenge()).queryParam("code_challenge_method", "S256"))
        .andReturn().getResponse().getRedirectedUrl();
    String state = java.net.URLDecoder.decode(UriComponentsBuilder.fromUriString(first).build().getQueryParams().getFirst("state"), StandardCharsets.UTF_8);
    mvc.perform(get("/oauth/consent").session(session).with(authentication(actor())).param("state", state))
        .andExpect(status().isOk()).andExpect(jsonPath("$.metadata_host").doesNotExist())
        .andExpect(jsonPath("$.client_host").value("client.example.test"));
  }

  private record Pending(MockHttpSession session, String state, JsonNode json) { }
  private Pending pendingConsent(String scopes) throws Exception {
    var session = new MockHttpSession();
    var location = mvc.perform(get("/oauth2/authorize").session(session).with(authentication(actor()))
        .queryParam("response_type", "code").queryParam("client_id", CLIENT).queryParam("redirect_uri", REDIRECT)
        .queryParam("scope", scopes).queryParam("state", "client-state").queryParam("resource", RESOURCE)
        .queryParam("code_challenge", challenge()).queryParam("code_challenge_method", "S256"))
        .andExpect(status().is3xxRedirection()).andReturn().getResponse().getRedirectedUrl();
    String state = java.net.URLDecoder.decode(UriComponentsBuilder.fromUriString(location).build().getQueryParams().getFirst("state"), StandardCharsets.UTF_8);
    var json = mapper.readTree(mvc.perform(get("/oauth/consent").session(session).with(authentication(actor())).param("state", state))
        .andExpect(status().isOk()).andReturn().getResponse().getContentAsString());
    return new Pending(session, state, json);
  }

  private String authorize() throws Exception {
    return authorize(CLIENT, "read write offline_access");
  }

  private String authorize(String clientId, String scopes) throws Exception {
    MockHttpSession session = new MockHttpSession();
    var redirect =
        mvc.perform(
                get("/oauth2/authorize")
                    .session(session)
                    .with(authentication(actor()))
                    .queryParam("response_type", "code")
                    .queryParam("client_id", clientId)
                    .queryParam("redirect_uri", REDIRECT)
                    .queryParam("scope", scopes)
                    .queryParam("state", "client-state")
                    .queryParam("resource", RESOURCE)
                    .queryParam("code_challenge", challenge())
                    .queryParam("code_challenge_method", "S256"))
            .andExpect(status().is3xxRedirection())
            .andReturn()
            .getResponse()
            .getRedirectedUrl();
    String state =
        java.net.URLDecoder.decode(
            UriComponentsBuilder.fromUriString(redirect).build().getQueryParams().getFirst("state"),
            StandardCharsets.UTF_8);
    var contract =
        mapper.readTree(
            mvc.perform(
                    get("/oauth/consent")
                        .session(session)
                        .with(authentication(actor()))
                        .param("state", state))
                .andExpect(status().isOk())
                .andExpect(header().string("X-Frame-Options", "DENY"))
                .andReturn()
                .getResponse()
                .getContentAsString());
    mvc.perform(
            post("/oauth2/authorize")
                .session(session)
                .with(authentication(actor()))
                .param("client_id", clientId)
                .param("state", state)
                .param("scope", scopes.split(" ")))
        .andExpect(status().isForbidden());
    var completed =
        mvc.perform(
                post("/oauth2/authorize")
                    .session(session)
                    .with(authentication(actor()))
                    .param("client_id", clientId)
                    .param("state", state)
                    .param("scope", scopes.split(" "))
                    .param("decision", "allow")
                    .param(
                        contract.path("csrf_parameter").asText(),
                        contract.path("csrf_token").asText()))
            .andExpect(status().is3xxRedirection())
            .andReturn()
            .getResponse()
            .getRedirectedUrl();
    assertThat(completed).startsWith(REDIRECT).contains("iss=");
    String code =
        java.net.URLDecoder.decode(
            UriComponentsBuilder.fromUriString(completed).build().getQueryParams().getFirst("code"),
            StandardCharsets.UTF_8);
    assertThat(code).isNotBlank();
    return code;
  }

  private JsonNode token(String code, String verifier, String resource, int status)
      throws Exception {
    return mapper.readTree(
        mvc.perform(
                post("/oauth2/token")
                    .param("grant_type", "authorization_code")
                    .param("client_id", CLIENT)
                    .param("code", code)
                    .param("redirect_uri", REDIRECT)
                    .param("code_verifier", verifier)
                    .param("resource", resource))
            .andExpect(status().is(status))
            .andReturn()
            .getResponse()
            .getContentAsString());
  }

  private JsonNode refresh(String token, int status) throws Exception {
    return mapper.readTree(
        mvc.perform(
                post("/oauth2/token")
                    .param("grant_type", "refresh_token")
                    .param("client_id", CLIENT)
                    .param("refresh_token", token)
                    .param("resource", RESOURCE))
            .andExpect(status().is(status))
            .andReturn()
            .getResponse()
            .getContentAsString());
  }

  private JsonNode introspect(String token) throws Exception {
    return mapper.readTree(
        mvc.perform(
                post("/oauth2/introspect")
                    .with(httpBasic("auth-service", SECRET))
                    .param("token", token))
            .andExpect(status().isOk())
            .andReturn()
            .getResponse()
            .getContentAsString());
  }

  private UsernamePasswordAuthenticationToken actor() {
    return UsernamePasswordAuthenticationToken.authenticated(
        ACTOR, null, List.of(new SimpleGrantedAuthority("USER")));
  }

  private String challenge() throws Exception {
    return Base64.getUrlEncoder()
        .withoutPadding()
        .encodeToString(
            MessageDigest.getInstance("SHA-256")
                .digest(VERIFIER.getBytes(StandardCharsets.US_ASCII)));
  }
}
