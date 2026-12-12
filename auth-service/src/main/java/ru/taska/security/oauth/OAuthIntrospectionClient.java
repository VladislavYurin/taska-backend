package ru.taska.security.oauth;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.http.MediaType;
import org.springframework.http.client.reactive.ReactorClientHttpConnector;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.BodyInserters;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;
import reactor.netty.http.client.HttpClient;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import tools.jackson.databind.JsonNode;

@Component
public class OAuthIntrospectionClient {
  private final OAuthBridgeProperties properties;
  private final WebClient client;

  public OAuthIntrospectionClient(OAuthBridgeProperties properties) {
    this.properties = properties;
    client =
        WebClient.builder()
            .clientConnector(
                new ReactorClientHttpConnector(
                    HttpClient.create()
                        .followRedirect(false)
                        .disableRetry(true)
                        .option(io.netty.channel.ChannelOption.CONNECT_TIMEOUT_MILLIS, 2000)
                        .responseTimeout(Duration.ofSeconds(2))))
            .codecs(codecs -> codecs.defaultCodecs().maxInMemorySize(65536))
            .build();
  }

  Mono<OAuthGrantIdentity> introspect(String token) {
    if (!properties.enabled() || token == null || !token.matches("tsk_oat_[A-Za-z0-9_-]{43}"))
      return Mono.error(invalid());
    return client
        .post()
        .uri(properties.introspectionUri())
        .headers(
            headers ->
                headers.setBasicAuth(
                    properties.introspectionClientId(), properties.introspectionSecret()))
        .contentType(MediaType.APPLICATION_FORM_URLENCODED)
        .body(BodyInserters.fromFormData("token", token).with("token_type_hint", "access_token"))
        .retrieve()
        .bodyToMono(JsonNode.class)
        .timeout(Duration.ofSeconds(2))
        .map(this::identity)
        .switchIfEmpty(Mono.error(invalid()))
        .onErrorMap(error -> error instanceof DomainException ? error : unavailable());
  }

  Mono<OAuthGrantIdentity> validateParent(String grantId, String tokenId) {
    if (!properties.enabled()) return Mono.error(invalid());
    return client
        .post()
        .uri(properties.grantValidationUri())
        .headers(
            headers ->
                headers.setBasicAuth(
                    properties.introspectionClientId(), properties.introspectionSecret()))
        .contentType(MediaType.APPLICATION_JSON)
        .bodyValue(Map.of("grant_id", grantId, "token_id", tokenId))
        .retrieve()
        .bodyToMono(JsonNode.class)
        .timeout(Duration.ofSeconds(2))
        .map(this::identity)
        .switchIfEmpty(Mono.error(invalid()))
        .onErrorMap(error -> error instanceof DomainException ? error : unavailable());
  }

  public boolean enabled() {
    return properties.enabled();
  }

  public record PendingConsent(String clientId, List<String> scopes) {}

  /** Resolve the account/client/scopes before the one-shot approval is written. */
  public Mono<PendingConsent> resolveConsent(String state, UUID actor) {
    if (state == null || !state.matches("[A-Za-z0-9_.~=-]{1,256}"))
      return Mono.error(consentFailure(DomainStatus.INVALID_ARGUMENT, "VALIDATION_FAILED"));
    if (!properties.enabled())
      return Mono.error(consentFailure(DomainStatus.UNAVAILABLE, "DEPENDENCY_UNAVAILABLE"));
    final String digest;
    try {
      digest =
          java.util.HexFormat.of()
              .formatHex(
                  java.security.MessageDigest.getInstance("SHA-256")
                      .digest(state.getBytes(java.nio.charset.StandardCharsets.UTF_8)));
    } catch (java.security.NoSuchAlgorithmException impossible) {
      throw new IllegalStateException(impossible);
    }
    return client
        .post()
        .uri(properties.grantValidationUri().resolve("/internal/authorizations/resolve"))
        .headers(
            h ->
                h.setBasicAuth(
                    properties.introspectionClientId(), properties.introspectionSecret()))
        .contentType(MediaType.APPLICATION_JSON)
        .bodyValue(Map.of("state_sha256", digest))
        .retrieve()
        .onStatus(
            status -> status.value() != 200,
            response ->
                Mono.just(consentFailure(DomainStatus.UNAVAILABLE, "DEPENDENCY_UNAVAILABLE")))
        .bodyToMono(JsonNode.class)
        .timeout(Duration.ofSeconds(2))
        .map(node -> pendingConsent(node, actor))
        .switchIfEmpty(
            Mono.error(consentFailure(DomainStatus.UNAVAILABLE, "DEPENDENCY_UNAVAILABLE")))
        .onErrorMap(
            e ->
                e instanceof DomainException
                    ? e
                    : consentFailure(DomainStatus.UNAVAILABLE, "DEPENDENCY_UNAVAILABLE"));
  }

  private PendingConsent pendingConsent(JsonNode node, UUID actor) {
    if (!node.path("active").isBoolean())
      throw consentFailure(DomainStatus.UNAVAILABLE, "DEPENDENCY_UNAVAILABLE");
    if (!node.path("active").asBoolean())
      throw consentFailure(DomainStatus.ABORTED, "INVALID_STATE");
    if (!properties.issuer().toString().equals(node.path("iss").asText(""))
        || !node.path("expires_at").isIntegralNumber()
        || node.path("expires_at").asLong() <= Instant.now().getEpochSecond()
        || !node.path("user_id").isTextual()
        || !node.path("client_id").isTextual()
        || node.path("client_id").asText().isBlank()
        || node.path("client_id").asText().length() > 2048
        || !node.path("scopes").isArray())
      throw consentFailure(DomainStatus.UNAVAILABLE, "DEPENDENCY_UNAVAILABLE");
    UUID owner = UUID.fromString(node.path("user_id").asText());
    if (!owner.equals(actor))
      throw consentFailure(DomainStatus.PERMISSION_DENIED, "ACCOUNT_MISMATCH");
    var scopes = new ArrayList<String>();
    for (var scope : node.path("scopes")) {
      if (!scope.isTextual()
          || !java.util.Set.of("read", "write").contains(scope.asText())
          || scopes.contains(scope.asText()))
        throw consentFailure(DomainStatus.UNAVAILABLE, "DEPENDENCY_UNAVAILABLE");
      scopes.add(scope.asText());
    }
    if (!scopes.contains("read"))
      throw consentFailure(DomainStatus.UNAVAILABLE, "DEPENDENCY_UNAVAILABLE");
    return new PendingConsent(node.path("client_id").asText(), List.copyOf(scopes));
  }

  private static DomainException consentFailure(DomainStatus status, String code) {
    return new DomainException(status, code, Map.of("code", code));
  }

  public Mono<JsonNode> listConnectedApps(UUID owner) {
    return client
        .get()
        .uri(appsUri(owner, null))
        .headers(
            headers ->
                headers.setBasicAuth(
                    properties.introspectionClientId(), properties.introspectionSecret()))
        .retrieve()
        .onStatus(status -> status.value() != 200, response -> Mono.just(unavailable()))
        .bodyToMono(JsonNode.class)
        .timeout(Duration.ofSeconds(2))
        .switchIfEmpty(Mono.error(unavailable()))
        .onErrorMap(error -> error instanceof DomainException ? error : unavailable());
  }

  public Mono<Void> revokeConnectedApp(UUID owner, String appId) {
    return revokeConnectedApp(owner, appId, null);
  }

  public Mono<Void> revokeConnectedApp(UUID owner, String appId, UUID tenant) {
    var uri = appsUri(owner, appId);
    if (tenant != null)
      uri =
          org.springframework.web.util.UriComponentsBuilder.fromUri(uri)
              .queryParam("tenantId", tenant)
              .build()
              .toUri();
    return revokeAt(uri);
  }

  public Mono<Void> revokeConnectedAppWithoutTenant(UUID owner, String appId) {
    if (!enabled()) return Mono.error(unavailable());
    var uri = org.springframework.web.util.UriComponentsBuilder.fromUri(appsUri(owner, appId))
        .pathSegment("without-tenant")
        .build()
        .toUri();
    return revokeAt(uri);
  }

  private Mono<Void> revokeAt(java.net.URI uri) {
    return client
        .delete()
        .uri(uri)
        .headers(
            headers ->
                headers.setBasicAuth(
                    properties.introspectionClientId(), properties.introspectionSecret()))
        .retrieve()
        .onStatus(status -> status.value() != 204, response -> Mono.just(unavailable()))
        .toBodilessEntity()
        .timeout(Duration.ofSeconds(2))
        .then()
        .onErrorMap(error -> error instanceof DomainException ? error : unavailable());
  }

  private java.net.URI appsUri(UUID owner, String appId) {
    var builder =
        org.springframework.web.util.UriComponentsBuilder.fromUri(
            properties.grantValidationUri().resolve("/internal/users/" + owner + "/apps"));
    if (appId != null) builder.pathSegment(appId);
    return builder.build().encode().toUri();
  }

  private OAuthGrantIdentity identity(JsonNode node) {
    try {
      if (!node.path("active").asBoolean(false)
          || !properties.issuer().toString().equals(node.path("iss").asText(""))) throw invalid();
      JsonNode aud = node.path("aud");
      boolean match =
          aud.isString()
              ? properties.resource().toString().equals(aud.asText())
              : aud.isArray()
                  && aud.size() == 1
                  && properties.resource().toString().equals(aud.get(0).asText(""));
      if (!match) throw invalid();
      Instant expires = Instant.ofEpochSecond(node.path("exp").asLong(0));
      if (!expires.isAfter(Instant.now())) throw invalid();
      List<String> scopes = new ArrayList<>();
      for (String scope : node.path("scope").asText("").split(" ")) {
        if (!List.of("read", "write", "accounts:manage", "offline_access").contains(scope) || scopes.contains(scope)) throw invalid();
        if (!"offline_access".equals(scope)) scopes.add(scope);
      }
      boolean admin = node.has("admin_grant");
      if (admin && (!node.path("admin_grant").isBoolean() || !node.path("admin_grant").asBoolean()
           || node.has("tenant_id"))) throw invalid();
      if (!scopes.contains("read") || (scopes.contains("accounts:manage")
           && (!admin || !scopes.contains("write")))) throw invalid();
      UUID subject = UUID.fromString(node.path("sub").asText("")),
          grant = UUID.fromString(node.path("grant_id").asText("")),
          token = UUID.fromString(node.path("jti").asText(""));
      // TAS-498 binding: all three claims together, or none for a legacy unbound grant.
      int bound = 0;
      for (String claim : List.of("integration_grant_id", "tenant_id", "grant_version"))
        if (node.has(claim)) bound++;
      if (!admin && bound == 0)
        return new OAuthGrantIdentity(subject, grant, token, List.copyOf(scopes), expires);
      JsonNode generation = node.path("grant_version");
      long version =
          generation.isIntegralNumber()
              ? generation.asLong(0)
              : Long.parseLong(generation.asText(""));
      // Standard introspection member: the public client the grant was approved for.
      String client = node.path("client_id").asText("");
      if (bound != (admin ? 2 : 3) || version < 1 || client.isBlank()) throw invalid();
      return new OAuthGrantIdentity(
          subject,
          grant,
          token,
          List.copyOf(scopes),
          expires,
          UUID.fromString(node.path("integration_grant_id").asText("")),
          admin ? null : UUID.fromString(node.path("tenant_id").asText("")),
          version,
          client);
    } catch (IllegalArgumentException error) {
      throw invalid();
    }
  }

  public static DomainException invalid() {
    return new DomainException(DomainStatus.UNAUTHENTICATED, "Invalid OAuth authorization");
  }

  private static DomainException unavailable() {
    return new DomainException(DomainStatus.UNAVAILABLE, "OAuth authorization service unavailable");
  }
}
