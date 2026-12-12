package ru.taska.oauth;

import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import org.springframework.http.HttpStatus;
import org.springframework.security.oauth2.core.endpoint.OAuth2AuthorizationRequest;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

/** Private service-authenticated lookup. A digest is never a browser authorization credential. */
@RestController
public class PendingOAuthConsentController {
  private final OAuthGrantStore grants;
  private final OAuthClients clients;
  private final OAuthServerProperties policy;
  private final TenantOAuthGrants tenants;

  public PendingOAuthConsentController(
      OAuthGrantStore grants,
      OAuthClients clients,
      OAuthServerProperties policy,
      TenantOAuthGrants tenants) {
    this.grants = grants;
    this.clients = clients;
    this.policy = policy;
    this.tenants = tenants;
  }

  public record Lookup(String state_sha256) {}

  @PostMapping("/internal/authorizations/resolve")
  public Map<String, Object> resolve(@RequestBody Lookup request) {
    if (!tenants.enabled()) throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE);
    if (request.state_sha256() == null || !request.state_sha256().matches("[0-9a-f]{64}"))
      throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
    var pending = grants.findPendingByDigest(request.state_sha256());
    if (!OAuthGrantStore.pending(pending) || TenantOAuthGrants.binding(pending) != null)
      return Map.of("active", false);
    OAuth2AuthorizationRequest original =
        pending.getAttribute(OAuth2AuthorizationRequest.class.getName());
    var client = clients.findById(pending.getRegisteredClientId());
    if (original == null
        || client == null
        || !client.getClientId().equals(original.getClientId())
        || !client.getRedirectUris().contains(original.getRedirectUri())
        || !policy.redirectUris().contains(original.getRedirectUri())
        || !client.getScopes().containsAll(original.getScopes())
        || !Set.of("read", "write", "accounts:manage", "offline_access").containsAll(original.getScopes())
        || !original.getScopes().contains("read")) return Map.of("active", false);
    var scopes = new TreeSet<>(original.getScopes());
    scopes.remove("offline_access");
    return Map.of(
        "active",
        true,
        "iss",
        policy.issuer().toString(),
        "user_id",
        pending.getPrincipalName(),
        "client_id",
        client.getClientId(),
        "scopes",
        scopes,
        "expires_at",
        Long.parseLong(pending.getAttribute(OAuthGrantStore.CONSENT_EXPIRES)));
  }
}
