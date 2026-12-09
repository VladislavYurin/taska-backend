package ru.taska.oauth;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

/** Service-authenticated owner-scoped app management; tokens are never returned. */
@RestController
@RequestMapping("/internal/users/{userId}/apps")
public class ConnectedAppController {
  private final ConnectedAppStore store;

  public ConnectedAppController(ConnectedAppStore store) {
    this.store = store;
  }

  @GetMapping
  public List<App> list(@PathVariable UUID userId) {
    return store.list(userId.toString());
  }

  @DeleteMapping("/{appId}")
  @ResponseStatus(HttpStatus.NO_CONTENT)
  public void revoke(
      @PathVariable UUID userId,
      @PathVariable String appId,
      @RequestParam(required = false) UUID tenantId) {
    store.revoke(userId.toString(), appId, tenantId);
  }

  @DeleteMapping("/{appId}/without-tenant")
  @ResponseStatus(HttpStatus.NO_CONTENT)
  public void revokeWithoutTenant(@PathVariable UUID userId, @PathVariable UUID appId) {
    store.revokeWithoutTenant(userId.toString(), appId.toString());
  }

  public record App(
      String appId,
      String name,
      String host,
      String metadataUrl,
      List<String> scopes,
      Instant connectedAt,
      Instant lastUsedAt,
      Instant expiresAt,
      UUID tenantId) {}
}
