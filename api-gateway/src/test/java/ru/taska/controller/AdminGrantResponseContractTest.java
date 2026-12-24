package ru.taska.controller;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.UUID;
import org.junit.jupiter.api.Test;
import ru.taska.api.b2b.v1.AdminGrant;
import ru.taska.api.b2b.v1.AdminScope;
import tools.jackson.databind.ObjectMapper;

class AdminGrantResponseContractTest {
  private static AdminGrant.Builder grant() {
    return AdminGrant.newBuilder().setId(UUID.randomUUID().toString())
        .setActorUserId(UUID.randomUUID().toString()).setName("Owned grant")
        .setKind(AdminGrant.KindValue.KIND_OAUTH).setLevel(AdminGrant.LevelValue.LEVEL_READ)
        .setScope(AdminScope.newBuilder().setKind(AdminScope.KindValue.KIND_PLATFORM))
        .setVersion("1").setExpiresAt("2030-01-01T00:00:00Z");
  }

  @Test
  void currentProducerReturnsPublicClientAndExplicitInactiveState() {
    var mapped = AdminIntegrationGrantsController.grant(grant()
        .setOauthClientId("https://owned.invalid/client").setActive(false).build());
    var json = new ObjectMapper().valueToTree(mapped);
    assertThat(json.path("oauthClientId").asText()).isEqualTo("https://owned.invalid/client");
    assertThat(json.has("active")).isTrue();
    assertThat(json.path("active").asBoolean()).isFalse();
    assertThat(json.path("revoked").asBoolean()).isFalse();
    assertThat(json.has("secret")).isFalse();
  }

  @Test
  void oldProducerDoesNotInventValidityOrClientId() {
    var mapped = AdminIntegrationGrantsController.grant(grant().build());
    var json = new ObjectMapper().valueToTree(mapped);
    assertThat(json.has("active")).isFalse();
    assertThat(json.has("oauthClientId")).isFalse();
    assertThat(json.path("version").asText()).isEqualTo("1");
    assertThat(json.path("kind").asText()).isEqualTo("OAUTH");
  }
}
