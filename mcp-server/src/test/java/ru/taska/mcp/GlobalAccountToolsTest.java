package ru.taska.mcp;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.time.Duration;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.web.reactive.function.client.WebClient;
import tools.jackson.databind.json.JsonMapper;

class GlobalAccountToolsTest {
  @Test
  void sendsStrongLongVersionAndKeyOnlyToPlatformAccountEndpoint() {
    try (var fixture = new WriteGatewayFixture()) {
      var gateway =
          new GatewayClient(
              WebClient.builder(),
              McpAuthenticationFilterTest.properties(
                  URI.create("http://localhost:" + fixture.server.port()),
                  Duration.ofSeconds(5),
                  2 * 1024 * 1024));
      var mapper = JsonMapper.builder().build();
      var tools = new GlobalAccountTools(gateway, new ToolSchemas(mapper), mapper).tools();
      var context =
          new McpRequestContext(
              "admin-test",
              McpAuthenticationFilterTest.TOKEN,
              McpAuthenticationFilterTest.user().toBuilder().addScopes("accounts:manage").build());
      var read = tools.get(0);
      var write = tools.get(1);
      var initial =
          read.handler()
              .apply(
                  new ToolInvocation(
                      read.definition(),
                      context,
                      new ToolArguments(Map.of("user_id", WriteGatewayFixture.TARGET)),
                      null))
              .block(Duration.ofSeconds(8));
      var result =
          write
              .handler()
              .apply(
                  new ToolInvocation(
                      write.definition(),
                      context,
                      new ToolArguments(
                          Map.of(
                              "user_id",
                              WriteGatewayFixture.TARGET,
                              "action",
                              "BLOCK",
                              "confirmed",
                              true,
                              "version",
                              initial.data().path("version").asText(),
                              "reason",
                              "test",
                              "idempotency_key",
                              WriteToolsTest.KEY)),
                      null))
              .block(Duration.ofSeconds(8));
      assertThat(result.data().path("state").asText()).isEqualTo("BLOCKED");
      assertThat(fixture.calls).hasSize(2);
      var sent = fixture.calls.getLast();
      assertThat(sent.method()).isEqualTo("POST");
      assertThat(sent.version()).isEqualTo("\"4000000000\"");
      assertThat(sent.idempotencyKey()).isEqualTo(WriteToolsTest.KEY);
      assertThat(sent.body())
          .isEqualTo(
              (Object)
                  mapper.valueToTree(
                      Map.of("action", "BLOCK", "reason", "test", "confirmed", true)));
    }
  }
}
