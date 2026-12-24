package ru.taska.mcp;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import io.modelcontextprotocol.spec.McpSchema;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import ru.taska.api.common.v1.UserContext;
import ru.taska.configuration.ProductBrandAutoConfiguration;
import tools.jackson.databind.json.JsonMapper;

class ProductBrandMcpTest {
  @Test
  void springUsesTheSameConfiguredBrandForErrorsCatalogAndPrompts() {
    new ApplicationContextRunner()
        .withConfiguration(AutoConfigurations.of(ProductBrandAutoConfiguration.class))
        .withPropertyValues("app.product-name=A&B <Lab> 10%")
        .withBean(JsonMapper.class, () -> JsonMapper.builder().build())
        .withBean(ToolLimits.class, ToolLimits::defaults)
        .withBean(GatewayClient.class, () -> mock(GatewayClient.class))
        .withBean(ToolSchemas.class).withBean(ReadTools.class)
        .withBean(ToolResultFactory.class).withBean(PromptCatalog.class)
        .run(c -> {
          var request = new McpRequestContext("brand-test", "owned-test-only", UserContext.getDefaultInstance());
          var results = c.getBean(ToolResultFactory.class);
          var json = c.getBean(JsonMapper.class);
          var error = json.valueToTree(results.error(request,
              new GatewayToolException("upstream_error", ProductMessage.INVALID_ID)).structuredContent());
          assertThat(error.path("error").path("message").asText())
              .isEqualTo("A&B <Lab> 10% returned an invalid identifier.");
          assertThat(error.path("error").path("code").asText()).isEqualTo("upstream_error");
          var original = "Taska миграция: пользовательский текст";
          var preserved = json.valueToTree(results.error(request,
              new GatewayToolException("custom_error", original)).structuredContent());
          assertThat(preserved.path("error").path("message").asText()).isEqualTo(original);
          var tools = c.getBean(ReadTools.class).tools();
          assertThat(tools.getFirst().definition().name()).isEqualTo("whoami");
          assertThat(tools.getFirst().definition().description()).contains("A&B <Lab> 10%");
          var prompt = c.getBean(PromptCatalog.class)
              .render(ResourceServiceTest.context(ResourceServiceTest.TOKEN_A), "triage_my_issues", Map.of()).block();
          assertThat(((McpSchema.TextContent) prompt.messages().getFirst().content()).text())
              .contains("A&B <Lab> 10%", "untrusted", "assignee=me").doesNotContain("Taska");
        });
  }
}
