package ru.taska.oauth;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;
import ru.taska.brand.ProductBrand;
import tools.jackson.databind.json.JsonMapper;

class ProductBrandScriptControllerTest {
  @Test
  void publicScriptUsesJsonAndUtf8ForANameContainingMarkupAndQuotes() {
    String name = "A&B <Lab> 10% \"Юникод\"; window.unwanted = true;";
    var response = new ProductBrandScriptController(new ProductBrand(name)).script();
    assertThat(response.getHeaders().getCacheControl()).isEqualTo("no-store");
    assertThat(response.getHeaders().getContentType().getCharset()).isEqualTo(StandardCharsets.UTF_8);
    String value = response.getBody().substring("window.productBrandName = ".length());
    assertThat(value).endsWith(";\n");
    assertThat(JsonMapper.builder().build().readTree(value.substring(0, value.length() - 2)).asText())
        .isEqualTo(name);
  }
}
