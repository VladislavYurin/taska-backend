package ru.taska.configuration;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import java.util.Map;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.core.env.MapPropertySource;
import ru.taska.brand.ProductBrand;

class ProductBrandAutoConfigurationTest {
  private final ApplicationContextRunner context = new ApplicationContextRunner()
      .withConfiguration(AutoConfigurations.of(ProductBrandAutoConfiguration.class));

  @Test
  void defaultAndSharedSettingOverrideLegacyAlias() {
    context.run(c -> assertThat(c.getBean(ProductBrand.class).name()).isEqualTo("Ladzu"));
    context.withPropertyValues("app.product-name= A&B <Lab> 10% ",
            "notification.brand.product-name=Legacy")
        .run(c -> {
          var brand = c.getBean(ProductBrand.class);
          assertThat(brand.name()).isEqualTo("A&B <Lab> 10%");
          assertThat(brand.text("Open in %s")).isEqualTo("Open in A&B <Lab> 10%");
        });
  }

  @Test
  void environmentAndPreviousMailSettingRemainSupported() {
    context.withPropertyValues("APP_PRODUCT_NAME=Shared", "NOTIFICATION_BRAND_PRODUCT_NAME=Legacy")
        .run(c -> assertThat(c.getBean(ProductBrand.class).name()).isEqualTo("Shared"));
    context.withPropertyValues("app.product-name= ", "notification.brand.product-name=Legacy")
        .run(c -> assertThat(c.getBean(ProductBrand.class).name()).isEqualTo("Legacy"));
    context.withPropertyValues("NOTIFICATION_BRAND_PRODUCT_NAME=Old deployment")
        .run(c -> assertThat(c.getBean(ProductBrand.class).name()).isEqualTo("Old deployment"));
  }

  @Test
  void controlCharactersFailBeforeAnyDeliveryCanStart() {
    for (String invalid : new String[] {"\r\n", "Product\u0000", "Product\u2028Name"}) {
      context.withInitializer(c -> c.getEnvironment().getPropertySources()
              .addFirst(new MapPropertySource("unsafe-brand", Map.of("app.product-name", invalid))))
          .run(c -> assertThat(c).hasFailed()
              .getFailure().hasRootCauseInstanceOf(IllegalArgumentException.class));
    }
  }
}
