package ru.taska.configuration;

import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;
import org.springframework.core.env.Environment;
import ru.taska.brand.ProductBrand;

@AutoConfiguration
public class ProductBrandAutoConfiguration {
  @Bean
  @ConditionalOnMissingBean
  ProductBrand productBrand(Environment environment) {
    for (String key : new String[] {
      "app.product-name", "APP_PRODUCT_NAME",
      "notification.brand.product-name", "NOTIFICATION_BRAND_PRODUCT_NAME"
    }) {
      String value = environment.getProperty(key);
      if (value != null && !value.isBlank()) return new ProductBrand(value);
      // Не позволяем пустому на вид значению скрыть перенос строки или другой управляющий символ.
      if (value != null) new ProductBrand(value);
    }
    return new ProductBrand(null);
  }
}
