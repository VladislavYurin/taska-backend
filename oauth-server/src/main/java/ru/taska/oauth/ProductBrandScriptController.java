package ru.taska.oauth;

import java.nio.charset.StandardCharsets;
import org.springframework.http.CacheControl;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import ru.taska.brand.ProductBrand;
import tools.jackson.databind.json.JsonMapper;

/** Публичное имя для собственных OAuth-страниц без изменения адресов и идентификаторов OAuth. */
@RestController
public class ProductBrandScriptController {
  private static final JsonMapper JSON = JsonMapper.builder().build();
  private final ProductBrand brand;

  public ProductBrandScriptController(ProductBrand brand) {
    this.brand = brand;
  }

  @GetMapping(value = "/assets/product-name.js", produces = "application/javascript")
  public ResponseEntity<String> script() {
    return ResponseEntity.ok().cacheControl(CacheControl.noStore())
        .contentType(new MediaType("application", "javascript", StandardCharsets.UTF_8))
        .body("window.productBrandName = " + JSON.writeValueAsString(brand.name()) + ";\n");
  }
}
