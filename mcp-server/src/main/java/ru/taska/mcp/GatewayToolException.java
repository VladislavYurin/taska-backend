package ru.taska.mcp;

import java.util.Map;
import ru.taska.brand.ProductBrand;

public class GatewayToolException extends RuntimeException {
  private final String code;
  private final Map<String, Object> details;
  private final ProductMessage productMessage;

  public GatewayToolException(String code, String message) {
    this(code, message, Map.of());
  }

  public GatewayToolException(String code, String message, Map<String, Object> details) {
    super(message);
    this.code = code;
    this.details = Map.copyOf(details);
    this.productMessage = null;
  }

  GatewayToolException(String code, ProductMessage message) {
    super(message.render(new ProductBrand(null)));
    this.code = code;
    this.details = Map.of();
    this.productMessage = message;
  }

  String publicMessage(ProductBrand brand) {
    return productMessage == null ? getMessage() : productMessage.render(brand);
  }

  public String code() {
    return code;
  }

  public Map<String, Object> details() {
    return details;
  }
}
