package ru.taska.brand;

/** Имя для принадлежащих приложению текстов; технические идентификаторы от него не зависят. */
public record ProductBrand(String name) {
  public static final String DEFAULT_NAME = "Ladzu";

  public ProductBrand {
    if (name != null
        && name.codePoints().anyMatch(c -> Character.isISOControl(c) || c == 0x2028 || c == 0x2029)) {
      throw new IllegalArgumentException("Invalid app.product-name: control characters are not allowed");
    }
    name = name == null || name.isBlank() ? DEFAULT_NAME : name.strip();
  }

  /** Подставляет имя в собственный шаблон, не интерпретируя проценты внутри имени. */
  public String text(String template) {
    return template.formatted(name);
  }
}
