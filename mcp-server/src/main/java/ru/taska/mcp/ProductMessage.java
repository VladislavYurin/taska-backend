package ru.taska.mcp;

import ru.taska.brand.ProductBrand;

/** Собственные сообщения MCP: подстановка бренда не затрагивает ответы и данные пользователя. */
enum ProductMessage {
  RESPONSE_INCOMPATIBLE("%s returned a response that does not match the contract."),
  STRUCTURE_TOO_DEEP("The %s response is nested too deeply."),
  REQUIRED_VALUE_MISSING("A required field is missing from the %s response."),
  UNAVAILABLE("%s is temporarily unavailable. Retry the read later."),
  INVALID_RESPONSE("%s returned an invalid response. Retry the read later."),
  EMPTY_RESULT("%s returned an empty or invalid operation result."),
  TOKEN_REQUIRED("Connect a valid %s token."),
  PROJECT_KEY_AMBIGUOUS("The project key is ambiguous in the %s response."),
  INCOMPLETE_RESPONSE("%s returned an incomplete response."),
  INCOMPLETE_LIST("%s returned an incomplete list."),
  INVALID_ID("%s returned an invalid identifier."),
  MISSING_VERSION("%s did not return a valid issue version; no write was performed."),
  WRITE_UNCONFIRMED("The write response is unconfirmed. Read the object, comments or worklogs before retrying; do not retry the write automatically.");

  private final String template;

  ProductMessage(String template) {
    this.template = template;
  }

  String render(ProductBrand brand) {
    return brand.text(template);
  }
}
