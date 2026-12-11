package ru.taska.security.tenant;

import java.nio.ByteBuffer;
import java.util.Base64;
import java.util.UUID;

/** Извлекает маршрут закрытого запроса. Подлинность токена всегда проверяет tenant-service. */
public record InvitationTokenAddress(UUID tenant, UUID invitation) {
  private static final String PREFIX = "tki_";
  private static final int BODY_LENGTH = 64;
  private static final int ENCODED_LENGTH = 86;

  public static InvitationTokenAddress parse(String token) {
    if (token == null || token.length() != PREFIX.length() + ENCODED_LENGTH
        || !token.startsWith(PREFIX)) throw invalid();
    String body = token.substring(PREFIX.length());
    byte[] bytes;
    try {
      bytes = Base64.getUrlDecoder().decode(body);
    } catch (IllegalArgumentException error) {
      throw invalid();
    }
    if (bytes.length != BODY_LENGTH
        || !Base64.getUrlEncoder().withoutPadding().encodeToString(bytes).equals(body))
      throw invalid();
    var parts = ByteBuffer.wrap(bytes);
    return new InvitationTokenAddress(
        new UUID(parts.getLong(), parts.getLong()), new UUID(parts.getLong(), parts.getLong()));
  }

  private static IllegalArgumentException invalid() {
    return new IllegalArgumentException("Некорректный формат токена приглашения");
  }
}
