package ru.taska.tenant;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.util.Base64;
import java.util.UUID;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import ru.taska.exception.DomainStatus;

/** В таблицах остаются хеш и идентификатор версии. Токен восстанавливается по ключу сервиса. */
final class InvitationTokens {
  private static final String PREFIX = "tki_";
  private final byte[] key;

  InvitationTokens(String encodedKey) {
    key = encodedKey.isBlank() ? null : Base64.getDecoder().decode(encodedKey);
    if (key != null && key.length < 32)
      throw new IllegalArgumentException("Для приглашений нужен ключ не короче 256 бит");
  }

  String token(UUID tenant, UUID invitation, UUID secretRef) {
    if (key == null) throw TenantRegistryService.fail(DomainStatus.UNAVAILABLE, "POLICY_NOT_CONFIGURED");
    ByteBuffer body = ByteBuffer.allocate(64);
    body.putLong(tenant.getMostSignificantBits()).putLong(tenant.getLeastSignificantBits());
    body.putLong(invitation.getMostSignificantBits()).putLong(invitation.getLeastSignificantBits());
    try {
      Mac signer = Mac.getInstance("HmacSHA256");
      signer.init(new SecretKeySpec(key, "HmacSHA256"));
      body.put(signer.doFinal(("tenant-invitation:v1:" + tenant + ":" + invitation + ":" + secretRef)
          .getBytes(StandardCharsets.US_ASCII)));
      return PREFIX + Base64.getUrlEncoder().withoutPadding().encodeToString(body.array());
    } catch (GeneralSecurityException error) {
      throw new IllegalStateException("Ключ приглашений недоступен", error);
    }
  }

  static byte[] hash(String token) {
    try {
      return MessageDigest.getInstance("SHA-256").digest(token.getBytes(StandardCharsets.US_ASCII));
    } catch (GeneralSecurityException error) {
      throw new IllegalStateException(error);
    }
  }
}
