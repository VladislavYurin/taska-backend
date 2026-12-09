package ru.taska.security.account;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Base64;
import java.util.HashMap;
import java.util.Map;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;

/** External, purpose-specific key ring; neither configuration nor proofs have a printable form. */
public final class AccountSecurityKeys {
  private final Map<String, byte[]> keys;
  private final String active;

  public AccountSecurityKeys(String configuration, String active) {
    var parsed = new HashMap<String, byte[]>();
    try {
      if (!configuration.isBlank())
        for (String part : configuration.split(",")) {
          String[] entry = part.strip().split(":", 2);
          if (entry.length != 2 || !entry[0].matches("[A-Za-z0-9_-]{1,32}"))
            throw new IllegalArgumentException();
          byte[] key = Base64.getDecoder().decode(entry[1]);
          if (key.length != 32 || parsed.putIfAbsent(entry[0], key) != null)
            throw new IllegalArgumentException();
        }
      if (!parsed.isEmpty() && !parsed.containsKey(active)) throw new IllegalArgumentException();
    } catch (RuntimeException error) {
      throw new IllegalArgumentException("Invalid account security key ring");
    }
    this.keys = Map.copyOf(parsed);
    this.active = active;
  }

  public boolean configured() {
    return keys.containsKey(active);
  }

  public String activeId() {
    require();
    return active;
  }

  public void require() {
    if (!configured())
      throw new DomainException(DomainStatus.UNAVAILABLE, "Account security unavailable");
  }

  public String digest(String purpose, String value) {
    return mac(activeId(), purpose + "\n" + value);
  }

  public String mac(String keyId, String value) {
    byte[] key = keys.get(keyId);
    if (key == null)
      throw new DomainException(DomainStatus.UNAVAILABLE, "Account security unavailable");
    try {
      Mac mac = Mac.getInstance("HmacSHA256");
      mac.init(new SecretKeySpec(key, "HmacSHA256"));
      return Base64.getUrlEncoder()
          .withoutPadding()
          .encodeToString(mac.doFinal(value.getBytes(StandardCharsets.UTF_8)));
    } catch (java.security.GeneralSecurityException error) {
      throw new IllegalStateException("Account security cryptography unavailable");
    }
  }

  public static String sha(String value) {
    try {
      return java.util.HexFormat.of()
          .formatHex(
              MessageDigest.getInstance("SHA-256").digest(value.getBytes(StandardCharsets.UTF_8)));
    } catch (java.security.NoSuchAlgorithmException error) {
      throw new IllegalStateException(error);
    }
  }
}
