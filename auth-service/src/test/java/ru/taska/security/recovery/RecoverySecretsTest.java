package ru.taska.security.recovery;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

class RecoverySecretsTest {
  @Test
  void unconfiguredIsUnavailableWithoutBorrowingOtherServiceKeys() {
    var keys = new RecoverySecrets("", "", "https://taska.ozero.dev/reset-password");
    assertFalse(keys.configured());
    assertThrows(ru.taska.exception.DomainException.class, keys::require);
  }

  @Test
  void invalidKeyAndUnsafeDestinationsFailClosed() {
    String key = "one:" + java.util.Base64.getEncoder().encodeToString(new byte[32]);
    for (String url :
        java.util.List.of(
            "http://example.invalid/reset-password",
            "https://user:pass@example.invalid/reset-password",
            "https://example.invalid/reset-password?token=stale",
            "https://example.invalid/reset-password#fragment"))
      assertThrows(IllegalArgumentException.class, () -> new RecoverySecrets(key, "one", url));
    assertThrows(
        IllegalArgumentException.class,
        () -> new RecoverySecrets("one:bad", "one", "https://example.invalid/reset-password"));
  }
}
