package ru.taska.security.account;

import static org.junit.jupiter.api.Assertions.*;

import java.util.Base64;
import org.junit.jupiter.api.Test;

class AccountSecurityKeysTest {
  @Test
  void externalKeyRingFailsClosedAndRetainsPurposeSeparation() {
    assertThrows(
        ru.taska.exception.DomainException.class, () -> new AccountSecurityKeys("", "").require());
    assertThrows(
        IllegalArgumentException.class, () -> new AccountSecurityKeys("bad:not-base64", "bad"));
    String key = Base64.getEncoder().encodeToString(new byte[32]);
    var keys = new AccountSecurityKeys("one:" + key + ",two:" + key, "two");
    assertNotEquals(keys.digest("CHANGE_EMAIL", "value"), keys.digest("DELETE_ACCOUNT", "value"));
    assertEquals(keys.mac("one", "bound"), keys.mac("two", "bound"));
    assertThrows(
        IllegalArgumentException.class,
        () -> new AccountSecurityKeys("one:" + key + ",one:" + key, "one"));
  }
}
