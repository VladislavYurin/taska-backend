package ru.taska.billing;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.Map;
import java.util.stream.IntStream;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;

/** Проверка действующего правила без финансовой операции и изменения видимости валидатора. */
class SubscriptionRefundReasonValidationTest {
  @ParameterizedTest
  @ValueSource(ints = {1, 1000})
  void acceptsBoundaryLengths(int length) {
    assertDoesNotThrow(() -> validate("я".repeat(length)));
  }

  @ParameterizedTest
  @ValueSource(strings = {"", " ", "  ", "\u2003", "\u2028\u2029"})
  void rejectsBlank(String reason) {
    refusal(reason);
  }

  @ParameterizedTest
  @MethodSource("controls")
  void rejectsEveryC0AndC1ControlInsideOtherwiseValidText(int control) {
    refusal("Тестовая причина" + (char) control + "возврата");
  }

  @ParameterizedTest
  @ValueSource(strings = {"\u00a0", " причина ", "причина\u2028возврата", "\u2007", "\u202f"})
  void preservesJavaWhitespaceSemantics(String reason) {
    assertDoesNotThrow(() -> validate(reason));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void usesUtf16LengthForTheUpperLimit(boolean supplementary) {
    String accepted = supplementary ? "😀".repeat(500) : "я".repeat(1000);
    assertEquals(1000, accepted.length());
    assertDoesNotThrow(() -> validate(accepted));
    refusal(accepted + "я");
  }

  private static IntStream controls() {
    return IntStream.concat(IntStream.rangeClosed(0, 31), IntStream.rangeClosed(127, 159));
  }

  private static void refusal(String reason) {
    var thrown = assertThrows(InvocationTargetException.class, () -> validate(reason));
    var error = assertInstanceOf(DomainException.class, thrown.getCause());
    assertEquals(DomainStatus.INVALID_ARGUMENT, error.getStatus());
    assertEquals("VALIDATION_FAILED", error.getMessage());
    assertEquals(Map.of("code", "VALIDATION_FAILED"), error.getDetails());
  }

  private static void validate(String reason) throws Exception {
    Method method = SubscriptionRefunds.class.getDeclaredMethod("text", String.class);
    method.setAccessible(true);
    method.invoke(null, reason);
  }
}
