package ru.taska.billing;

import static org.junit.jupiter.api.Assertions.*;
import static ru.taska.billing.FinancialLedgerDependencies.Environment.*;

import java.time.*;
import java.util.HexFormat;
import org.junit.jupiter.api.Test;
import ru.taska.exception.DomainException;

class WireReturnCalendarTest {
  static final String FIXTURE =
      "WIRE_RETURN_ES_V1|SANDBOX|seller-fixture|v1|2026-01-01|2026-12-31|2026-02-02,2026-04-03";

  static String hash(String value) {
    return HexFormat.of().formatHex(WireReturnCalendar.sha(value));
  }

  static WireReturnCalendar calendar() {
    return new WireReturnCalendar(FIXTURE, hash(FIXTURE));
  }

  @Test
  void excludeStartAndHolidaysAcrossOffsetChange() {
    var start = Instant.parse("2026-03-27T14:10:00Z");
    var sla = calendar().snapshot(start, SANDBOX);
    assertEquals(Instant.parse("2026-04-06T13:10:00Z"), sla.deadline());
    assertFalse(sla.tzdb().isBlank());
    assertArrayEquals(sla.hash(), calendar().snapshot(start, SANDBOX).hash());
    assertEquals(
        Instant.parse("2026-03-29T01:00:00Z"),
        WireReturnCalendar.resolve(LocalDateTime.parse("2026-03-29T02:25")));
    assertEquals(
        Instant.parse("2026-10-25T01:25:00Z"),
        WireReturnCalendar.resolve(LocalDateTime.parse("2026-10-25T02:25")));
  }

  @Test
  void failClosedOnWrongScopeUnknownYearOrCorruption() {
    var start = Instant.parse("2026-01-31T12:34:56Z");
    assertThrows(DomainException.class, () -> calendar().snapshot(start, LIVE));
    assertThrows(
        DomainException.class,
        () -> calendar().snapshot(Instant.parse("2026-12-29T01:00:00Z"), SANDBOX));
    for (var bad :
        new String[] {"", FIXTURE.replace("V1", "V2"), FIXTURE.replace("-02-02", "-02-30")}) {
      assertEquals(
          "POLICY_NOT_CONFIGURED",
          assertThrows(
                  DomainException.class,
                  () -> new WireReturnCalendar(bad, hash(bad)).snapshot(start, SANDBOX))
              .getMessage());
    }
    assertThrows(
        DomainException.class,
        () -> new WireReturnCalendar(FIXTURE, "0".repeat(64)).snapshot(start, SANDBOX));
  }
}
