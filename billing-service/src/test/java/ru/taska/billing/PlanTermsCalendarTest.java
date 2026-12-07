package ru.taska.billing;

import static org.junit.jupiter.api.Assertions.*;

import java.time.*;
import org.junit.jupiter.api.Test;

class PlanTermsCalendarTest {
  @Test
  void freeUsesFullDaysWithoutMonthlyBoundary() {
    Instant inbox = Instant.parse("2026-01-15T13:14:15.123456Z");
    assertEquals(
        Instant.parse("2026-02-14T13:14:15.123456Z"),
        PlanTermsCalendar.effective(inbox, 30 * 86400L, true, null, null));
  }

  @Test
  void paidPreservesAnchorThroughShortMonthsAndAcceptsExactBoundary() {
    LocalTime time = LocalTime.of(12, 30);
    assertEquals(
        Instant.parse("2026-02-28T12:30:00Z"),
        PlanTermsCalendar.effective(
            Instant.parse("2026-01-29T12:30:00Z"), 30 * 86400L, false, 31, time));
    assertEquals(
        Instant.parse("2026-03-31T12:30:00Z"),
        PlanTermsCalendar.effective(
            Instant.parse("2026-01-29T12:30:00.000001Z"), 30 * 86400L, false, 31, time));
    assertEquals(
        Instant.parse("2028-02-29T12:30:00Z"),
        PlanTermsCalendar.effective(
            Instant.parse("2028-01-30T12:30:00Z"), 30 * 86400L, false, 31, time));
  }

  @Test
  void noInventedPaidAnchorOrUnsupportedWarning() {
    Instant now = Instant.parse("2026-12-07T12:00:00Z");
    assertNull(PlanTermsCalendar.effective(now, 86400, false, null, null));
    assertThrows(
        RuntimeException.class, () -> PlanTermsCalendar.effective(now, 86399, true, null, null));
    assertThrows(
        RuntimeException.class,
        () -> PlanTermsCalendar.effective(now, 366 * 86400L, true, null, null));
  }

  @Test
  void delayedFirstPaymentCannotCreateAPaidBoundaryBeforeCoverageExisted() {
    assertEquals(
        Instant.parse("2026-05-31T12:30:00Z"),
        PlanTermsCalendar.effective(
            Instant.parse("2026-01-01T12:30:00Z"),
            30 * 86400L,
            false,
            31,
            LocalTime.of(12, 30),
            Instant.parse("2026-05-31T12:30:00Z")));
  }
}
