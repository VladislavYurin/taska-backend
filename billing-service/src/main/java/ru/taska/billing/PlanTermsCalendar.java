package ru.taska.billing;

import java.time.*;

/** An immutable notice uses full UTC days; paid boundaries retain the original monthly anchor. */
public final class PlanTermsCalendar {
  private PlanTermsCalendar() {}

  public static Instant effective(
      Instant inboxCreatedAt,
      long warningSeconds,
      boolean free,
      Integer anchorDay,
      LocalTime anchorTimeUtc) {
    return effective(inboxCreatedAt, warningSeconds, free, anchorDay, anchorTimeUtc, null);
  }

  public static Instant effective(
      Instant inboxCreatedAt,
      long warningSeconds,
      boolean free,
      Integer anchorDay,
      LocalTime anchorTimeUtc,
      Instant firstPaidBoundary) {
    if (inboxCreatedAt == null || warningSeconds < 86400 || warningSeconds > 31536000)
      throw CatalogErrors.invalid();
    Instant eligible = inboxCreatedAt.plusSeconds(warningSeconds);
    if (free) return eligible;
    if (firstPaidBoundary != null && eligible.isBefore(firstPaidBoundary))
      eligible = firstPaidBoundary;
    if (anchorDay == null || anchorTimeUtc == null) return null;
    var anchor = new SubscriptionCalendar.Anchor(anchorDay, anchorTimeUtc);
    var month = YearMonth.from(eligible.atOffset(ZoneOffset.UTC));
    Instant boundary = at(month, anchor);
    return boundary.isBefore(eligible) ? at(month.plusMonths(1), anchor) : boundary;
  }

  private static Instant at(YearMonth month, SubscriptionCalendar.Anchor anchor) {
    return month
        .atDay(Math.min(anchor.day(), month.lengthOfMonth()))
        .atTime(anchor.timeUtc())
        .toInstant(ZoneOffset.UTC);
  }
}
