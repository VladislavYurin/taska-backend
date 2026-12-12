package ru.taska.billing;

import static ru.taska.billing.CatalogErrors.fail;

import java.nio.charset.StandardCharsets;
import java.security.*;
import java.time.*;
import java.time.zone.ZoneRulesProvider;
import java.util.*;
import ru.taska.exception.DomainStatus;

/** An explicit, digest-pinned seller calendar. No synthetic fallback for a missing year. */
final class WireReturnCalendar {
  static final String POLICY = "WIRE_RETURN_ES_V1";
  static final String RULES =
      "5|TASKA|T_PLUS_5_BUSINESS_DATES_SAME_LOCAL_TIME|Europe/Madrid|EXCLUDE_EVIDENCE_DATE|NEXT_VALID_INSTANT|LATER_OFFSET";
  static final ZoneId MADRID = ZoneId.of("Europe/Madrid");
  private final String dates;
  private final String digest;

  WireReturnCalendar(String dates, String digest) {
    this.dates = dates;
    this.digest = digest;
  }

  record Snapshot(
      String id, String version, String tzdb, byte[] calendarHash, byte[] hash, Instant deadline) {}

  Snapshot snapshot(Instant completed, FinancialLedgerDependencies.Environment environment) {
    try {
      if (!digest.matches("[a-f0-9]{64}")
          || !MessageDigest.isEqual(HexFormat.of().parseHex(digest), sha(dates)))
        throw new IllegalArgumentException();
      String[] fields = dates.split("\\|", -1);
      if (fields.length != 7
          || !POLICY.equals(fields[0])
          || !environment.name().equals(fields[1])
          || !fields[2].matches("[A-Za-z0-9_.-]{1,80}")
          || !fields[3].matches("[A-Za-z0-9_.-]{1,80}")) throw new IllegalArgumentException();
      var start = LocalDate.parse(fields[4]);
      var end = LocalDate.parse(fields[5]);
      var closed = new HashSet<LocalDate>();
      for (String day : fields[6].split(",", -1)) {
        var d = LocalDate.parse(day);
        if (d.isBefore(start) || d.isAfter(end) || !closed.add(d))
          throw new IllegalArgumentException();
      }
      var received = completed.atZone(MADRID);
      var date = received.toLocalDate();
      if (date.isBefore(start)) throw new IllegalArgumentException();
      for (int remaining = 5; remaining > 0; ) {
        date = date.plusDays(1);
        if (date.isAfter(end)) throw new IllegalArgumentException();
        if (date.getDayOfWeek().getValue() <= 5 && !closed.contains(date)) remaining--;
      }
      var due = resolve(date.atTime(received.toLocalTime()));
      var tzdb = ZoneRulesProvider.getVersions(MADRID.getId()).lastKey();
      String snapshot = RULES + "|" + dates + "|" + tzdb + "|" + completed + "|" + due;
      return new Snapshot(fields[2], fields[3], tzdb, sha(dates), sha(snapshot), due);
    } catch (RuntimeException malformed) {
      throw fail(DomainStatus.FAILED_PRECONDITION, "POLICY_NOT_CONFIGURED");
    }
  }

  static Instant resolve(LocalDateTime local) {
    var transition = MADRID.getRules().getTransition(local);
    if (transition != null && transition.isGap()) return transition.getInstant();
    return local.atZone(MADRID).withLaterOffsetAtOverlap().toInstant();
  }

  static byte[] sha(String value) {
    try {
      return MessageDigest.getInstance("SHA-256").digest(value.getBytes(StandardCharsets.UTF_8));
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }
}
