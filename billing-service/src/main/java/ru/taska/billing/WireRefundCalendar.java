package ru.taska.billing;

import static ru.taska.billing.CatalogErrors.fail;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.*;
import java.util.*;
import org.springframework.r2dbc.core.DatabaseClient;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.exception.DomainStatus;

/** The SLA is frozen only once, when an operator verifies complete return instructions. */
final class WireRefundCalendar {
  static final String POLICY = "WIRE_RETURN_ES_V1";
  static final ZoneId MADRID = ZoneId.of("Europe/Madrid");

  static String digest(LocalDate start, LocalDate end, Collection<LocalDate> holidays) {
    try {
      var dates = new TreeSet<>(holidays).stream().map(LocalDate::toString).toList();
      var raw = POLICY + "\n" + start + "\n" + end + "\n" + String.join("\n", dates);
      return HexFormat.of()
          .formatHex(
              MessageDigest.getInstance("SHA-256").digest(raw.getBytes(StandardCharsets.US_ASCII)));
    } catch (java.security.NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }

  static Instant resolve(LocalDateTime local) {
    var transition = MADRID.getRules().getTransition(local);
    if (transition != null && transition.isGap()) return transition.getInstant();
    return local.atZone(MADRID).withLaterOffsetAtOverlap().toInstant();
  }

  static Instant deadline(
      Instant evidence, LocalDate from, LocalDate until, Set<LocalDate> holidays) {
    var local = evidence.atZone(MADRID);
    LocalDate day = local.toLocalDate();
    if (day.isBefore(from)) throw unavailable();
    for (int i = 0; i < 5; ) {
      day = day.plusDays(1);
      if (day.isAfter(until)) throw unavailable();
      if (day.getDayOfWeek().getValue() <= 5 && !holidays.contains(day)) i++;
    }
    return resolve(day.atTime(local.toLocalTime()));
  }

  static ru.taska.exception.DomainException unavailable() {
    return fail(DomainStatus.UNAVAILABLE, "POLICY_NOT_CONFIGURED");
  }

  static Mono<Refund> freeze(
      DatabaseClient db,
      Refund r,
      MerchantConfigurationSnapshot profile,
      String environment,
      Instant now) {
    if (r.hasEvidenceCompletedAt()) return Mono.just(r);
    var c = profile.getConfiguration();
    var b = c.getBank();
    boolean live = "LIVE".equals(environment);
    if (!POLICY.equals(b.getCalendarId())
        || !c.getEnvironment().name().equals("COMMERCIAL_ENVIRONMENT_" + environment)
        || (live && (!b.getCalendarVerified() || b.getFixtureCalendar())))
      return Mono.error(unavailable());
    return db.sql(
            """
            SELECT valid_from,valid_until,holidays FROM taska.wire_refund_calendars
             WHERE environment=:env AND calendar_version=:v AND digest=:digest
            """)
        .bind("env", environment)
        .bind("v", b.getCalendarVersion())
        .bind("digest", b.getCalendarDigest())
        .map(
            (row, metadata) -> {
              var from = row.get("valid_from", LocalDate.class);
              var until = row.get("valid_until", LocalDate.class);
              var holidays = new HashSet<>(Arrays.asList(row.get("holidays", LocalDate[].class)));
              if (!digest(from, until, holidays).equals(b.getCalendarDigest())) throw unavailable();
              var due = deadline(now, from, until, holidays).toString();
              var snapshot =
                  RefundSlaSnapshot.newBuilder()
                      .setBusinessDays(5)
                      .setTimezone(MADRID.getId())
                      .setFeeBearer(RefundSlaSnapshot.FeeBearerValue.FEE_BEARER_TASKA)
                      .setCalendarDigest(b.getCalendarDigest())
                      .setExcludeEvidenceDate(true)
                      .setCountingRule(
                          RefundSlaSnapshot.CountingRuleValue
                              .COUNTING_RULE_T_PLUS_5_BUSINESS_DATES_SAME_LOCAL_TIME)
                      .setDstGapRule(
                          RefundSlaSnapshot.DstGapRuleValue.DST_GAP_RULE_NEXT_VALID_INSTANT)
                      .setDstOverlapRule(
                          RefundSlaSnapshot.DstOverlapRuleValue.DST_OVERLAP_RULE_LATER_OFFSET);
              return r.toBuilder()
                  .setCalendarVersion(b.getCalendarVersion())
                  .setBusinessCalendarId(POLICY)
                  .setSlaPolicyVersion(POLICY)
                  .setEvidenceCompletedAt(now.toString())
                  .setAwaitingEvidence(false)
                  .setSlaSnapshot(snapshot)
                  .setDecisionDueAt(due)
                  .setSendDueAt(due)
                  .build();
            })
        .one()
        .switchIfEmpty(Mono.error(unavailable()));
  }
}
