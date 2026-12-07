package ru.taska.billing;

import java.time.*;
import java.time.temporal.ChronoUnit;
import java.util.*;
import org.springframework.r2dbc.core.DatabaseClient;
import reactor.core.publisher.*;
import ru.taska.api.b2b.v1.NotificationAdmission;
import ru.taska.exception.DomainStatus;
import ru.taska.r2dbc.TenantTransactionExecutor;
import tools.jackson.databind.json.JsonMapper;

/**
 * Tenant effects only. Every callback runs on one verified RLS connection under subscription lock.
 */
public final class PlanTermsStore {
  public record Pending(UUID tenant, UUID id) {}

  private final TenantTransactionExecutor tx;
  private final SubscriptionStore subscriptions;
  private final Clock clock;
  private final long warningSeconds;
  private static final JsonMapper JSON = JsonMapper.builder().build();

  public PlanTermsStore(SubscriptionStore subscriptions, Clock clock, int warningDays) {
    if (warningDays < 1 || warningDays > 365)
      throw new IllegalArgumentException("Invalid catalog warning period");
    this.subscriptions = subscriptions;
    this.tx = subscriptions.transactions();
    this.clock = clock;
    warningSeconds = warningDays * 86400L;
  }

  private Instant now() {
    return clock.instant().truncatedTo(ChronoUnit.MICROS);
  }

  private static OffsetDateTime at(Instant time) {
    return time.atOffset(ZoneOffset.UTC);
  }

  Mono<List<Pending>> prepare(UUID tenant) {
    return tx.execute(
        db ->
            subscriptions
                .lock(db, tenant)
                .then(applyAndSnapshot(db, tenant))
                .then(
                    db.sql(
"""
INSERT INTO taska.change_notices(id,tenant_id,new_plan_version_id,previous_plan_version_id,warning_seconds)
SELECT gen_random_uuid(),s.tenant_id,p.id,current.id,:warning
FROM taska.subscriptions s
JOIN taska.catalog_plan_versions current ON current.id=s.selected_plan_version_id
JOIN taska.catalog_plan_versions p ON p.plan_code=current.plan_code AND p.version>current.version
WHERE s.tenant_id=:t AND p.published_at IS NOT NULL AND p.published_at>s.created_at
ON CONFLICT(tenant_id,new_plan_version_id) DO NOTHING
""")
                        .bind("t", tenant)
                        .bind("warning", warningSeconds)
                        .fetch()
                        .rowsUpdated())
                .thenMany(
                    db.sql(
                            "SELECT n.id FROM taska.change_notices n JOIN"
                                + " taska.catalog_plan_versions p ON p.id=n.new_plan_version_id"
                                + " WHERE n.tenant_id=:t AND n.state='PENDING_INBOX' ORDER BY"
                                + " p.version,n.id LIMIT 5")
                        .bind("t", tenant)
                        .map((r, m) -> new Pending(tenant, r.get("id", UUID.class)))
                        .all())
                .collectList());
  }

  Mono<Void> receipt(Pending notice, NotificationAdmission receipt) {
    return Mono.defer(
        () -> {
          if (!notice.id().toString().equals(receipt.getEventId())
              || receipt.getInboxCreated() != 1
              || receipt.getDeliveryRequestsCreated() < 1
              || !receipt.hasMandatoryInboxId()
              || !receipt.hasInboxCreatedAt())
            return Mono.error(
                CatalogErrors.fail(DomainStatus.UNAVAILABLE, "MANDATORY_INBOX_RECEIPT_REQUIRED"));
          UUID inbox =
              ru.taska.security.tenant.PlanTermsAuthority.uuid(receipt.getMandatoryInboxId());
          Instant created =
              Instant.parse(receipt.getInboxCreatedAt()).truncatedTo(ChronoUnit.MICROS);
          if (created.isAfter(now().plusSeconds(30)))
            return Mono.error(CatalogErrors.fail(DomainStatus.UNAVAILABLE, "INVALID_INBOX_CLOCK"));
          return tx.execute(
              db ->
                  lockWithAnchor(db, notice.tenant())
                      .flatMap(
                          subscription ->
                              db.sql(
                                      "SELECT n.*,c.kind FROM taska.change_notices n JOIN"
                                          + " taska.catalog_plan_versions p ON"
                                          + " p.id=n.new_plan_version_id JOIN taska.catalog_plans c"
                                          + " USING(plan_code) WHERE n.tenant_id=:t AND n.id=:id"
                                          + " FOR UPDATE OF n")
                                  .bind("t", notice.tenant())
                                  .bind("id", notice.id())
                                  .fetch()
                                  .one()
                                  .switchIfEmpty(
                                      Mono.error(
                                          CatalogErrors.fail(
                                              DomainStatus.NOT_FOUND, "NOTICE_NOT_FOUND")))
                                  .flatMap(
                                      row -> {
                                        if (row.get("inbox_created_at") != null) {
                                          if (!inbox.equals(row.get("mandatory_inbox_id"))
                                              || !created.equals(
                                                  ((OffsetDateTime) row.get("inbox_created_at"))
                                                      .toInstant()))
                                            return Mono.error(
                                                CatalogErrors.fail(
                                                    DomainStatus.ALREADY_EXISTS,
                                                    "IDEMPOTENCY_CONFLICT"));
                                          return Mono.<Void>empty();
                                        }
                                        if (!"PENDING_INBOX".equals(row.get("state")))
                                          return Mono.<Void>empty();
                                        Instant effective = effective(row, subscription, created);
                                        var update =
                                            db.sql(
                                                    "UPDATE taska.change_notices SET"
                                                        + " mandatory_inbox_id=:inbox,inbox_created_at=:created,effective_at=:effective,state='NOTICE_CREATED'"
                                                        + " WHERE tenant_id=:t AND id=:id AND"
                                                        + " state='PENDING_INBOX'")
                                                .bind("t", notice.tenant())
                                                .bind("id", notice.id())
                                                .bind("inbox", inbox)
                                                .bind("created", at(created));
                                        update =
                                            effective == null
                                                ? update.bindNull("effective", OffsetDateTime.class)
                                                : update.bind("effective", at(effective));
                                        return update.fetch().rowsUpdated().then();
                                      }))
                      .then(applyAndSnapshot(db, notice.tenant())));
        });
  }

  Mono<Void> refresh(UUID tenant) {
    return tx.execute(db -> subscriptions.lock(db, tenant).then(applyAndSnapshot(db, tenant)));
  }

  private Mono<Void> applyAndSnapshot(DatabaseClient db, UUID tenant) {
    return subscriptions.entitlements().refreshSnapshot(db, tenant).then();
  }

  private Mono<Map<String, Object>> lockWithAnchor(DatabaseClient db, UUID tenant) {
    return subscriptions
        .lock(db, tenant)
        .flatMap(
            subscription ->
                db.sql(
                        "SELECT min(starts_at) AS anchor_origin FROM taska.subscription_periods"
                            + " WHERE tenant_id=:t")
                    .bind("t", tenant)
                    .fetch()
                    .one()
                    .map(
                        row -> {
                          var result = new HashMap<String, Object>(subscription);
                          result.put("anchor_origin", row.get("anchor_origin"));
                          return result;
                        }));
  }

  private static Instant effective(
      Map<String, Object> notice, Map<String, Object> subscription, Instant created) {
    return PlanTermsCalendar.effective(
        created,
        ((Number) notice.get("warning_seconds")).longValue(),
        "FREE".equals(notice.get("kind")),
        subscription.get("anchor_day") == null
            ? null
            : ((Number) subscription.get("anchor_day")).intValue(),
        (LocalTime) subscription.get("anchor_time_utc"),
        subscription.get("anchor_origin") == null
            ? null
            : ((OffsetDateTime) subscription.get("anchor_origin")).toInstant());
  }

  static Mono<ru.taska.api.b2b.v1.PlanTermsNotice> announcement(DatabaseClient db, UUID tenant) {
    return db.sql(
            "SELECT p.*,c.kind,n.id AS notice_id,n.state AS"
                + " notice_state,n.inbox_created_at,n.effective_at,n.warning_seconds FROM"
                + " taska.change_notices n JOIN taska.catalog_plan_versions p ON"
                + " p.id=n.new_plan_version_id JOIN taska.catalog_plans c USING(plan_code) WHERE"
                + " n.tenant_id=:t AND n.state IN ('PENDING_INBOX','NOTICE_CREATED') ORDER BY"
                + " n.effective_at NULLS LAST,p.version LIMIT 1")
        .bind("t", tenant)
        .fetch()
        .one()
        .map(
            row -> {
              var out =
                  ru.taska.api.b2b.v1.PlanTermsNotice.newBuilder()
                      .setId(row.get("notice_id").toString())
                      .setSource(
                          ru.taska.api.b2b.v1.PlanTermsNotice.SourceValue.SOURCE_CATALOG_NOTICE)
                      .setPlan(CatalogPlanViews.map(row))
                      .setWarningSeconds(((Number) row.get("warning_seconds")).longValue())
                      .setState(
                          ru.taska.api.b2b.v1.PlanTermsNotice.StateValue.valueOf(
                              "STATE_" + row.get("notice_state")));
              if (row.get("inbox_created_at") != null)
                out.setInboxCreatedAt(
                    ((OffsetDateTime) row.get("inbox_created_at")).toInstant().toString());
              if (row.get("effective_at") != null)
                out.setEffectiveAt(
                    ((OffsetDateTime) row.get("effective_at")).toInstant().toString());
              return out.build();
            });
  }

  /**
   * A future-period invoice uses confirmed announced terms; an existing assignment stays frozen.
   */
  static Mono<UUID> renewalPlan(DatabaseClient db, UUID tenant, UUID periodPlan, Instant startsAt) {
    return db.sql(
            "SELECT COALESCE((SELECT candidate.id FROM taska.change_notices n JOIN"
                + " taska.catalog_plan_versions candidate ON candidate.id=n.new_plan_version_id"
                + " WHERE n.tenant_id=:t AND n.state IN ('NOTICE_CREATED','APPLIED') AND"
                + " n.effective_at<=:at AND candidate.plan_code=base.plan_code AND"
                + " candidate.version>base.version ORDER BY candidate.version DESC LIMIT"
                + " 1),base.id) AS id FROM taska.catalog_plan_versions base WHERE base.id=:plan")
        .bind("t", tenant)
        .bind("at", at(startsAt))
        .bind("plan", periodPlan)
        .map((r, m) -> r.get("id", UUID.class))
        .one();
  }

  /** A verified old invoice must not roll the current automatic catalog selection backwards. */
  static Mono<UUID> coverageSelection(DatabaseClient db, UUID tenant, UUID invoicePlan) {
    return db.sql(
            "SELECT CASE WHEN selected.plan_code=billed.plan_code AND"
                + " selected.version>billed.version AND EXISTS(SELECT 1 FROM taska.change_notices n"
                + " WHERE n.tenant_id=s.tenant_id AND n.state='APPLIED' AND"
                + " n.new_plan_version_id=selected.id) THEN selected.id ELSE billed.id END AS id"
                + " FROM taska.subscriptions s JOIN taska.catalog_plan_versions selected ON"
                + " selected.id=s.selected_plan_version_id JOIN taska.catalog_plan_versions billed"
                + " ON billed.id=:plan WHERE s.tenant_id=:t")
        .bind("t", tenant)
        .bind("plan", invoicePlan)
        .map((r, m) -> r.get("id", UUID.class))
        .one();
  }

  /** Safe for an authorized read refresh as well as a job. No network or new notice admission. */
  static Mono<Boolean> applyDue(DatabaseClient db, UUID tenant, Instant now) {
    return selectedState(db, tenant)
        .flatMap(subscription -> completedPaidSelection(db, tenant, subscription, now))
        .flatMap(
            subscription -> {
              String code = subscription.get("plan_code").toString();
              long version = ((Number) subscription.get("plan_version")).longValue();
              return supersede(db, tenant, code, version)
                  .thenMany(
                      db.sql(
                              "SELECT n.*,c.kind FROM taska.change_notices n JOIN"
                                  + " taska.catalog_plan_versions p ON p.id=n.new_plan_version_id"
                                  + " JOIN taska.catalog_plans c USING(plan_code) WHERE"
                                  + " n.tenant_id=:t AND n.state='NOTICE_CREATED' AND"
                                  + " n.effective_at IS NULL ORDER BY p.version LIMIT 100")
                          .bind("t", tenant)
                          .fetch()
                          .all())
                  .concatMap(
                      row -> {
                        Instant effective =
                            effective(
                                row,
                                subscription,
                                ((OffsetDateTime) row.get("inbox_created_at")).toInstant());
                        if (effective == null) return Mono.empty();
                        return db.sql(
                                "UPDATE taska.change_notices SET effective_at=:at WHERE"
                                    + " tenant_id=:t AND id=:id AND effective_at IS NULL AND"
                                    + " state='NOTICE_CREATED'")
                            .bind("t", tenant)
                            .bind("id", row.get("id"))
                            .bind("at", at(effective))
                            .fetch()
                            .rowsUpdated();
                      })
                  .then(
                      db.sql(
"""
SELECT p.*,n.id AS notice_id,(to_jsonb(p)||jsonb_build_object('kind',c.kind))::text AS snapshot
FROM taska.change_notices n JOIN taska.catalog_plan_versions p ON p.id=n.new_plan_version_id
JOIN taska.catalog_plans c USING(plan_code)
WHERE n.tenant_id=:t AND n.state='NOTICE_CREATED' AND n.effective_at<=:now
AND p.plan_code=:code AND p.version>:version ORDER BY p.version DESC LIMIT 1 FOR UPDATE OF n
""")
                          .bind("t", tenant)
                          .bind("now", at(now))
                          .bind("code", code)
                          .bind("version", version)
                          .fetch()
                          .one())
                  .flatMap(target -> apply(db, tenant, target, now))
                  .defaultIfEmpty(false);
            })
        .defaultIfEmpty(false);
  }

  private static Mono<Map<String, Object>> selectedState(DatabaseClient db, UUID tenant) {
    return db.sql(
            "SELECT s.*,(SELECT min(starts_at) FROM taska.subscription_periods WHERE"
                + " tenant_id=s.tenant_id) AS anchor_origin,p.plan_code,p.version AS plan_version"
                + " FROM taska.subscriptions s JOIN taska.catalog_plan_versions p ON"
                + " p.id=s.selected_plan_version_id WHERE s.tenant_id=:t FOR UPDATE OF s")
        .bind("t", tenant)
        .fetch()
        .one();
  }

  /**
   * A granted scheduled period is already effective in the public view. Materialize its selector
   * before discovering/applying catalog notices, without another business operation, version
   * transition, receipt or event. Never overwrite an active voluntary intent or newer applied
   * same-code terms. The caller already holds the subscription lock.
   */
  private static Mono<Map<String, Object>> completedPaidSelection(
      DatabaseClient db, UUID tenant, Map<String, Object> subscription, Instant now) {
    if (subscription.get("active_plan_change_id") != null
        || subscription.get("next_plan_version_id") == null
        || subscription.get("next_effective_at") == null
        || ((OffsetDateTime) subscription.get("next_effective_at")).toInstant().isAfter(now))
      return Mono.just(subscription);
    return db.sql(
"""
UPDATE taska.subscriptions s SET selected_plan_version_id=p.plan_version_id,
 selected_terms_snapshot=p.terms_snapshot,updated_at=:now
FROM taska.subscription_periods p,taska.catalog_plan_versions current,
 taska.catalog_plan_versions target
WHERE s.tenant_id=:t AND p.tenant_id=s.tenant_id AND p.status='GRANTED'
 AND p.starts_at<=:now AND p.ends_at>:now
 AND s.active_plan_change_id IS NULL AND s.next_plan_version_id=p.plan_version_id
 AND s.next_effective_at<=:now AND current.id=s.selected_plan_version_id
 AND target.id=p.plan_version_id
 AND (target.plan_code<>current.plan_code OR target.version>current.version)
""")
        .bind("t", tenant)
        .bind("now", at(now))
        .fetch()
        .rowsUpdated()
        .flatMap(n -> n > 0 ? selectedState(db, tenant) : Mono.just(subscription));
  }

  private static Mono<Void> supersede(DatabaseClient db, UUID tenant, String code, long version) {
    return db.sql(
            "UPDATE taska.change_notices n SET state='SUPERSEDED' FROM taska.catalog_plan_versions"
                + " p WHERE n.tenant_id=:t AND n.new_plan_version_id=p.id AND n.state IN"
                + " ('PENDING_INBOX','NOTICE_CREATED') AND (p.plan_code<>:code OR"
                + " p.version<=:version)")
        .bind("t", tenant)
        .bind("code", code)
        .bind("version", version)
        .fetch()
        .rowsUpdated()
        .then();
  }

  private static Mono<Boolean> apply(
      DatabaseClient db, UUID tenant, Map<String, Object> target, Instant now) {
    UUID plan = (UUID) target.get("id"), notice = (UUID) target.get("notice_id");
    return db.sql(
            "UPDATE taska.subscriptions SET"
                + " selected_plan_version_id=:plan,selected_terms_snapshot=CAST(:snapshot AS"
                + " jsonb),version=version+1,updated_at=:now WHERE tenant_id=:t RETURNING version")
        .bind("t", tenant)
        .bind("plan", plan)
        .bind("snapshot", target.get("snapshot"))
        .bind("now", at(now))
        .map((r, m) -> r.get("version", Long.class))
        .one()
        .flatMap(
            subscriptionVersion ->
                db.sql(
                        "UPDATE taska.change_notices SET state='APPLIED',applied_at=:now WHERE"
                            + " tenant_id=:t AND id=:id AND state='NOTICE_CREATED'")
                    .bind("t", tenant)
                    .bind("id", notice)
                    .bind("now", at(now))
                    .fetch()
                    .rowsUpdated()
                    .then(
                        db.sql(
                                "INSERT INTO"
                                    + " taska.outbox_events(id,tenant_id,aggregate_type,aggregate_id,aggregate_version,event_type,schema_version,payload,operation_id,status,created_at)"
                                    + " VALUES(:id,:t,'Subscription',:t,:v,'SubscriptionPlanTermsChanged',1,CAST(:payload"
                                    + " AS jsonb),:notice,'NEW',:now)")
                            .bind("id", UUID.randomUUID())
                            .bind("t", tenant)
                            .bind("v", subscriptionVersion)
                            .bind(
                                "payload",
                                JSON.writeValueAsString(
                                    Map.of(
                                        "tenantId",
                                        tenant.toString(),
                                        "planVersionId",
                                        plan.toString(),
                                        "noticeId",
                                        notice.toString())))
                            .bind("notice", notice)
                            .bind("now", at(now))
                            .fetch()
                            .rowsUpdated())
                    .then(
                        supersede(
                            db,
                            tenant,
                            target.get("plan_code").toString(),
                            ((Number) target.get("version")).longValue())))
        .thenReturn(true);
  }
}
