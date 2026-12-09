package ru.taska.issuestorage;

import io.r2dbc.spi.Row;
import java.time.Clock;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Function;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.r2dbc.core.DatabaseClient;
import reactor.core.publisher.Mono;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.r2dbc.TenantTransactionExecutor;
import ru.taska.security.tenant.VerifiedTenantContext;
import tools.jackson.databind.ObjectMapper;

/** Связь и эффекты обеих задач коммитятся вместе; сетевых вызовов внутри транзакции нет. */
public final class TenantIssueLinkStore {
  public record Endpoint(
      UUID id,
      UUID project,
      int version,
      String key,
      String summary,
      String status,
      OffsetDateTime deleted) {}

  public record Link(
      UUID id,
      UUID project,
      UUID source,
      UUID target,
      String type,
      UUID creator,
      OffsetDateTime created,
      OffsetDateTime deleted) {
    UUID other(UUID issue) {
      return source.equals(issue) ? target : source;
    }
  }

  public record View(Link link, Endpoint target) {}

  private final TenantTransactionExecutor tx;
  private final ObjectMapper json;
  private final Clock clock;

  public TenantIssueLinkStore(TenantTransactionExecutor tx, ObjectMapper json, Clock clock) {
    this.tx = tx;
    this.json = json;
    this.clock = clock;
  }

  private <T> Mono<T> read(Function<Session, Mono<T>> work) {
    return VerifiedTenantContext.current()
        .flatMap(c -> tx.execute(db -> work.apply(new Session(db, c))));
  }

  public Mono<Endpoint> issue(UUID id, boolean includeDeleted) {
    return read(s -> s.issue(id, includeDeleted));
  }

  public Mono<Link> link(UUID id, UUID issue) {
    return read(s -> s.link(id, issue));
  }

  private <T> Mono<T> allowed(
      List<TenantIssueAccess.Permit> permits, Function<Session, Mono<T>> work) {
    return VerifiedTenantContext.current()
        .flatMap(
            c -> {
              var tenant = UUID.fromString(c.tenantId());
              Runnable check =
                  () -> permits.forEach(p -> p.check(tenant, c.actorId(), c.action(), p.project()));
              check.run();
              return tx.execute(
                  db -> {
                    check.run();
                    var s = new Session(db, c);
                    return work.apply(s)
                        .flatMap(
                            value -> {
                              check.run();
                              // Все разрешения относятся к одному проекту: один аудит на команду
                              // достаточен.
                              var audit =
                                  permits.stream()
                                      .filter(TenantIssueAccess.Permit::auditRequired)
                                      .findFirst();
                              return audit.map(s::audit).orElseGet(Mono::empty).thenReturn(value);
                            })
                        .doOnNext(value -> check.run());
                  });
            });
  }

  public Mono<Link> create(
      TenantIssueAccess.Permit source,
      TenantIssueAccess.Permit target,
      UUID sourceId,
      UUID targetId,
      String type) {
    if (!source.project().equals(target.project())) return Mono.error(missing());
    return allowed(
            List.of(source, target),
            s ->
                s.lockPair(sourceId, targetId, source.project(), false)
                    .flatMap(
                        pair ->
                            s.db
                                .sql(
                                    "INSERT INTO"
                                        + " taska.issue_links(tenant_id,project_id,source_issue_id,target_issue_id,link_type,created_by)"
                                        + " VALUES(:t,:p,:s,:d,:type,:a) RETURNING *")
                                .bind("t", s.tenant)
                                .bind("p", source.project())
                                .bind("s", sourceId)
                                .bind("d", targetId)
                                .bind("type", type)
                                .bind("a", s.actor)
                                .map((r, m) -> link(r))
                                .one()
                                .flatMap(
                                    link ->
                                        s.effects(pair, link, "LINK_CREATED").thenReturn(link))))
        .onErrorMap(
            DuplicateKeyException.class,
            e ->
                new DomainException(
                    DomainStatus.ALREADY_EXISTS,
                    "ISSUE_LINK_EXISTS",
                    Map.of("code", "ISSUE_LINK_EXISTS")));
  }

  public Mono<Link> delete(
      TenantIssueAccess.Permit source, TenantIssueAccess.Permit target, Link expected) {
    if (!source.project().equals(target.project()) || !source.project().equals(expected.project()))
      return Mono.error(missing());
    return allowed(
        List.of(source, target),
        s ->
            s.lockPair(expected.source(), expected.target(), source.project(), true)
                .flatMap(
                    pair ->
                        s.db
                            .sql(
                                "UPDATE taska.issue_links SET deleted_at=:now WHERE tenant_id=:t"
                                    + " AND project_id=:p AND id=:id AND source_issue_id=:s AND"
                                    + " target_issue_id=:d AND deleted_at IS NULL RETURNING *")
                            .bind("now", OffsetDateTime.now(clock))
                            .bind("t", s.tenant)
                            .bind("p", source.project())
                            .bind("id", expected.id())
                            .bind("s", expected.source())
                            .bind("d", expected.target())
                            .map((r, m) -> link(r))
                            .one()
                            .switchIfEmpty(Mono.error(missing()))
                            .flatMap(
                                link -> s.effects(pair, link, "LINK_DELETED").thenReturn(link))));
  }

  public Mono<List<View>> list(TenantIssueAccess.Permit permit, UUID issue) {
    return allowed(
        List.of(permit),
        s ->
            s.issue(issue, false)
                .filter(i -> i.project().equals(permit.project()))
                .switchIfEmpty(Mono.error(missing()))
                .thenMany(
                    s.db
                        .sql(
                            """
                            SELECT l.*, o.id other_id,o.version other_version,o.issue_key other_key,
                                   o.summary other_summary,o.status_key other_status
                            FROM taska.issue_links l
                            JOIN taska.issues a ON a.tenant_id=l.tenant_id AND a.project_id=l.project_id AND a.id=l.source_issue_id AND a.deleted_at IS NULL
                            JOIN taska.issues b ON b.tenant_id=l.tenant_id AND b.project_id=l.project_id AND b.id=l.target_issue_id AND b.deleted_at IS NULL
                            JOIN taska.issues o ON o.tenant_id=l.tenant_id AND o.project_id=l.project_id
                              AND o.id=CASE WHEN l.source_issue_id=:i THEN l.target_issue_id ELSE l.source_issue_id END
                            WHERE l.tenant_id=:t AND l.project_id=:p AND l.deleted_at IS NULL
                              AND (l.source_issue_id=:i OR l.target_issue_id=:i)
                            ORDER BY l.created_at,l.id
                            """)
                        .bind("t", s.tenant)
                        .bind("p", permit.project())
                        .bind("i", issue)
                        .map(
                            (r, m) ->
                                new View(
                                    link(r),
                                    new Endpoint(
                                        r.get("other_id", UUID.class),
                                        permit.project(),
                                        r.get("other_version", Integer.class),
                                        r.get("other_key", String.class),
                                        r.get("other_summary", String.class),
                                        r.get("other_status", String.class),
                                        null)))
                        .all())
                .collectList());
  }

  private final class Session {
    final DatabaseClient db;
    final UUID tenant, actor;
    final VerifiedTenantContext context;

    Session(DatabaseClient db, VerifiedTenantContext c) {
      this.db = db;
      context = c;
      tenant = UUID.fromString(c.tenantId());
      actor = UUID.fromString(c.actorId());
    }

    Mono<Endpoint> issue(UUID id, boolean deleted) {
      return db.sql(
              "SELECT * FROM taska.issues WHERE tenant_id=:t AND id=:i"
                  + (deleted ? "" : " AND deleted_at IS NULL"))
          .bind("t", tenant)
          .bind("i", id)
          .map((r, m) -> endpoint(r))
          .one()
          .switchIfEmpty(Mono.error(missing()));
    }

    Mono<Link> link(UUID id, UUID issue) {
      return db.sql(
              "SELECT * FROM taska.issue_links WHERE tenant_id=:t AND id=:id AND deleted_at IS NULL"
                  + " AND (source_issue_id=:i OR target_issue_id=:i)")
          .bind("t", tenant)
          .bind("id", id)
          .bind("i", issue)
          .map((r, m) -> TenantIssueLinkStore.link(r))
          .one()
          .switchIfEmpty(Mono.error(missing()));
    }

    Mono<List<Endpoint>> lockPair(UUID source, UUID target, UUID project, boolean deleted) {
      return db.sql(
              "SELECT * FROM taska.issues WHERE tenant_id=:t AND project_id=:p AND id IN (:s,:d)"
                  + " ORDER BY id FOR UPDATE")
          .bind("t", tenant)
          .bind("p", project)
          .bind("s", source)
          .bind("d", target)
          .map((r, m) -> endpoint(r))
          .all()
          .collectList()
          .filter(
              rows ->
                  rows.size() == 2 && (deleted || rows.stream().allMatch(i -> i.deleted() == null)))
          .switchIfEmpty(Mono.error(missing()));
    }

    Mono<Void> effects(List<Endpoint> pair, Link link, String event) {
      return reactor.core.publisher.Flux.fromIterable(pair)
          .concatMap(issue -> effect(issue, link, event))
          .then();
    }

    Mono<Void> effect(Endpoint issue, Link link, String event) {
      var payload =
          json.writeValueAsString(
              json.createObjectNode()
                  .put("issueId", issue.id().toString())
                  .put("projectId", issue.project().toString())
                  .put("linkId", link.id().toString())
                  .put("sourceIssueId", link.source().toString())
                  .put("targetIssueId", link.target().toString())
                  .put("linkType", link.type())
                  .put("actorUserId", actor.toString())
                  .put("operation", event)
                  .put("version", issue.version() + 1));
      var now = OffsetDateTime.now(clock);
      return db.sql(
              "UPDATE taska.issues SET version=version+1,updated_at=:now WHERE tenant_id=:t AND"
                  + " id=:i AND version=:v")
          .bind("now", now)
          .bind("t", tenant)
          .bind("i", issue.id())
          .bind("v", issue.version())
          .fetch()
          .rowsUpdated()
          .flatMap(
              n ->
                  n == 1
                      ? Mono.empty()
                      : Mono.error(
                          new DomainException(
                              DomainStatus.ABORTED,
                              "VERSION_CONFLICT",
                              Map.of("code", "VERSION_CONFLICT"))))
          .then(
              db.sql(
                      "INSERT INTO"
                          + " taska.issue_history(tenant_id,issue_id,event_type,actor_user_id,occurred_at,payload)"
                          + " VALUES(:t,:i,:e,:a,:now,CAST(:body AS jsonb))")
                  .bind("t", tenant)
                  .bind("i", issue.id())
                  .bind("e", event)
                  .bind("a", actor)
                  .bind("now", now)
                  .bind("body", payload)
                  .then())
          .then(
              db.sql(
                      "INSERT INTO"
                          + " taska.outbox_events(tenant_id,aggregate_type,aggregate_id,event_type,payload,scope_kind,aggregate_version,schema_version,request_id)"
                          + " VALUES(:t,'ISSUE',:i,:e,CAST(:body AS jsonb),'TENANT',:v,1,:r)")
                  .bind("t", tenant)
                  .bind("i", issue.id())
                  .bind("e", "ISSUE_" + event)
                  .bind("body", payload)
                  .bind("v", (long) issue.version() + 1)
                  .bind("r", context.requestId())
                  .then());
    }

    Mono<Void> audit(TenantIssueAccess.Permit p) {
      return db.sql(
              "INSERT INTO"
                  + " taska.issue_authorization_audit(tenant_id,actor_id,project_id,action,request_id,bypassed)"
                  + " VALUES(:t,:a,:p,:op,:r,CAST(:b AS jsonb))")
          .bind("t", tenant)
          .bind("a", actor)
          .bind("p", p.project())
          .bind("op", context.action())
          .bind("r", context.requestId())
          .bind("b", json.writeValueAsString(p.bypassed()))
          .then();
    }
  }

  static DomainException missing() {
    return new DomainException(
        DomainStatus.NOT_FOUND, "RESOURCE_NOT_FOUND", Map.of("code", "RESOURCE_NOT_FOUND"));
  }

  private static Endpoint endpoint(Row r) {
    return new Endpoint(
        r.get("id", UUID.class),
        r.get("project_id", UUID.class),
        r.get("version", Integer.class),
        r.get("issue_key", String.class),
        r.get("summary", String.class),
        r.get("status_key", String.class),
        r.get("deleted_at", OffsetDateTime.class));
  }

  private static Link link(Row r) {
    return new Link(
        r.get("id", UUID.class),
        r.get("project_id", UUID.class),
        r.get("source_issue_id", UUID.class),
        r.get("target_issue_id", UUID.class),
        r.get("link_type", String.class),
        r.get("created_by", UUID.class),
        r.get("created_at", OffsetDateTime.class),
        r.get("deleted_at", OffsetDateTime.class));
  }
}
