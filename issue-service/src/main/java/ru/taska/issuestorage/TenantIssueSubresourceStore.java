package ru.taska.issuestorage;

import io.r2dbc.spi.Row;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.r2dbc.core.DatabaseClient;
import reactor.core.publisher.Mono;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.r2dbc.TenantTransactionExecutor;
import ru.taska.security.tenant.VerifiedTenantContext;
import tools.jackson.databind.ObjectMapper;

/** Комментарий, учёт времени и побочные эффекты изменяются в одной tenant-транзакции. */
public final class TenantIssueSubresourceStore {
  public enum Kind {
    COMMENT("issue_comments"),
    WORKLOG("issue_worklogs");
    final String table;

    Kind(String table) {
      this.table = table;
    }
  }

  public enum Operation {
    CREATE,
    UPDATE,
    DELETE
  }

  public record Entry(
      UUID id,
      UUID issue,
      UUID project,
      UUID author,
      String text,
      int minutes,
      LocalDate date,
      OffsetDateTime created,
      OffsetDateTime updated,
      int version,
      OffsetDateTime deleted,
      String channel) {}

  public record Page(List<Entry> rows, long total) {}

  public record Change(
      Kind kind,
      Operation operation,
      UUID issue,
      UUID resource,
      String text,
      Integer minutes,
      LocalDate date,
      Integer expectedVersion,
      String key) {}

  private record Issue(UUID id, UUID project, int version) {}

  private final TenantTransactionExecutor tx;
  private final ObjectMapper json;
  private final Clock clock;

  public TenantIssueSubresourceStore(TenantTransactionExecutor tx, ObjectMapper json, Clock clock) {
    this.tx = tx;
    this.json = json;
    this.clock = clock;
  }

  public Mono<Page> list(TenantIssueAccess.Permit p, Kind kind, UUID issue, int page, int size) {
    return VerifiedTenantContext.current()
        .flatMap(
            c ->
                tx.execute(
                    db -> {
                      var s = new Session(db, c, p);
                      return s.issue(issue, false)
                          .then(
                              s.query(
                                      "SELECT count(*) AS n FROM taska."
                                          + kind.table
                                          + " WHERE tenant_id=:t AND project_id=:p AND issue_id=:i"
                                          + " AND deleted_at IS NULL",
                                      issue)
                                  .map((r, m) -> r.get("n", Long.class))
                                  .one())
                          .flatMap(
                              total ->
                                  s.query(
                                          "SELECT * FROM taska."
                                              + kind.table
                                              + " WHERE tenant_id=:t AND project_id=:p AND"
                                              + " issue_id=:i AND deleted_at IS NULL ORDER BY "
                                              + (kind == Kind.COMMENT
                                                  ? "created_at,id"
                                                  : "work_date DESC,created_at DESC,id DESC")
                                              + " LIMIT :size OFFSET :offset",
                                          issue)
                                      .bind("size", size)
                                      .bind("offset", (long) page * size)
                                      .map((r, m) -> entry(r, kind))
                                      .all()
                                      .collectList()
                                      .map(rows -> new Page(rows, total)))
                          .flatMap(value -> s.audit().thenReturn(value))
                          .doOnNext(v -> s.check());
                    }));
  }

  public Mono<Entry> mutate(TenantIssueAccess.Permit p, Change change) {
    return VerifiedTenantContext.current()
        .flatMap(
            c -> {
              // Версия без If-Match фиксируется до блокировки: параллельный запрос не затирает
              // изменения.
              Mono<Integer> observed =
                  change.operation() == Operation.CREATE
                      ? Mono.just(0)
                      : tx.execute(
                          db -> new Session(db, c, p).child(change, false).map(Entry::version));
              return observed.flatMap(
                  version ->
                      tx.execute(
                          db -> {
                            var session = new Session(db, c, p);
                            return session
                                .issue(change.issue(), true)
                                .flatMap(issue -> session.mutate(issue, change, version))
                                .doOnNext(value -> session.check());
                          }));
            });
  }

  private final class Session {
    final DatabaseClient db;
    final VerifiedTenantContext context;
    final TenantIssueAccess.Permit permit;
    final UUID tenant, actor;
    final OffsetDateTime now =
        OffsetDateTime.now(clock)
            .withOffsetSameInstant(java.time.ZoneOffset.UTC)
            .truncatedTo(java.time.temporal.ChronoUnit.MICROS);

    Session(DatabaseClient db, VerifiedTenantContext c, TenantIssueAccess.Permit p) {
      this.db = db;
      context = c;
      permit = p;
      tenant = UUID.fromString(c.tenantId());
      actor = UUID.fromString(c.actorId());
      check();
    }

    void check() {
      permit.check(tenant, context.actorId(), context.action(), permit.project());
    }

    DatabaseClient.GenericExecuteSpec query(String sql, UUID issue) {
      return db.sql(sql).bind("t", tenant).bind("p", permit.project()).bind("i", issue);
    }

    Mono<Issue> issue(UUID issue, boolean lock) {
      return query(
              "SELECT id,project_id,version FROM taska.issues WHERE tenant_id=:t AND project_id=:p"
                  + " AND id=:i AND deleted_at IS NULL"
                  + (lock ? " FOR UPDATE" : ""),
              issue)
          .map(
              (r, m) ->
                  new Issue(
                      issue, r.get("project_id", UUID.class), r.get("version", Integer.class)))
          .one()
          .switchIfEmpty(Mono.error(missing()));
    }

    Mono<Entry> child(Change q, boolean lock) {
      return query(
              "SELECT * FROM taska."
                  + q.kind().table
                  + " WHERE tenant_id=:t AND project_id=:p"
                  + " AND issue_id=:i AND id=:id"
                  + (lock ? " FOR UPDATE" : ""),
              q.issue())
          .bind("id", q.resource())
          .map((r, m) -> entry(r, q.kind()))
          .one()
          .switchIfEmpty(Mono.error(missing()));
    }

    Mono<Entry> mutate(Issue issue, Change q, int observedVersion) {
      Mono<Entry> old =
          q.operation() == Operation.CREATE
              ? Mono.just(
                  new Entry(
                      UUID.randomUUID(),
                      issue.id(),
                      issue.project(),
                      actor,
                      "",
                      0,
                      null,
                      now,
                      now,
                      0,
                      null,
                      null))
              : child(q, true);
      return old.flatMap(
          previous -> {
            if (!previous.author().equals(actor)
                && !(q.kind() == Kind.WORKLOG
                    ? permit.manageWorklogs() || permit.platformAdmin()
                    : permit.platformAdmin()))
              return Mono.error(
                  new DomainException(
                      DomainStatus.PERMISSION_DENIED,
                      "Only the author may modify this entry",
                      Map.of("code", "RESOURCE_AUTHOR_REQUIRED")));
            String hash = hash(q);
            return receipt(q, hash)
                .switchIfEmpty(Mono.defer(() -> apply(issue, q, previous, observedVersion, hash)));
          });
    }

    Mono<Entry> apply(Issue issue, Change q, Entry previous, int observedVersion, String hash) {
      // Только точный receipt может вернуть удалённую запись; новая мутация всегда запрещена.
      if (previous.deleted() != null) return Mono.error(missing());
      int expected = q.expectedVersion() == null ? observedVersion : q.expectedVersion();
      if (q.operation() != Operation.CREATE && previous.version() != expected)
        return Mono.error(versionConflict());
      String channel = IssueActionChannel.from(context);
      Entry next =
          new Entry(
              previous.id(),
              issue.id(),
              issue.project(),
              previous.author(),
              q.text() == null ? previous.text() : q.text(),
              q.minutes() == null ? previous.minutes() : q.minutes(),
              q.date() == null ? previous.date() : q.date(),
              previous.created(),
              now,
              previous.version() + 1,
              q.operation() == Operation.DELETE ? now : null,
              q.kind() == Kind.COMMENT && q.operation() == Operation.CREATE
                  ? channel
                  : previous.channel());
      int delta =
          q.kind() == Kind.COMMENT
              ? 0
              : (next.deleted() == null ? next.minutes() : 0) - previous.minutes();
      return save(q, next)
          .then(effects(issue, q, next, delta, channel))
          .then(audit())
          .then(saveReceipt(q, hash, next))
          .thenReturn(next);
    }

    Mono<Entry> receipt(Change q, String hash) {
      return db.sql(
              "SELECT request_hash,result::text AS result FROM taska.issue_subresource_receipts"
                  + " WHERE tenant_id=:t AND actor_id=:a AND action=:op AND request_key=:key")
          .bind("t", tenant)
          .bind("a", actor)
          .bind("op", q.kind() + "_" + q.operation())
          .bind("key", q.key())
          .map(
              (r, m) -> {
                if (!hash.equals(r.get("request_hash", String.class)))
                  throw new DomainException(
                      DomainStatus.ALREADY_EXISTS,
                      "IDEMPOTENCY_KEY_REUSED",
                      Map.of("code", "IDEMPOTENCY_KEY_REUSED"));
                return json.readValue(r.get("result", String.class), Entry.class);
              })
          .one();
    }

    Mono<Void> saveReceipt(Change q, String hash, Entry next) {
      return query(
              "INSERT INTO taska.issue_subresource_receipts"
                  + "(tenant_id,project_id,issue_id,actor_id,action,request_key,request_hash,result)"
                  + " VALUES(:t,:p,:i,:a,:op,:key,:hash,CAST(:result AS jsonb))",
              q.issue())
          .bind("a", actor)
          .bind("op", q.kind() + "_" + q.operation())
          .bind("key", q.key())
          .bind("hash", hash)
          .bind("result", json.writeValueAsString(next))
          .fetch()
          .rowsUpdated()
          .then();
    }

    Mono<Void> save(Change q, Entry n) {
      boolean create = q.operation() == Operation.CREATE;
      String columns = q.kind() == Kind.COMMENT ? "body,channel" : "comment,spent_minutes,work_date";
      String values = q.kind() == Kind.COMMENT ? ":text,:channel" : ":text,:minutes,:date";
      String update =
          q.kind() == Kind.COMMENT
              ? "body=:text"
              : "comment=:text,spent_minutes=:minutes,work_date=:date";
      var sql =
          query(
                  create
                      ? "INSERT INTO taska."
                          + q.kind().table
                          + "(tenant_id,project_id,issue_id,id,author_user_id,"
                          + columns
                          + ",created_at,updated_at,version)"
                          + " VALUES(:t,:p,:i,:id,:a,"
                          + values
                          + ",:created,:now,:v)"
                      : "UPDATE taska."
                          + q.kind().table
                          + " SET "
                          + update
                          + ",updated_at=:now,version=:v,deleted_at=:deleted WHERE tenant_id=:t AND"
                          + " project_id=:p AND issue_id=:i AND id=:id AND version=:old",
                  q.issue())
              .bind("id", n.id())
              .bind("now", now)
              .bind("v", n.version());
      sql = n.text() == null ? sql.bindNull("text", String.class) : sql.bind("text", n.text());
      if (create) sql = sql.bind("a", actor).bind("created", n.created());
      else {
        sql = sql.bind("old", n.version() - 1);
        sql =
            n.deleted() == null
                ? sql.bindNull("deleted", OffsetDateTime.class)
                : sql.bind("deleted", n.deleted());
      }
      if (q.kind() == Kind.WORKLOG) sql = sql.bind("minutes", n.minutes()).bind("date", n.date());
      else if (create)
        sql = n.channel() == null ? sql.bindNull("channel", String.class) : sql.bind("channel", n.channel());
      return sql.fetch()
          .rowsUpdated()
          .flatMap(
              nRows ->
                  nRows == 1
                      ? Mono.empty()
                      : Mono.error(versionConflict()));
    }

    Mono<Void> effects(Issue issue, Change q, Entry n, int delta, String channel) {
      String operation =
          q.kind() == Kind.COMMENT
              ? "COMMENT_" + q.operation() + "D"
              : "WORKLOG_" + (q.operation() == Operation.CREATE ? "ADDED" : q.operation() + "D");
      String payload =
          json.writeValueAsString(
              json.createObjectNode()
                  .put("issueId", issue.id().toString())
                  .put("projectId", issue.project().toString())
                  .put("resourceId", n.id().toString())
                  .put("actorUserId", actor.toString())
                  .put("operation", operation)
                  .put("version", n.version()));
      String totals =
          q.kind() == Kind.WORKLOG
              ? ",time_spent_minutes=GREATEST(0,COALESCE(time_spent_minutes,0)+:delta),remaining_estimate_minutes=CASE"
                    + " WHEN remaining_estimate_minutes IS NULL THEN NULL ELSE"
                    + " GREATEST(0,remaining_estimate_minutes-:delta) END"
              : "";
      var update =
          query(
                  "UPDATE taska.issues SET version=version+1,updated_at=:now"
                      + totals
                      + " WHERE tenant_id=:t AND project_id=:p AND id=:i AND version=:v",
                  issue.id())
              .bind("now", now)
              .bind("v", issue.version());
      if (q.kind() == Kind.WORKLOG) update = update.bind("delta", delta);
      Mono<Void> notification = q.kind() == Kind.COMMENT && q.operation() == Operation.CREATE
          ? IssueNotificationOutbox.append(db, tenant, issue.id(), actor,
              ru.taska.event.EventType.ISSUE_COMMENT_CREATED, context.requestId())
          : Mono.empty();
      return update
          .fetch()
          .rowsUpdated()
          .flatMap(
              count ->
                  count == 1
                      ? Mono.empty()
                      : Mono.error(versionConflict()))
          .then(
              db.sql(
                      "INSERT INTO"
                          + " taska.issue_history(tenant_id,issue_id,event_type,actor_user_id,occurred_at,payload,channel)"
                          + " VALUES(:t,:i,:e,:a,:now,CAST(:body AS jsonb),NULLIF(:channel,''))")
                  .bind("t", tenant)
                  .bind("channel", java.util.Objects.toString(channel, ""))
                  .bind("i", issue.id())
                  .bind("e", operation)
                  .bind("a", actor)
                  .bind("now", now)
                  .bind("body", payload)
                  .fetch()
                  .rowsUpdated())
          .then(
              db.sql(
                      "INSERT INTO taska.outbox_events"
                          + "(tenant_id,aggregate_type,aggregate_id,event_type,payload,scope_kind,aggregate_version,schema_version,request_id)"
                          + " VALUES(:t,'ISSUE',:i,:e,CAST(:body AS jsonb),'TENANT',:v,1,:r)")
                  .bind("t", tenant)
                  .bind("i", issue.id())
                  .bind("e", q.kind() == Kind.COMMENT ? "ISSUE_" + operation : operation)
                  .bind("body", payload)
                  .bind("v", (long) issue.version() + 1)
                  .bind("r", context.requestId())
                  .fetch()
                  .rowsUpdated())
          .then(notification);
    }

    Mono<Void> audit() {
      if (!permit.auditRequired()) return Mono.empty();
      return db.sql(
              "INSERT INTO"
                  + " taska.issue_authorization_audit(tenant_id,actor_id,project_id,action,request_id,bypassed)"
                  + " VALUES(:t,:a,:p,:op,:r,CAST(:b AS jsonb))")
          .bind("t", tenant)
          .bind("a", actor)
          .bind("p", permit.project())
          .bind("op", context.action())
          .bind("r", context.requestId())
          .bind("b", json.writeValueAsString(permit.bypassed()))
          .fetch()
          .rowsUpdated()
          .then();
    }
  }

  private static Entry entry(Row r, Kind kind) {
    return new Entry(
        r.get("id", UUID.class),
        r.get("issue_id", UUID.class),
        r.get("project_id", UUID.class),
        r.get("author_user_id", UUID.class),
        r.get(kind == Kind.COMMENT ? "body" : "comment", String.class),
        kind == Kind.COMMENT ? 0 : r.get("spent_minutes", Integer.class),
        kind == Kind.COMMENT ? null : r.get("work_date", LocalDate.class),
        r.get("created_at", OffsetDateTime.class).withOffsetSameInstant(java.time.ZoneOffset.UTC),
        r.get("updated_at", OffsetDateTime.class).withOffsetSameInstant(java.time.ZoneOffset.UTC),
        r.get("version", Integer.class),
        r.get("deleted_at", OffsetDateTime.class) == null
            ? null
            : r.get("deleted_at", OffsetDateTime.class)
                .withOffsetSameInstant(java.time.ZoneOffset.UTC),
        kind == Kind.COMMENT ? r.get("channel", String.class) : null);
  }

  private String hash(Change q) {
    try {
      return HexFormat.of()
          .formatHex(
              MessageDigest.getInstance("SHA-256")
                  .digest(json.writeValueAsString(q).getBytes(StandardCharsets.UTF_8)));
    } catch (java.security.NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }

  private static DomainException missing() {
    return new DomainException(
        DomainStatus.NOT_FOUND,
        "Entry not found or deleted",
        Map.of("code", "RESOURCE_NOT_FOUND"));
  }

  private static DomainException versionConflict() {
    return new DomainException(
        DomainStatus.ABORTED, "VERSION_CONFLICT", Map.of("code", "VERSION_CONFLICT"));
  }
}
