package ru.taska.issuestorage;

import io.r2dbc.spi.Row;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.Set;
import java.util.function.Function;
import org.springframework.r2dbc.core.DatabaseClient;
import reactor.core.publisher.Mono;
import ru.taska.issuestorage.TenantIssueQueries.Board;
import ru.taska.issuestorage.TenantIssueQueries.BoardPage;
import ru.taska.issuestorage.TenantIssueQueries.Card;
import ru.taska.issuestorage.TenantIssueQueries.Filter;
import ru.taska.issuestorage.TenantIssueQueries.ListItem;
import ru.taska.issuestorage.TenantIssueQueries.ListPage;
import ru.taska.issuestorage.TenantIssueQueries.Page;
import ru.taska.issuestorage.TenantIssueQueries.Search;
import ru.taska.issuestorage.TenantIssueQueries.Workflow;
import tools.jackson.databind.ObjectMapper;

/** Только параметризованные запросы; scope применяется до count/window/LIMIT в одном snapshot. */
final class TenantIssueQuerySql {
  private record Result(
      TenantIssueStore.Snapshot issue, long total, long statusTotal, long remaining) {}

  private final DatabaseClient db;
  private final UUID tenant;
  private final Function<Row, TenantIssueStore.Snapshot> snapshot;
  private final Map<String, Object> bindings = new LinkedHashMap<>();

  TenantIssueQuerySql(
      DatabaseClient db, UUID tenant, Function<Row, TenantIssueStore.Snapshot> snapshot) {
    this.db = db;
    this.tenant = tenant;
    this.snapshot = snapshot;
  }

  private String page(Search q) {
    String filtered = filtered(q.projects(), q.filter());
    bindings.put("size", q.size());
    bindings.put("offset", (long) q.page() * q.size());
    return "WITH filtered AS MATERIALIZED (" + filtered + """
        ), page AS (SELECT * FROM filtered ORDER BY created_at DESC,id DESC LIMIT :size OFFSET :offset),
        totals AS (SELECT count(*) total FROM filtered)
        """;
  }

  // Fetch labels only for the selected page, without duplicating issues or changing the total.
  Mono<ListPage> list(Search q, ObjectMapper json) {
    String sql = page(q) + """
        SELECT totals.total,page.*,
          (SELECT jsonb_agg(jsonb_build_object(
                    'id', l.id, 'project', l.project_id, 'name', l.name, 'color', l.color,
                    'creator', l.created_by, 'created', l.created_at, 'deleted', l.deleted_at)
                  ORDER BY l.name,l.id)::text
             FROM taska.issue_labels a JOIN taska.project_labels l
               ON l.tenant_id=a.tenant_id AND l.project_id=a.project_id AND l.id=a.label_id
            WHERE a.tenant_id=page.tenant_id AND a.project_id=page.project_id
              AND a.issue_id=page.id AND l.deleted_at IS NULL) AS labels
        FROM totals LEFT JOIN page ON true ORDER BY page.created_at DESC,page.id DESC
        """;
    return query(sql)
        .map((row, metadata) -> {
          var result = result(row, false);
          String labels = row.get("labels", String.class);
          List<TenantIssueMetadataStore.Label> active = labels == null ? List.of()
              : List.of(json.readValue(labels, TenantIssueMetadataStore.Label[].class));
          return new ListRow(result, active);
        })
        .all()
        .collectList()
        .map(rows -> new ListPage(
            rows.stream().filter(r -> r.result().issue() != null)
                .map(r -> new ListItem(r.result().issue(), r.labels())).toList(),
            rows.getFirst().result().total()));
  }

  private record ListRow(Result result, List<TenantIssueMetadataStore.Label> labels) {}

  Mono<Page> search(Search q) {
    String sql = page(q) + """
        SELECT totals.total,page.* FROM totals LEFT JOIN page ON true
        ORDER BY page.created_at DESC,page.id DESC
        """;
    return query(sql)
        .map((r, m) -> result(r, false))
        .all()
        .collectList()
        .map(
            rows ->
                new Page(
                    rows.stream().filter(r -> r.issue() != null).map(Result::issue).toList(),
                    rows.getFirst().total()));
  }

  Mono<BoardPage> board(Board q, Workflow w) {
    String filtered = filtered(List.of(q.project()), q.filter());
    String done = "false";
    if (!w.done().isEmpty()) {
      bindings.put("done", w.done());
      done = "status_key IN (:done)";
      if (!q.includeDone()) filtered += " AND NOT (" + done + ")";
      if (q.doneSince() != null) {
        bindings.put("since", OffsetDateTime.ofInstant(q.doneSince(), ZoneOffset.UTC));
        filtered += " AND (NOT (" + done + ") OR updated_at>=:since)";
      }
    }
    Set<String> updatedKeys = q.updatedOrder() == null ? w.done() : q.updatedOrder();
    String updated = "false";
    if (!updatedKeys.isEmpty()) { bindings.put("updatedKeys", updatedKeys); updated = "status_key IN (:updatedKeys)"; }
    String cursor = "";
    if (q.after() != null) {
      bindings.put("at", OffsetDateTime.ofInstant(q.after().at(), ZoneOffset.UTC));
      bindings.put("after", q.after().id());
      cursor =
          updatedKeys.contains(q.filter().status())
              ? " WHERE (updated_at,id)<(:at,:after)"
              : " WHERE (created_at,id)>(:at,:after)";
    }
    bindings.put("limit", q.perColumn());
    String order =
        "CASE WHEN "
            + updated
            + " THEN updated_at END DESC, CASE WHEN NOT ("
            + updated
            + ") THEN created_at END ASC, "
            + "CASE WHEN "
            + updated
            + " THEN id END DESC, CASE WHEN NOT ("
            + updated
            + ") THEN id END ASC";
    String sql =
        "WITH filtered AS MATERIALIZED ("
            + filtered
            + "), totals AS (SELECT *,count(*) OVER(PARTITION BY issue_type,status_key)"
            + " status_total FROM filtered), ranked AS (SELECT *,count(*) OVER(PARTITION BY"
            + " issue_type,status_key) remaining,row_number() OVER(PARTITION BY"
            + " issue_type,status_key ORDER BY "
            + order
            + ") position FROM totals"
            + cursor
            + ") SELECT size.total,page.* FROM (SELECT count(*) total FROM filtered) size LEFT JOIN"
            + " (SELECT * FROM ranked WHERE position<=:limit) page ON true ORDER BY"
            + " page.issue_type,page.status_key,page.position";
    return query(sql)
        .map((r, m) -> result(r, true))
        .all()
        .collectList()
        .map(
            rows ->
                new BoardPage(
                    rows.stream()
                        .filter(r -> r.issue() != null)
                        .map(
                            r ->
                                new Card(r.issue(), r.statusTotal(), r.remaining() > q.perColumn()))
                        .toList(),
                    rows.getFirst().total()));
  }

  private Result result(Row r, boolean board) {
    boolean present = r.get("id", UUID.class) != null;
    return new Result(
        present ? snapshot.apply(r) : null,
        r.get("total", Long.class),
        present && board ? r.get("status_total", Long.class) : 0,
        present && board ? r.get("remaining", Long.class) : 0);
  }

  private String filtered(List<UUID> projects, Filter f) {
    bindings.put("tenant", tenant);
    bindings.put("projects", projects);
    String sql =
        "SELECT * FROM taska.issues WHERE tenant_id=:tenant AND project_id IN (:projects) AND"
            + " deleted_at IS NULL";
    sql = condition(sql, "issue_type", "type", f.type());
    sql = condition(sql, "status_key", "status", f.status());
    sql = condition(sql, "priority", "priority", f.priority());
    sql = condition(sql, "assignee_id", "assignee", f.assignee());
    sql = condition(sql, "reporter_id", "reporter", f.reporter());
    if (!f.labels().isEmpty()) {
      bindings.put("labels", f.labels());
      sql += " AND id IN (SELECT a.issue_id FROM taska.issue_labels a JOIN taska.project_labels l ON l.tenant_id=a.tenant_id AND l.project_id=a.project_id AND l.id=a.label_id WHERE a.tenant_id=:tenant AND a.project_id=issues.project_id AND l.deleted_at IS NULL AND a.label_id IN (:labels))";
    }
    if (f.text() != null) {
      sql +=
          " AND (issue_key ILIKE :text ESCAPE '!' OR summary ILIKE :text ESCAPE '!' OR description"
              + " ILIKE :text ESCAPE '!')";
      bindings.put(
          "text", "%" + f.text().replace("!", "!!").replace("%", "!%").replace("_", "!_") + "%");
    }
    return sql;
  }

  private String condition(String sql, String column, String name, Object value) {
    if (value == null) return sql;
    bindings.put(name, value);
    return sql + " AND " + column + "=:" + name;
  }

  private DatabaseClient.GenericExecuteSpec query(String sql) {
    var q = db.sql(sql);
    for (var b : bindings.entrySet()) if (sql.contains(":" + b.getKey())) q = q.bind(b.getKey(), b.getValue());
    return q;
  }
}
