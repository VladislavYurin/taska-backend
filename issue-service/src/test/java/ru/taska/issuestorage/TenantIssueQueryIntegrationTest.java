package ru.taska.issuestorage;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.when;
import static ru.taska.issuestorage.TenantIssueStorageIntegrationTest.A;
import static ru.taska.issuestorage.TenantIssueStorageIntegrationTest.ACTOR;
import static ru.taska.issuestorage.TenantIssueStorageIntegrationTest.B;
import static ru.taska.issuestorage.TenantIssueStorageIntegrationTest.PROJECT;
import static ru.taska.issuestorage.TenantIssueStorageIntegrationTest.WAIT;
import static ru.taska.security.tenant.IssueStorageTestContext.as;

import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import reactor.core.publisher.Mono;
import ru.taska.api.issue.v1.ListIssuesRequestBody;
import ru.taska.api.issue.v1.ListIssuesResponse;
import ru.taska.api.issue.v1.ProjectLabelResponse;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.issuestorage.TenantIssueQueries.Board;
import ru.taska.issuestorage.TenantIssueQueries.Filter;
import ru.taska.issuestorage.TenantIssueQueries.Search;
import ru.taska.security.tenant.VerifiedTenantContext;

@Testcontainers
@Timeout(90)
class TenantIssueQueryIntegrationTest {
  @Container static final PostgreSQLContainer<?> pg = TenantIssueStorageIntegrationTest.pg;
  final TenantIssueStorageIntegrationTest f = new TenantIssueStorageIntegrationTest();
  final UUID hidden = UUID.randomUUID();
  TenantIssueQueries queries;
  boolean allowed = true, audit = false;
  Set<String> done = Set.of("RESOLVED");

  @BeforeAll
  static void setup() throws Exception {
    TenantIssueStorageIntegrationTest.setup();
  }

  @AfterAll
  static void close() {
    TenantIssueStorageIntegrationTest.close();
  }

  @BeforeEach
  void reset() {
    f.reset();
    f.businessBoundary();
    queries = new TenantIssueQueries(TenantIssueStorageIntegrationTest.store, f.access);
    when(f.access.readMany(anyList()))
        .thenAnswer(
            call ->
                VerifiedTenantContext.current()
                    .flatMap(
                        c -> {
                          List<UUID> ids = call.getArgument(0);
                          if (!allowed || !ids.stream().allMatch(PROJECT::equals))
                            return Mono.error(
                                new DomainException(
                                    DomainStatus.PERMISSION_DENIED, "CURRENT_PROJECT_ACL_DENIED"));
                          return Mono.just(
                              new TenantIssueAccess.ReadBatch(
                                  ids.stream().map(p -> permit(c, p)).toList(), 50L, false));
                        }));
    when(f.access.boardWorkflow(PROJECT, "TASK"))
        .thenAnswer(
            call ->
                Mono.just(
                    new TenantIssueQueries.Workflow(Set.of("TODO", "DONE", "RESOLVED"), done)));
  }

  TenantIssueAccess.Permit permit(VerifiedTenantContext c, UUID p) {
    return new TenantIssueAccess.Permit(
        UUID.fromString(c.tenantId()),
        UUID.fromString(c.actorId()),
        c.action(),
        p,
        f.expiry,
        false,
        audit,
        audit ? Set.of("READ_ONLY") : Set.of());
  }

  void sql(String s) {
    TenantIssueStorageIntegrationTest.sql(s);
  }

  TenantIssueStore.Created seed(UUID tenant, UUID project, String title) {
    return f.create(
            tenant,
            ACTOR,
            "createIssue",
            UUID.randomUUID().toString(),
            new TenantIssueStore.CreateIssue(
                project,
                project.equals(PROJECT) ? "ABC" : "HID",
                "TASK",
                title,
                "private description",
                "TODO",
                "MEDIUM",
                null,
                null,
                null,
                null,
                null,
                null))
        .block(WAIT);
  }

  TenantIssueQueries.Page search(Filter filter, int page, int size) {
    return as(
            A,
            ACTOR,
            "searchIssues",
            queries.search(new Search(List.of(PROJECT), filter, page, size)))
        .block(WAIT);
  }

  TenantIssueQueries.BoardPage board(
      String status, boolean include, int size, Instant since, TenantIssueQueries.Cursor cursor) {
    return as(
            A,
            ACTOR,
            "listIssuesForBoard",
            queries.board(
                new Board(
                    PROJECT,
                    new Filter(null, "TASK", status, null, null, null),
                    include,
                    size,
                    since,
                    cursor)))
        .block(WAIT);
  }

  DomainException denied(Mono<?> m, String action) {
    return assertThrows(DomainException.class, () -> as(A, ACTOR, action, m).block(WAIT));
  }

  @Test
  void searchScopesBeforeCountAndPaginationAcrossTenantAndProjects() {
    var a = seed(A, PROJECT, "visible");
    seed(B, PROJECT, "foreign tenant");
    seed(A, hidden, "hidden project");
    var page = search(Filter.all(), 0, 1);
    assertEquals(1, page.total());
    assertEquals(a.id(), page.issues().getFirst().identity().id());
    assertEquals(1, search(Filter.all(), 9, 1).total());
    assertTrue(search(Filter.all(), 9, 1).issues().isEmpty());
    var b =
        as(
                B,
                ACTOR,
                "searchIssues",
                queries.search(new Search(List.of(PROJECT), Filter.all(), 0, 10)))
            .block(WAIT);
    assertEquals(1, b.total());
    assertEquals("foreign tenant", b.issues().getFirst().summary());
  }

  @Test
  void allNativeFiltersAndUnknownValuesKeepTotalsScoped() {
    var row = seed(A, PROJECT, "alpha");
    seed(A, PROJECT, "beta");
    sql(
        "UPDATE taska.issues SET assignee_id='"
            + ACTOR
            + "',status_key='RESOLVED',priority='HIGH' WHERE id='"
            + row.id()
            + "'");
    var exact = new Filter("alpha", "TASK", "RESOLVED", ACTOR, ACTOR, "HIGH");
    assertEquals(1, search(exact, 0, 10).total());
    assertEquals(0, search(new Filter("unknown", null, null, null, null, null), 0, 10).total());
    assertEquals(0, search(new Filter(null, "CUSTOM", null, null, null, null), 0, 10).total());
    assertEquals(0, search(new Filter(null, null, "MISSING", null, null, null), 0, 10).total());
    assertEquals(
        0, search(new Filter(null, null, null, UUID.randomUUID(), null, null), 0, 10).total());
    assertEquals(
        0, search(new Filter(null, null, null, null, UUID.randomUUID(), null), 0, 10).total());
  }

  @Test
  void textIsLiteralAndCannotInjectSqlOrBroadenWildcards() {
    seed(A, PROJECT, "literal 10%_! value");
    seed(A, PROJECT, "ordinary");
    assertEquals(1, search(new Filter("%_!", null, null, null, null, null), 0, 10).total());
    assertEquals(
        0, search(new Filter("' OR true --", null, null, null, null, null), 0, 10).total());
    assertEquals(2, search(new Filter("  ", null, null, null, null, null), 0, 10).total());
  }

  @Test
  void deletedRowsNeverAffectSearchBoardOrCounts() {
    var row = seed(A, PROJECT, "deleted");
    seed(A, PROJECT, "live");
    sql("UPDATE taska.issues SET deleted_at=now() WHERE id='" + row.id() + "'");
    assertEquals(1, search(Filter.all(), 0, 10).total());
    assertEquals(1, board(null, true, 10, null, null).total());
  }

  @Test
  void doneUsesWorkflowCategoryRatherThanLiteralStatusName() {
    var a = seed(A, PROJECT, "done by category");
    var b = seed(A, PROJECT, "not done by category");
    sql("UPDATE taska.issues SET status_key='RESOLVED' WHERE id='" + a.id() + "'");
    sql("UPDATE taska.issues SET status_key='DONE' WHERE id='" + b.id() + "'");
    var page = board(null, false, 10, null, null);
    assertEquals(1, page.total());
    assertEquals(b.id(), page.issues().getFirst().issue().identity().id());
    done = Set.of("DONE");
    var changed = board(null, false, 10, null, null);
    assertEquals(a.id(), changed.issues().getFirst().issue().identity().id());
  }

  @Test
  void perColumnLimitAndWindowTotalsExcludeHiddenScopes() {
    for (int i = 0; i < 4; i++) seed(A, PROJECT, "todo " + i);
    var d = seed(A, PROJECT, "resolved");
    sql("UPDATE taska.issues SET status_key='RESOLVED' WHERE id='" + d.id() + "'");
    for (int i = 0; i < 5; i++) {
      seed(B, PROJECT, "B");
      seed(A, hidden, "hidden");
    }
    var page = board(null, true, 2, null, null);
    assertEquals(5, page.total());
    assertEquals(3, page.issues().size());
    for (var card : page.issues()) {
      boolean todo = card.issue().statusKey().equals("TODO");
      assertEquals(todo ? 4 : 1, card.statusTotal());
      assertEquals(todo, card.hasMore());
    }
  }

  @Test
  void ascendingCursorUsesIdTieBreakAndKeepsOriginalCountOnEmptyPage() {
    seed(A, PROJECT, "a");
    seed(A, PROJECT, "b");
    seed(A, PROJECT, "c");
    sql("UPDATE taska.issues SET created_at='2026-01-01T00:00:00Z'");
    var first = board("TODO", true, 2, null, null);
    assertEquals(3, first.total());
    assertTrue(first.issues().getFirst().hasMore());
    var last = first.issues().getLast().issue();
    var next =
        board(
            "TODO",
            true,
            2,
            null,
            new TenantIssueQueries.Cursor(last.createdAt().toInstant(), last.identity().id()));
    assertEquals(1, next.issues().size());
    assertEquals(3, next.total());
    assertEquals(3, next.issues().getFirst().statusTotal());
    assertFalse(next.issues().getFirst().hasMore());
    last = next.issues().getLast().issue();
    var empty =
        board(
            "TODO",
            true,
            2,
            null,
            new TenantIssueQueries.Cursor(last.createdAt().toInstant(), last.identity().id()));
    assertTrue(empty.issues().isEmpty());
    assertEquals(3, empty.total());
    assertTrue(board("MISSING", true, 2, null, null).issues().isEmpty());
  }

  @Test
  void doneCursorSortsByUpdatedDescendingAndAppliesDoneSinceOnlyToDone() {
    var a = seed(A, PROJECT, "old");
    var b = seed(A, PROJECT, "new");
    seed(A, PROJECT, "todo");
    sql("UPDATE taska.issues SET updated_at='2026-01-01T00:00:00Z'");
    sql(
        "UPDATE taska.issues SET status_key='RESOLVED' WHERE id IN ('"
            + a.id()
            + "','"
            + b.id()
            + "')");
    sql("UPDATE taska.issues SET updated_at='2026-02-01T00:00:00Z' WHERE id='" + b.id() + "'");
    var first = board("RESOLVED", true, 1, null, null);
    assertEquals(b.id(), first.issues().getFirst().issue().identity().id());
    var next =
        board(
            "RESOLVED",
            true,
            1,
            null,
            new TenantIssueQueries.Cursor(Instant.parse("2026-02-01T00:00:00Z"), b.id()));
    assertEquals(a.id(), next.issues().getFirst().issue().identity().id());
    assertEquals(2, next.total());
    var recent = board(null, true, 10, Instant.parse("2026-01-15T00:00:00Z"), null);
    assertEquals(2, recent.total());
    assertFalse(recent.issues().stream().anyMatch(c -> c.issue().identity().id().equals(a.id())));
  }

  @Test
  void currentAclIsReadAgainAndMixedBatchCannotRevealPartialCounts() {
    seed(A, PROJECT, "visible");
    assertEquals(1, search(Filter.all(), 0, 10).total());
    allowed = false;
    assertEquals(
        DomainStatus.PERMISSION_DENIED,
        denied(queries.search(new Search(List.of(PROJECT), Filter.all(), 0, 10)), "searchIssues")
            .getStatus());
    allowed = true;
    assertEquals(
        DomainStatus.PERMISSION_DENIED,
        denied(
                queries.search(new Search(List.of(PROJECT, hidden), Filter.all(), 0, 10)),
                "searchIssues")
            .getStatus());
  }

  @Test
  void malformedOrExpiredPermitsAreRejectedBeforeReturningData() {
    seed(A, PROJECT, "visible");
    for (int kind = 0; kind < 6; kind++) {
      final int k = kind;
      when(f.access.readMany(anyList()))
          .thenAnswer(
              call ->
                  VerifiedTenantContext.current()
                      .map(
                          c -> {
                            var p =
                                new TenantIssueAccess.Permit(
                                    k == 0 ? B : A,
                                    k == 1 ? UUID.randomUUID() : ACTOR,
                                    k == 2 ? "anotherAction" : c.action(),
                                    k == 3 ? hidden : PROJECT,
                                    k == 4 ? Instant.EPOCH : Instant.now().plusSeconds(30),
                                    false,
                                    false,
                                    Set.of());
                            return new TenantIssueAccess.ReadBatch(
                                k == 5 ? List.of(p, p) : List.of(p), 50L, false);
                          }));
      var e =
          denied(queries.search(new Search(List.of(PROJECT), Filter.all(), 0, 10)), "searchIssues");
      assertTrue(
          Set.of(DomainStatus.PERMISSION_DENIED, DomainStatus.UNAVAILABLE).contains(e.getStatus()));
    }
  }

  @Test
  void emptyOrUnavailableAuthorityAndWorkflowNeverFallBackToGlobalRead() {
    when(f.access.readMany(anyList())).thenReturn(Mono.empty());
    assertEquals(
        DomainStatus.UNAVAILABLE,
        denied(queries.search(new Search(List.of(PROJECT), Filter.all(), 0, 10)), "searchIssues")
            .getStatus());
    f.businessBoundary();
    queries = new TenantIssueQueries(TenantIssueStorageIntegrationTest.store, f.access);
    when(f.access.boardWorkflow(PROJECT, "TASK")).thenReturn(Mono.empty());
    assertEquals(
        DomainStatus.UNAVAILABLE,
        denied(
                queries.board(
                    new Board(
                        PROJECT,
                        new Filter(null, "TASK", null, null, null, null),
                        true,
                        10,
                        null,
                        null)),
                "listIssuesForBoard")
            .getStatus());
  }

  @Test
  void administrativeAuditIsAtomicAndReadDoesNotMutateBusinessState() {
    seed(A, PROJECT, "visible");
    long history = f.count("issue_history"), outbox = f.count("outbox_events");
    audit = true;
    assertEquals(1, search(Filter.all(), 0, 10).total());
    assertEquals(1, f.count("issue_authorization_audit"));
    sql(
        "ALTER TABLE taska.issue_authorization_audit ADD CONSTRAINT deny_query_audit"
            + " CHECK(action<>'searchIssues') NOT VALID");
    try {
      assertThrows(RuntimeException.class, () -> search(Filter.all(), 0, 10));
    } finally {
      sql("ALTER TABLE taska.issue_authorization_audit DROP CONSTRAINT deny_query_audit");
    }
    assertEquals(1, f.count("issue_authorization_audit"));
    assertEquals(history, f.count("issue_history"));
    assertEquals(outbox, f.count("outbox_events"));
    assertEquals(1, f.count("idempotency_keys"));
  }

  @Test
  void unverifiedCallsAndInvalidQueryShapesAreRejected() {
    assertThrows(
        DomainException.class,
        () -> queries.search(new Search(List.of(PROJECT), Filter.all(), 0, 10)).block(WAIT));
    assertThrows(DomainException.class, () -> new Search(List.of(), Filter.all(), 0, 10));
    assertThrows(
        DomainException.class, () -> new Search(List.of(PROJECT, PROJECT), Filter.all(), 0, 10));
    assertThrows(
        DomainException.class,
        () -> new Search(List.of(PROJECT), Filter.all(), Integer.MAX_VALUE, 101));
    assertThrows(
        DomainException.class, () -> new Filter(null, "TASK;DROP", null, null, null, null));
    assertThrows(
        DomainException.class,
        () ->
            new Board(
                PROJECT,
                new Filter(null, "TASK", null, null, null, null),
                true,
                10,
                null,
                new TenantIssueQueries.Cursor(Instant.now(), UUID.randomUUID())));
    assertThrows(
        DomainException.class,
        () -> new TenantIssueQueries.Workflow(Set.of("TODO"), Set.of("FOREIGN")));
  }

  @Test
  void batchedCountsRejectAuthorityScopeExpansion() {
    when(f.access.readMany(anyList()))
        .thenAnswer(
            call ->
                VerifiedTenantContext.current()
                    .map(
                        c ->
                            new TenantIssueAccess.ReadBatch(
                                List.of(permit(c, PROJECT), permit(c, hidden)), 50L, false)));
    var q =
        ru.taska.api.issue.v1.CountProjectIssuesBatchInternalRequest.newBuilder()
            .addProjectIds(PROJECT.toString())
            .build();
    assertEquals(
        DomainStatus.UNAVAILABLE,
        denied(f.api.counts(q), "countProjectIssuesBatchInternal").getStatus());
  }

  @Test
  void permitExpiryDuringSqlAuditRollsBackAuditAndSuppressesResult() {
    seed(A, PROJECT, "visible");
    audit = true;
    sql(
        "CREATE FUNCTION taska.slow_query_audit() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN"
            + " PERFORM pg_sleep(1); RETURN NEW; END $$; CREATE TRIGGER slow_query_audit BEFORE"
            + " INSERT ON taska.issue_authorization_audit FOR EACH ROW EXECUTE FUNCTION"
            + " taska.slow_query_audit()");
    f.expiry = Instant.now().plusMillis(600);
    try {
      assertEquals(
          DomainStatus.UNAVAILABLE,
          denied(queries.search(new Search(List.of(PROJECT), Filter.all(), 0, 10)), "searchIssues")
              .getStatus());
    } finally {
      sql(
          "DROP TRIGGER slow_query_audit ON taska.issue_authorization_audit; DROP FUNCTION"
              + " taska.slow_query_audit()");
    }
    assertEquals(0, f.count("issue_authorization_audit"));
  }

  @Test
  void unrelatedActionCannotReuseReadPermitAndLargeOffsetDoesNotOverflow() {
    assertEquals(
        DomainStatus.PERMISSION_DENIED,
        denied(queries.search(new Search(List.of(PROJECT), Filter.all(), 0, 10)), "getIssue")
            .getStatus());
    seed(A, PROJECT, "visible");
    var p = search(Filter.all(), Integer.MAX_VALUE, 100);
    assertEquals(1, p.total());
    assertTrue(p.issues().isEmpty());
  }

  @Test
  void scopedDoneCursorIndexIsUsableWithTwoTenantStatistics() {
    seed(A, PROJECT, "visible");
    seed(B, hidden, "foreign");
    sql(
        "INSERT INTO"
            + " taska.issues(tenant_id,project_id,issue_number,issue_key,issue_type,summary,status_key,priority,reporter_id)"
            + " SELECT '"
            + B
            + "','"
            + hidden
            + "',n+100,'PERF-'||n,'TASK','foreign','RESOLVED','MEDIUM','"
            + ACTOR
            + "' FROM generate_series(1,12000) n; ANALYZE taska.issues");
    var plan =
        as(
                A,
                ACTOR,
                "listIssuesForBoard",
                TenantIssueStorageIntegrationTest.tx.execute(
                    db ->
                        db.sql(
                                "EXPLAIN (COSTS OFF) SELECT * FROM taska.issues WHERE tenant_id=:t"
                                    + " AND project_id=:p AND issue_type='TASK' AND"
                                    + " status_key='RESOLVED' AND deleted_at IS NULL ORDER BY"
                                    + " updated_at DESC,id DESC LIMIT 10")
                            .bind("t", A)
                            .bind("p", PROJECT)
                            .map((r, m) -> r.get(0, String.class))
                            .all()
                            .collectList()))
            .block(WAIT);
    assertTrue(
        String.join("\n", plan).contains("issues_board_updated_cursor_active_idx"),
        plan.toString());
    assertEquals(1, search(Filter.all(), 0, 10).total());
  }

  private TenantIssueQueryApi listApi() {
    return new TenantIssueQueryApi(queries, f.access,
        org.mockito.Mockito.mock(TenantIssueMetadataApi.class),
        new ru.taska.config.props.IssueProperties(null,
            new ru.taska.config.props.IssueProperties.Pagination(20, 100), null, null, null, null,
            new ru.taska.config.props.IssueProperties.Search(3), null));
  }

  private ListIssuesRequestBody.Builder listRequest() {
    return ListIssuesRequestBody.newBuilder()
        .setProjectId(PROJECT.toString()).setActorUserId(ACTOR.toString());
  }

  private ListIssuesResponse list(ListIssuesRequestBody.Builder request) {
    return as(A, ACTOR, "listIssues", listApi().list(request.build())).block(WAIT);
  }

  private void label(UUID tenant, UUID project, UUID issue, UUID label, String name) {
    sql("INSERT INTO taska.project_labels(tenant_id,id,project_id,name,color,created_by) VALUES('"
        + tenant + "','" + label + "','" + project + "','" + name + "','#123456','" + ACTOR + "');"
        + "INSERT INTO taska.issue_labels(tenant_id,project_id,issue_id,label_id,created_by) VALUES('"
        + tenant + "','" + project + "','" + issue + "','" + label + "','" + ACTOR + "')");
  }

  @Test
  void projectListCountsOnlyVisibleActiveIssuesAndOrdersTiesBeforePagination() {
    assertEquals(0, list(listRequest()).getTotalCount());
    var first = seed(A, PROJECT, "left");
    var second = seed(A, PROJECT, "right");
    var removed = seed(A, PROJECT, "removed");
    seed(B, PROJECT, "foreign tenant");
    seed(A, hidden, "hidden project");
    sql("UPDATE taska.issues SET deleted_at=now() WHERE id='" + removed.id() + "'");
    sql("UPDATE taska.issues SET created_at='2026-01-01T00:00:00Z' WHERE id IN ('"
        + first.id() + "','" + second.id() + "')");
    var newest = seed(A, PROJECT, "newest");
    sql("UPDATE taska.issues SET created_at='2026-01-02T00:00:00Z' WHERE id='" + newest.id() + "'");
    var ties = java.util.stream.Stream.of(first.id().toString(), second.id().toString())
        .sorted(java.util.Comparator.reverseOrder()).toList();
    var ordered = List.of(newest.id().toString(), ties.getFirst(), ties.getLast());
    for (int n = 0; n < ordered.size(); n++) {
      var page = list(listRequest().setPage(n).setPageSize(1));
      assertEquals(3, page.getTotalCount());
      assertEquals(1, page.getIssuesCount());
      var row = page.getIssues(0);
      assertEquals(ordered.get(n), row.getId());
      assertEquals(PROJECT.toString(), row.getProjectId());
      assertEquals(0, row.getLabelsCount());
      assertEquals("TASK", row.getIssueTypeKey());
      assertEquals("private description", row.getDescription());
      assertEquals(1, row.getVersion());
    }
    var empty = list(listRequest().setPage(Integer.MAX_VALUE).setPageSize(100));
    assertEquals(3, empty.getTotalCount());
    assertEquals(0, empty.getIssuesCount());
  }

  @Test
  void projectListIntersectsFiltersButReturnsEveryActiveLabelExactlyOnce() {
    var selected = seed(A, PROJECT, "selected");
    var noLabel = seed(A, PROJECT, "unlabelled");
    var otherActor = seed(A, PROJECT, "other assignee");
    var otherStatus = seed(A, PROJECT, "other status");
    var foreign = seed(B, PROJECT, "foreign tenant");
    var hiddenIssue = seed(A, hidden, "hidden project");
    sql("UPDATE taska.issues SET assignee_id='" + ACTOR + "' WHERE id<>'" + otherActor.id() + "'");
    sql("UPDATE taska.issues SET status_key='DONE' WHERE id='" + otherStatus.id() + "'");
    UUID blue = UUID.randomUUID(), amber = UUID.randomUUID(), gone = UUID.randomUUID();
    UUID foreignLabel = UUID.randomUUID(), hiddenLabel = UUID.randomUUID();
    label(A, PROJECT, selected.id(), blue, "blue");
    label(A, PROJECT, selected.id(), amber, "amber");
    label(A, PROJECT, selected.id(), gone, "gone");
    label(B, PROJECT, foreign.id(), foreignLabel, "foreign");
    label(A, hidden, hiddenIssue.id(), hiddenLabel, "hidden");
    sql("UPDATE taska.project_labels SET deleted_at=now() WHERE id='" + gone + "'");
    for (var issue : List.of(otherActor.id(), otherStatus.id())) {
      sql("INSERT INTO taska.issue_labels(tenant_id,project_id,issue_id,label_id,created_by) VALUES('"
          + A + "','" + PROJECT + "','" + issue + "','" + blue + "','" + ACTOR + "')");
    }
    var before = List.of(f.count("issue_history"), f.count("outbox_events"),
        f.count("idempotency_keys"), f.count("issue_labels"));
    assertEquals(3, list(listRequest().setLabelId(blue.toString())).getTotalCount());
    assertEquals(3, list(listRequest().setStatusKey("TODO")).getTotalCount());
    assertEquals(3, list(listRequest().setAssigneeId(ACTOR.toString())).getTotalCount());
    var q = listRequest().setLabelId(blue.toString()).setStatusKey("TODO")
        .setAssigneeId(ACTOR.toString()).setPageSize(1);
    var result = list(q);
    assertEquals(1, result.getTotalCount());
    assertEquals(1, result.getIssuesCount());
    var hit = result.getIssues(0);
    assertEquals(selected.id().toString(), hit.getId());
    assertEquals(ACTOR.toString(), hit.getAssigneeId());
    assertEquals(List.of(amber.toString(), blue.toString()),
        hit.getLabelsList().stream().map(ProjectLabelResponse::getId).toList());
    assertTrue(hit.getLabelsList().stream().allMatch(l ->
        l.getProjectId().equals(PROJECT.toString()) && l.hasCreatedAt() && !l.hasDeletedAt()));
    for (var unavailable : List.of(foreignLabel, hiddenLabel, gone, UUID.randomUUID())) {
      var none = list(listRequest().setLabelId(unavailable.toString()));
      assertEquals(0, none.getTotalCount());
      assertEquals(0, none.getIssuesCount());
    }
    assertEquals(before, List.of(f.count("issue_history"), f.count("outbox_events"),
        f.count("idempotency_keys"), f.count("issue_labels")));
    assertEquals(1, as(A, ACTOR, TenantIssueStorageIntegrationTest.store.execute(
        s -> s.findActive(noLabel.id()))).block(WAIT).identity().version());
  }

  @Test
  void projectListRequiresCurrentAuthorityOnEveryPageIncludingEmptyResults() {
    seed(A, PROJECT, "visible");
    var page = listRequest().setPageSize(1);
    assertEquals(1, list(page).getTotalCount());
    allowed = false;
    assertEquals(DomainStatus.PERMISSION_DENIED,
        denied(listApi().list(page.setPage(1).build()), "listIssues").getStatus());
    allowed = true;
    f.expiry = Instant.EPOCH;
    assertEquals(DomainStatus.UNAVAILABLE,
        denied(listApi().list(page.build()), "listIssues").getStatus());
    assertEquals(1, f.count("issue_history"));
    assertEquals(1, f.count("outbox_events"));
    assertEquals(0, f.count("issue_authorization_audit"));
  }

  @Test
  void publicSearchPreservesLegacyEnumsAndEmptyPageTotals() {
    var created = seed(A, PROJECT, "public search");
    var api = new TenantIssueQueryApi(queries, f.access,
        org.mockito.Mockito.mock(TenantIssueMetadataApi.class),
        new ru.taska.config.props.IssueProperties(null,
            new ru.taska.config.props.IssueProperties.Pagination(20, 100), null, null, null, null,
            new ru.taska.config.props.IssueProperties.Search(3), null));
    when(f.access.visibleProjects()).thenReturn(Mono.just(List.of(PROJECT)));
    when(f.access.readMany(List.of(PROJECT))).thenAnswer(call -> VerifiedTenantContext.current().map(c ->
        new TenantIssueAccess.ReadBatch(List.of(permit(c, PROJECT)), 50L, false, java.util.Map.of(PROJECT,
            ru.taska.api.project.v1.ProjectShortInfo.newBuilder().setId(PROJECT.toString()).setKey("CURRENT")
                .addIssueTypes(ru.taska.api.project.v1.ProjectIssueTypeResponse.newBuilder().setCode("TASK")
                    .setName("Задача").setColor("#123456").setShape("diamond")).build()))));
    var q = ru.taska.api.issue.v1.SearchIssuesRequestBody.newBuilder().setActorUserId(ACTOR.toString())
        .setIssueType(ru.taska.api.issue.v1.IssueType.ISSUE_TYPE_TASK)
        .setPriority(ru.taska.api.issue.v1.IssuePriority.ISSUE_PRIORITY_MEDIUM).setPageSize(1).build();
    var page = as(A, ACTOR, "searchIssues", api.search(q)).block(WAIT);
    assertEquals(1, page.getTotalCount());
    assertEquals(created.id().toString(), page.getIssues(0).getId());
    assertEquals("CURRENT", page.getIssues(0).getProjectKey());
    assertEquals("Задача", page.getIssues(0).getIssueTypeName());
    assertEquals("diamond", page.getIssues(0).getIssueTypeShape());
    assertFalse(page.getIssues(0).hasIssueTypeIcon());
    var empty = as(A, ACTOR, "searchIssues", api.search(q.toBuilder().setPage(9).build())).block(WAIT);
    assertEquals(1, empty.getTotalCount());
    assertEquals(0, empty.getIssuesCount());
    assertEquals(DomainStatus.INVALID_ARGUMENT, denied(api.search(q.toBuilder().setQuery(" ").build()), "searchIssues").getStatus());
  }

  @Test
  void mergedColumnOrderingUsesUpdatedTimeForSelectedNonDoneStatuses() {
    var first = seed(A, PROJECT, "first");
    var second = seed(A, PROJECT, "second");
    sql("UPDATE taska.issues SET updated_at='2030-01-01T00:00:00Z' WHERE id='" + first.id() + "'");
    var page = as(A, ACTOR, "listIssuesForBoard", queries.board(new Board(PROJECT,
        new Filter(null, "TASK", "TODO", null, null, null), true, 1, null, null, Set.of("TODO")))).block(WAIT);
    assertEquals(first.id(), page.issues().getFirst().issue().identity().id());
    assertEquals(2, page.total());
  }

  @Test
  void obsoleteWorkflowStatusRemainsVisibleForUnplacedColumn() {
    var created = seed(A, PROJECT, "unplaced");
    sql("UPDATE taska.issues SET status_key='RETIRED_STATUS' WHERE id='" + created.id() + "'");
    var page = board(null, false, 10, null, null);
    assertEquals(1, page.total());
    assertEquals("RETIRED_STATUS", page.issues().getFirst().issue().statusKey());
  }

  @Test
  void labelFilterIsAppliedBeforeTotalsAndIgnoresDeletedLabels() {
    var created = seed(A, PROJECT, "labelled");
    seed(A, PROJECT, "without label");
    var label = UUID.randomUUID();
    sql("INSERT INTO taska.project_labels(tenant_id,id,project_id,name,color,created_by) VALUES('" + A + "','" + label + "','" + PROJECT + "','visible','#123456','" + ACTOR + "');"
        + "INSERT INTO taska.issue_labels(tenant_id,project_id,issue_id,label_id,created_by) VALUES('" + A + "','" + PROJECT + "','" + created.id() + "','" + label + "','" + ACTOR + "')");
    var filter = new Filter(null, "TASK", null, null, null, null, List.of(label));
    var request = new Board(PROJECT, filter, true, 1, null, null);
    var page = as(A, ACTOR, "listIssuesForBoard", queries.board(request)).block(WAIT);
    assertEquals(1, page.total());
    assertEquals(created.id(), page.issues().getFirst().issue().identity().id());
    sql("UPDATE taska.project_labels SET deleted_at=now() WHERE id='" + label + "'");
    assertEquals(0, as(A, ACTOR, "listIssuesForBoard", queries.board(request)).block(WAIT).total());
  }

  @Test
  void directoryMembershipUsesUuidRatherThanBatchPosition() {
    var reads = org.mockito.Mockito.mock(ru.taska.capability.ManagedDomainReads.class);
    var primary = new PrimaryIssueAccess(org.mockito.Mockito.mock(ru.taska.capability.TenantDecisionFacts.class), reads,
        org.mockito.Mockito.mock(ru.taska.security.tenant.RpcContextSecurity.class));
    var removed = UUID.randomUUID();
    var active = UUID.randomUUID();
    when(reads.memberships(A, List.of(removed, active))).thenReturn(Mono.just(
        ru.taska.api.b2b.v1.MembershipValidationBatch.newBuilder()
            .addItems(ru.taska.api.b2b.v1.MembershipValidation.newBuilder().setUserId(active.toString()).setFound(true)
                .setMembership(ru.taska.api.b2b.v1.MembershipSnapshot.newBuilder().setState(ru.taska.api.b2b.v1.Membership.StateValue.STATE_ACTIVE)))
            .addItems(ru.taska.api.b2b.v1.MembershipValidation.newBuilder().setUserId(removed.toString()).setFound(false)).build()));
    assertEquals(Set.of(active), as(A, ACTOR, "listIssuesForBoard", primary.directoryMembers(List.of(removed, active))).block(WAIT));
  }

  @Test
  void publicBoardAcceptsPublishedPageLimitAndOneCharacterQuery() {
    var created = seed(A, PROJECT, "query boundary");
    var metadata = org.mockito.Mockito.mock(TenantIssueMetadataApi.class);
    when(metadata.enrich(org.mockito.ArgumentMatchers.any(ru.taska.api.issue.v1.IssueResponse.class),
        org.mockito.ArgumentMatchers.anyString())).thenAnswer(call -> Mono.just(call.getArgument(0)));
    when(f.access.directoryMembers(anyList())).thenReturn(Mono.just(Set.of()));
    var api = new TenantIssueQueryApi(queries, f.access, metadata,
        new ru.taska.config.props.IssueProperties(null,
            new ru.taska.config.props.IssueProperties.Pagination(20, 100), null, null, null, null,
            new ru.taska.config.props.IssueProperties.Search(3), null));
    var q = ru.taska.api.issue.v1.ListIssuesForBoardRequestBody.newBuilder().setProjectId(PROJECT.toString())
        .setActorUserId(ACTOR.toString()).setIssueTypeKey("TASK").setStatusKey("TODO")
        .setPageSizePerColumn(200).setQuery("q").build();
    var page = as(A, ACTOR, "listIssuesForBoard", api.board(q)).block(WAIT);
    assertEquals(1, page.getTotalCount());
    assertEquals(1, page.getBoardReadVersion());
    assertEquals(created.id().toString(), page.getIssues(0).getId());
    assertFalse(page.getHasMore());
    assertEquals(DomainStatus.INVALID_ARGUMENT,
        denied(api.board(q.toBuilder().setPageSizePerColumn(201).build()), "listIssuesForBoard").getStatus());
  }

  @Test
  void attachmentCountsExcludePendingDeletionAndForeignScope() {
    var own = seed(A, PROJECT, "attachments");
    var foreign = seed(B, PROJECT, "foreign attachments");
    for (var tenant : List.of(A, B)) {
      var issue = tenant.equals(A) ? own.id() : foreign.id();
      for (String state : tenant.equals(A) ? List.of("CONFIRMED", "DELETE_PENDING") : List.of("CONFIRMED")) {
        var id = UUID.randomUUID();
        sql("INSERT INTO taska.attachment_object_manifest(id,tenant_id,project_id,issue_id,actor_id,object_key,staging_object_key,reservation_id,operation_id,generation,state,expected_bytes,confirmed_bytes,content_type,checksum_sha256,expires_at,created_at,staging_version_id,final_object_version,maximum_attachment_bytes,policy_version,request_hash,reservation_version) VALUES('"
            + id + "','" + tenant + "','" + PROJECT + "','" + issue + "','" + ACTOR + "','" + id + "','staging-" + id + "','" + UUID.randomUUID() + "','" + UUID.randomUUID() + "',1,'" + state
            + "',1,1,'text/plain',repeat('a',64),now()+interval '1 hour',now(),'staging-v','final-v',1,1,repeat('b',64),1)");
        sql("INSERT INTO taska.issue_attachments(id,tenant_id,project_id,issue_id,uploaded_by,file_name,content_type,size_bytes,checksum,created_at,object_key,object_version) VALUES('"
            + id + "','" + tenant + "','" + PROJECT + "','" + issue + "','" + ACTOR + "','owned.txt','text/plain',1,repeat('a',64),now(),'" + id + "','final-v')");
      }
    }
    var counts = as(A, ACTOR, "listIssuesForBoard", queries.attachmentCounts(PROJECT, List.of(own.id(), foreign.id()))).block(WAIT);
    assertEquals(java.util.Map.of(own.id(), 1), counts);
  }

}
