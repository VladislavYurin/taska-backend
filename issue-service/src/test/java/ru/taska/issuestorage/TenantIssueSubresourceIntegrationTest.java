package ru.taska.issuestorage;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static ru.taska.security.tenant.IssueStorageTestContext.as;
import static ru.taska.security.tenant.IssueStorageTestContext.attributed;
import static ru.taska.security.tenant.IssueStorageTestContext.gateway;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import reactor.core.publisher.Mono;
import ru.taska.api.issue.v1.AddIssueCommentRequestBody;
import ru.taska.api.issue.v1.ListIssueCommentsRequestBody;
import ru.taska.api.issue.v1.AddIssueWorklogBody;
import ru.taska.api.issue.v1.DeleteIssueWorklogBody;
import ru.taska.api.issue.v1.ListIssueWorklogsBody;
import ru.taska.api.issue.v1.UpdateIssueWorklogBody;
import ru.taska.domain.WorklogDatePolicy;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.issuestorage.TenantIssueSubresourceStore.Change;
import ru.taska.issuestorage.TenantIssueSubresourceStore.Entry;
import ru.taska.issuestorage.TenantIssueSubresourceStore.Kind;
import ru.taska.issuestorage.TenantIssueSubresourceStore.Operation;

/** Реальные PostgreSQL, LOGIN приложения, RLS/FK и атомарность всех эффектов. */
@Testcontainers
@Timeout(120)
class TenantIssueSubresourceIntegrationTest {
  @Container static final PostgreSQLContainer<?> pg = TenantIssueStorageIntegrationTest.pg;
  static final UUID A = TenantIssueStorageIntegrationTest.A,
      B = TenantIssueStorageIntegrationTest.B,
      ACTOR = TenantIssueStorageIntegrationTest.ACTOR,
      PROJECT = TenantIssueStorageIntegrationTest.PROJECT;
  static final Duration WAIT = Duration.ofSeconds(30);
  static final TenantIssueStorageIntegrationTest fixtures = new TenantIssueStorageIntegrationTest();
  static TenantIssueSubresourceStore store;
  UUID issue;

  @BeforeAll
  static void setup() throws Exception {
    TenantIssueStorageIntegrationTest.setup();
    store =
        new TenantIssueSubresourceStore(
            TenantIssueStorageIntegrationTest.tx,
            TenantIssueStorageIntegrationTest.json,
            Clock.systemUTC());
  }

  @AfterAll
  static void close() {
    TenantIssueStorageIntegrationTest.close();
  }

  @BeforeEach
  void reset() {
    fixtures.reset();
    issue = fixtures.create(A, "subresources").id();
    TenantIssueStorageIntegrationTest.sql("UPDATE taska.issues SET remaining_estimate_minutes=120");
  }

  TenantIssueAccess.Permit permit(
      UUID tenant, UUID actor, UUID project, boolean manage, boolean admin) {
    return new TenantIssueAccess.Permit(
        tenant,
        actor,
        "subresource",
        project,
        Instant.now().plusSeconds(60),
        false,
        false,
        Set.of(),
        manage,
        admin);
  }

  Entry run(UUID tenant, UUID actor, UUID project, Change q, boolean manage, boolean admin) {
    return as(
            tenant,
            actor,
            "subresource",
            store.mutate(permit(tenant, actor, project, manage, admin), q))
        .block(WAIT);
  }

  Change change(
      Kind kind,
      Operation op,
      UUID resource,
      String text,
      Integer minutes,
      Integer version,
      String key) {
    return new Change(
        kind,
        op,
        issue,
        resource,
        text,
        minutes,
        kind == Kind.WORKLOG ? LocalDate.of(2026, 1, 1) : null,
        version,
        key);
  }

  Entry run(Change q) {
    return run(A, ACTOR, PROJECT, q, false, false);
  }

  String state() {
    return TenantIssueStorageIntegrationTest.operator
        .sql(
            "SELECT"
                + " jsonb_build_object('spent',time_spent_minutes,'remaining',remaining_estimate_minutes,'version',version,'history',(SELECT"
                + " count(*) FROM taska.issue_history),'outbox',(SELECT count(*) FROM"
                + " taska.outbox_events),'receipts',(SELECT count(*) FROM"
                + " taska.issue_subresource_receipts))::text AS s FROM taska.issues WHERE id=:i")
        .bind("i", issue)
        .map((r, m) -> r.get("s", String.class))
        .one()
        .block(WAIT);
  }

  private <L, R> reactor.util.function.Tuple2<L, R> concurrentWorklogs(Mono<L> left, Mono<R> right)
      throws Exception {
    // Hold the real issue row until both app connections are waiting to modify it.
    try (var lock = java.sql.DriverManager.getConnection(pg.getJdbcUrl(), pg.getUsername(), pg.getPassword());
         var query = lock.prepareStatement("SELECT id FROM taska.issues WHERE id=? FOR UPDATE")) {
      lock.setAutoCommit(false);
      query.setObject(1, issue);
      try (var row = query.executeQuery()) {
        assertTrue(row.next());
      }
      var attempts = Mono.zip(left, right).toFuture();
      try {
        Mono.defer(() -> TenantIssueStorageIntegrationTest.operator.sql("""
            SELECT count(*) n FROM pg_stat_activity
            WHERE datname=current_database() AND usename='taska_issue_app'
              AND wait_event_type='Lock' AND query LIKE '%taska.issues%FOR UPDATE%'
            """).map((r, m) -> r.get("n", Long.class)).one())
            .repeatWhen(done -> done.delayElements(Duration.ofMillis(25)))
            .filter(n -> n == 2).next().block(WAIT);
      } finally {
        lock.rollback();
      }
      return attempts.get(WAIT.toSeconds(), TimeUnit.SECONDS);
    }
  }

  private void assertWorklogEffects(int minutes, int active, Set<String> expected) {
    var db = TenantIssueStorageIntegrationTest.operator;
    int count = expected.size();
    var totals = db.sql("""
        SELECT i.time_spent_minutes, i.remaining_estimate_minutes, i.version,
               sum(w.spent_minutes) FILTER (WHERE w.deleted_at IS NULL) AS minutes,
               count(*) FILTER (WHERE w.deleted_at IS NULL) AS active, count(*) AS entries
        FROM taska.issues i JOIN taska.issue_worklogs w ON i.id=w.issue_id AND i.tenant_id=w.tenant_id
        WHERE i.id=:issue AND i.tenant_id=:tenant AND w.author_user_id=:actor
        GROUP BY i.id,i.time_spent_minutes,i.remaining_estimate_minutes,i.version
        """).bind("issue", issue).bind("tenant", A).bind("actor", ACTOR)
        .fetch().one().block(WAIT);
    assertEquals(minutes, totals.get("time_spent_minutes"));
    assertEquals(120 - minutes, totals.get("remaining_estimate_minutes"));
    assertEquals(1 + count, totals.get("version"));
    assertEquals((long) minutes, totals.get("minutes"));
    assertEquals((long) active, totals.get("active"));
    assertEquals(2L, totals.get("entries"));
    assertEquals(count, fixtures.count("issue_subresource_receipts"));
    assertEquals(1 + count, fixtures.count("outbox_events"));
    assertEquals(1 + count, fixtures.count("issue_history"));
    var events = db.sql("""
        SELECT e.aggregate_version, e.event_type || ':' || (e.payload->>'resourceId')
                 || ':' || (e.payload->>'version') AS effect
        FROM taska.outbox_events e JOIN taska.issue_history h
          ON h.tenant_id=e.tenant_id AND h.issue_id=e.aggregate_id
          AND h.event_type=e.event_type AND h.payload=e.payload
        WHERE e.tenant_id=:tenant AND h.issue_id=:issue AND h.actor_user_id=:actor
          AND h.event_type LIKE 'WORKLOG_%'
        ORDER BY e.aggregate_version
        """).bind("tenant", A).bind("issue", issue).bind("actor", ACTOR)
        .fetch().all().collectList().block(WAIT);
    assertEquals(count, events.size());
    assertEquals(expected, events.stream().map(row -> row.get("effect"))
        .collect(java.util.stream.Collectors.toSet()));
    for (int n = 0; n < count; n++) {
      assertEquals(2L + n, events.get(n).get("aggregate_version"));
    }
  }

  @Test
  void concurrentAddsThenUpdateAndDeleteOfDifferentWorklogsKeepExactTotalsAndEvents()
      throws Exception {
    var clock = Clock.fixed(Instant.parse("2026-01-02T00:00:00Z"), java.time.ZoneOffset.UTC);
    var api = api(1, clock);
    var add = AddIssueWorklogBody.newBuilder()
        .setIssueId(issue.toString()).setProjectId(PROJECT.toString())
        .setActorUserId(ACTOR.toString()).setWorkDate("2026-01-01");
    var left = add.setSpentMinutes(20).setIdempotencyKey("add-left").build();
    var right = add.setSpentMinutes(35).setIdempotencyKey("add-right").build();
    var created = concurrentWorklogs(
        as(A, ACTOR, "subresource", api.addIssueWorklog(left)),
        as(A, ACTOR, "subresource", api.addIssueWorklog(right)));
    var first = created.getT1().getWorklog();
    var second = created.getT2().getWorklog();
    assertFalse(first.getId().equals(second.getId()));
    assertEquals(20, first.getSpentMinutes());
    assertEquals(35, second.getSpentMinutes());
    assertEquals(1, first.getVersion());
    assertEquals(1, second.getVersion());
    var one = "WORKLOG_ADDED:" + first.getId() + ":1";
    var two = "WORKLOG_ADDED:" + second.getId() + ":1";
    assertWorklogEffects(55, 2, Set.of(one, two));
    assertEquals(created.getT1(), as(A, ACTOR, "subresource", api.addIssueWorklog(left)).block(WAIT));
    assertEquals(created.getT2(), as(A, ACTOR, "subresource", api.addIssueWorklog(right)).block(WAIT));
    var update = UpdateIssueWorklogBody.newBuilder()
        .setProjectId(PROJECT.toString()).setIssueId(issue.toString())
        .setActorUserId(ACTOR.toString()).setWorklogId(first.getId())
        .setSpentMinutes(50).setExpectedVersion(1).setIdempotencyKey("update-left").build();
    var other = UUID.randomUUID();
    var otherApi = api(1, clock, other);
    var otherUpdate = update.toBuilder().setActorUserId(other.toString())
        .setSpentMinutes(90).setIdempotencyKey("other").build();
    var rejected = assertThrows(DomainException.class,
        () -> as(A, other, "subresource", otherApi.updateIssueWorklog(otherUpdate)).block(WAIT));
    assertEquals(DomainStatus.PERMISSION_DENIED, rejected.getStatus());
    assertEquals("RESOURCE_AUTHOR_REQUIRED", rejected.getDetails().get("code"));
    assertWorklogEffects(55, 2, Set.of(one, two));

    var delete = DeleteIssueWorklogBody.newBuilder()
        .setProjectId(PROJECT.toString()).setIssueId(issue.toString())
        .setActorUserId(ACTOR.toString()).setWorklogId(second.getId())
        .setExpectedVersion(1).setIdempotencyKey("delete-right").build();
    var changed = concurrentWorklogs(
        as(A, ACTOR, "subresource", api.updateIssueWorklog(update)),
        as(A, ACTOR, "subresource", api.deleteIssueWorklog(delete)));
    var updated = changed.getT1().getWorklog();
    var deleted = changed.getT2().getWorklog();
    assertEquals(first.getId(), updated.getId());
    assertEquals(50, updated.getSpentMinutes());
    assertEquals(second.getId(), deleted.getId());
    assertEquals(2, updated.getVersion());
    assertEquals(2, deleted.getVersion());
    var effects = Set.of(one, two, "WORKLOG_UPDATED:" + first.getId() + ":2",
        "WORKLOG_DELETED:" + second.getId() + ":2");
    assertWorklogEffects(50, 1, effects);
    assertEquals(changed.getT1(), as(A, ACTOR, "subresource", api.updateIssueWorklog(update)).block(WAIT));
    assertEquals(changed.getT2(), as(A, ACTOR, "subresource", api.deleteIssueWorklog(delete)).block(WAIT));
    var list = ListIssueWorklogsBody.newBuilder().setIssueId(issue.toString())
        .setProjectId(PROJECT.toString()).setActorUserId(ACTOR.toString()).build();
    var page = as(A, ACTOR, "subresource", api.listIssueWorklogs(list)).block(WAIT);
    assertEquals(1, page.getTotalCount());
    assertEquals(List.of(updated), page.getWorklogsList());
    assertWorklogEffects(50, 1, effects);
  }

  @Test
  void worklogReplayVersionAndSoftDeletePreserveAtomicTotals() {
    var add = change(Kind.WORKLOG, Operation.CREATE, null, "Приватный текст", 30, null, "add");
    var first = run(add);
    String after = state();
    assertEquals(first, run(add));
    assertEquals(after, state());
    var update = change(Kind.WORKLOG, Operation.UPDATE, first.id(), "Изменено", 50, 1, "update");
    var updated = run(update);
    assertEquals(2, updated.version());
    assertEquals(updated, run(update));
    assertTrue(state().contains("\"spent\": 50"));
    assertTrue(state().contains("\"remaining\": 70"));
    after = state();
    assertEquals(
        DomainStatus.ABORTED,
        assertThrows(
                DomainException.class,
                () -> run(change(Kind.WORKLOG, Operation.UPDATE, first.id(), null, 90, 1, "stale")))
            .getStatus());
    assertEquals(after, state());
    var textOnly =
        run(change(Kind.WORKLOG, Operation.UPDATE, first.id(), "Пояснение", null, 2, "text-only"));
    assertEquals(3, textOnly.version());
    assertTrue(state().contains("\"spent\": 50"));
    assertTrue(state().contains("\"remaining\": 70"));
    var deleted = run(change(Kind.WORKLOG, Operation.DELETE, first.id(), null, null, 3, "delete"));
    assertEquals(
        deleted, run(change(Kind.WORKLOG, Operation.DELETE, first.id(), null, null, 3, "delete")));
    String afterDelete = state();
    assertEquals(
        DomainStatus.NOT_FOUND,
        assertThrows(
                DomainException.class,
                () ->
                    run(
                        change(
                            Kind.WORKLOG,
                            Operation.UPDATE,
                            first.id(),
                            null,
                            null,
                            null,
                            "update-deleted")))
            .getStatus());
    assertEquals(afterDelete, state());
    assertTrue(state().contains("\"spent\": 0"));
    assertTrue(state().contains("\"remaining\": 120"));
    String events =
        TenantIssueStorageIntegrationTest.operator
            .sql("SELECT string_agg(payload::text,'') AS s FROM taska.outbox_events")
            .map((r, m) -> r.get("s", String.class))
            .one()
            .block(WAIT);
    assertFalse(events.contains("Приватный"));
    assertFalse(events.contains("Изменено"));
  }

  @Test
  void tenantProjectIssueAuthorAndReceiptHashRefusalsHaveNoEffects() {
    var add = change(Kind.COMMENT, Operation.CREATE, null, "Текст", null, null, "add");
    var comment = run(add);
    String before = state();
    assertThrows(DomainException.class, () -> run(B, ACTOR, PROJECT, add, false, false));
    assertThrows(DomainException.class, () -> run(A, ACTOR, UUID.randomUUID(), add, false, false));
    assertThrows(
        DomainException.class,
        () ->
            run(
                A,
                UUID.randomUUID(),
                PROJECT,
                change(
                    Kind.COMMENT, Operation.DELETE, comment.id(), null, null, 1, "foreign-author"),
                true,
                false));
    assertEquals(
        DomainStatus.ALREADY_EXISTS,
        assertThrows(
                DomainException.class,
                () ->
                    run(
                        change(
                            Kind.COMMENT,
                            Operation.CREATE,
                            null,
                            "Другой текст",
                            null,
                            null,
                            "add")))
            .getStatus());
    var foreign =
        new Change(
            Kind.COMMENT,
            Operation.DELETE,
            UUID.randomUUID(),
            comment.id(),
            null,
            null,
            null,
            1,
            "wrong-issue");
    assertThrows(DomainException.class, () -> run(foreign));
    assertEquals(before, state());
    TenantIssueStorageIntegrationTest.sql("UPDATE taska.issues SET deleted_at=now()");
    assertThrows(DomainException.class, () -> run(add));
    assertEquals(before, state());
  }

  @Test
  void concurrentCasHasOneWinnerAndOneSetOfEffects() throws Exception {
    var first = run(change(Kind.WORKLOG, Operation.CREATE, null, null, 10, null, "initial"));
    var a =
        as(
                A,
                ACTOR,
                "subresource",
                store.mutate(
                    permit(A, ACTOR, PROJECT, false, false),
                    change(Kind.WORKLOG, Operation.UPDATE, first.id(), null, 30, 1, "parallel-a")))
            .materialize()
            .toFuture();
    var b =
        as(
                A,
                ACTOR,
                "subresource",
                store.mutate(
                    permit(A, ACTOR, PROJECT, false, false),
                    change(Kind.WORKLOG, Operation.UPDATE, first.id(), null, 40, 1, "parallel-b")))
            .materialize()
            .toFuture();
    var results = List.of(a.get(30, TimeUnit.SECONDS), b.get(30, TimeUnit.SECONDS));
    assertEquals(1, results.stream().filter(r -> r.isOnNext()).count());
    assertEquals(
        1,
        results.stream()
            .filter(
                r ->
                    r.isOnError()
                        && r.getThrowable() instanceof DomainException d
                        && d.getStatus() == DomainStatus.ABORTED)
            .count());
    assertEquals(2, fixtures.count("issue_subresource_receipts"));
    assertEquals(3, fixtures.count("issue_history"));
  }

  @Test
  void failedOutboxRollsBackChildTotalsHistoryAndReceipt() {
    String before = state();
    TenantIssueStorageIntegrationTest.sql(
        "ALTER TABLE taska.outbox_events ADD CONSTRAINT reject_worklog CHECK(event_type NOT LIKE"
            + " 'WORKLOG_%')");
    try {
      assertThrows(
          RuntimeException.class,
          () -> run(change(Kind.WORKLOG, Operation.CREATE, null, null, 30, null, "rollback")));
    } finally {
      TenantIssueStorageIntegrationTest.sql(
          "ALTER TABLE taska.outbox_events DROP CONSTRAINT reject_worklog");
    }
    assertEquals(before, state());
    assertEquals(0, fixtures.count("issue_worklogs"));
  }

  @Test
  void commentKeepsCreationChannelWhileHistoryAttributesEachMutationSeparately() {
    var api = api();
    var token = UUID.randomUUID();
    var add = AddIssueCommentRequestBody.newBuilder()
        .setProjectId(PROJECT.toString())
        .setIssueId(issue.toString())
        .setAuthorUserId(ACTOR.toString())
        .setBody("Первый текст")
        .setIdempotencyKey("comment-mcp")
        .build();
    var created =
        attributed(gateway(A, ACTOR, "subresource", "MCP", token), api.addIssueComment(add))
            .block(WAIT).getComment();
    assertEquals("MCP", created.getChannel());
    assertFalse(created.toString().contains(token.toString()));
    assertEquals(created,
        attributed(gateway(A, ACTOR, "subresource", "UI", null), api.addIssueComment(add))
            .block(WAIT).getComment());
    var permit = permit(A, ACTOR, PROJECT, false, false);
    var edit = change(Kind.COMMENT, Operation.UPDATE, UUID.fromString(created.getId()),
        "Второй текст", null, 1, "comment-edit");
    attributed(gateway(A, ACTOR, "subresource", "UI", null), store.mutate(permit, edit))
        .block(WAIT);
    var work = change(Kind.WORKLOG, Operation.CREATE, null, "Работа", 30, null, "work");
    attributed(gateway(A, ACTOR, "subresource", "API_TOKEN", token), store.mutate(permit, work))
        .block(WAIT);
    var list = ListIssueCommentsRequestBody.newBuilder()
        .setActorUserId(ACTOR.toString())
        .setProjectId(PROJECT.toString())
        .setIssueId(issue.toString())
        .build();
    var comments = as(A, ACTOR, "subresource", api.listIssueComments(list)).block(WAIT);
    assertEquals(1, comments.getTotalCount());
    assertEquals("MCP", comments.getComments(0).getChannel());
    assertEquals("Второй текст", comments.getComments(0).getBody());
    var history = as(A, ACTOR, "subresource",
        TenantIssueStorageIntegrationTest.store.execute(s -> s.history(issue, permit))).block(WAIT);
    assertEquals(4, history.size());
    assertFalse(history.getFirst().hasChannel());
    assertEquals(List.of("", "MCP", "UI", "API_TOKEN"),
        history.stream().map(e -> e.getChannel()).toList());
    assertFalse(history.toString().contains(token.toString()));
    assertEquals(0, fixtures.count("issue_history WHERE token_id IS NOT NULL"));
    assertEquals(0, fixtures.count("issue_subresource_receipts WHERE result::text LIKE '%" + token + "%'"));
  }

  @Test
  void wrongPeerCannotStampCommentEvenWithMatchingUserToken() {
    var forged = gateway(A, ACTOR, "subresource", "MCP", UUID.randomUUID()).toBuilder();
    forged.getContextBuilder().setIssuerService("project-service");
    forged.getHeaderBuilder().setNodeId("project-service");
    var add = change(Kind.COMMENT, Operation.CREATE, null, "Текст", null, null, "wrong-peer");
    var before = state();
    var error = assertThrows(DomainException.class,
        () -> attributed(forged.build(), store.mutate(permit(A, ACTOR, PROJECT, false, false), add))
            .block(WAIT));
    assertEquals(DomainStatus.PERMISSION_DENIED, error.getStatus());
    assertEquals(before, state());
    assertEquals(0, fixtures.count("issue_comments"));
  }

  @Test
  void authorPlaceholderUsesCurrentDirectoryAndDoesNotRewriteBody() {
    var metadata =
        new TenantIssueMetadataStore(
            TenantIssueStorageIntegrationTest.tx,
            TenantIssueStorageIntegrationTest.json,
            Clock.systemUTC());
    TenantIssueAccess access = org.mockito.Mockito.mock(TenantIssueAccess.class);
    org.mockito.Mockito.when(
            access.authorize(
                org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.any()))
        .thenReturn(Mono.just(permit(A, ACTOR, PROJECT, false, false)));
    var profiles = new java.util.HashMap<UUID, ru.taska.api.common.v1.UserSummaryResponse>();
    profiles.put(
        ACTOR,
        ru.taska.api.common.v1.UserSummaryResponse.newBuilder()
            .setId(ACTOR.toString())
            .setDisplayName("Текущее имя")
            .build());
    var api =
        new TenantIssueSubresourceApi(
            store, metadata, access, ids -> Mono.just(Map.copyOf(profiles)), 20, 100,
            new WorklogDatePolicy(1, Clock.systemDefaultZone()));
    var q =
        AddIssueCommentRequestBody.newBuilder()
            .setProjectId(PROJECT.toString())
            .setIssueId(issue.toString())
            .setAuthorUserId(ACTOR.toString())
            .setBody("Свободный текст сохраняется")
            .setIdempotencyKey("author")
            .build();
    assertEquals(
        "Текущее имя",
        as(A, ACTOR, "subresource", api.addIssueComment(q))
            .block(WAIT)
            .getComment()
            .getAuthor()
            .getDisplayName());
    profiles.clear();
    var list =
        ListIssueCommentsRequestBody.newBuilder()
            .setActorUserId(ACTOR.toString())
            .setProjectId(PROJECT.toString())
            .setIssueId(issue.toString())
            .build();
    var result = as(A, ACTOR, "subresource", api.listIssueComments(list)).block(WAIT);
    assertFalse(result.getComments(0).hasAuthor());
    assertEquals(ACTOR.toString(), result.getComments(0).getAuthorUserId());
    assertEquals(q.getBody(), result.getComments(0).getBody());
    assertEquals(
        1,
        as(A, ACTOR, "subresource", api.listIssueComments(list.toBuilder().setPage(50).build()))
            .block(WAIT)
            .getTotalCount());
  }

  private TenantIssueSubresourceApi api() {
    return api(1, Clock.systemDefaultZone());
  }

  private TenantIssueSubresourceApi api(int maxFutureDays, Clock clock) {
    return api(maxFutureDays, clock, ACTOR);
  }

  private TenantIssueSubresourceApi api(int maxFutureDays, Clock clock, UUID actor) {
    var metadata =
        new TenantIssueMetadataStore(
            TenantIssueStorageIntegrationTest.tx,
            TenantIssueStorageIntegrationTest.json,
            Clock.systemUTC());
    TenantIssueAccess access = org.mockito.Mockito.mock(TenantIssueAccess.class);
    org.mockito.Mockito.when(
            access.authorize(
                org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.any()))
        .thenReturn(Mono.just(permit(A, actor, PROJECT, false, false)));
    return new TenantIssueSubresourceApi(
        store, metadata, access, ids -> Mono.just(Map.of()), 20, 100, new WorklogDatePolicy(maxFutureDays, clock));
  }

  @Test
  void worklogApiRejectsChangedReplayZeroMinutesAndForgedActorBeforeEffects() {
    var api = api();
    var q =
        ru.taska.api.issue.v1.AddIssueWorklogBody.newBuilder()
            .setProjectId(PROJECT.toString())
            .setIssueId(issue.toString())
            .setActorUserId(ACTOR.toString())
            .setSpentMinutes(30)
            .setWorkDate("2026-01-01")
            .setIdempotencyKey("api-replay")
            .build();
    var first = as(A, ACTOR, "subresource", api.addIssueWorklog(q)).block(WAIT);
    String before = state();
    assertEquals(first, as(A, ACTOR, "subresource", api.addIssueWorklog(q)).block(WAIT));
    assertEquals(
        DomainStatus.ALREADY_EXISTS,
        assertThrows(
                DomainException.class,
                () ->
                    as(
                            A,
                            ACTOR,
                            "subresource",
                            api.addIssueWorklog(q.toBuilder().setSpentMinutes(40).build()))
                        .block(WAIT))
            .getStatus());
    var zero =
        ru.taska.api.issue.v1.UpdateIssueWorklogBody.newBuilder()
            .setProjectId(PROJECT.toString())
            .setIssueId(issue.toString())
            .setActorUserId(ACTOR.toString())
            .setWorklogId(first.getWorklog().getId())
            .setSpentMinutes(0)
            .setExpectedVersion(1)
            .setIdempotencyKey("invalid-zero")
            .build();
    assertEquals(
        DomainStatus.INVALID_ARGUMENT,
        assertThrows(
                DomainException.class,
                () -> as(A, ACTOR, "subresource", api.updateIssueWorklog(zero)).block(WAIT))
            .getStatus());
    assertEquals(
        DomainStatus.PERMISSION_DENIED,
        assertThrows(
                DomainException.class,
                () ->
                    as(
                            A,
                            ACTOR,
                            "subresource",
                            api.addIssueWorklog(
                                q.toBuilder()
                                    .setActorUserId(UUID.randomUUID().toString())
                                    .setIdempotencyKey("forged")
                                    .build()))
                        .block(WAIT))
            .getStatus());
    assertEquals(
        DomainStatus.PERMISSION_DENIED,
        assertThrows(
                DomainException.class,
                () -> as(A, null, "subresource", api.addIssueWorklog(q)).block(WAIT))
            .getStatus());
    assertEquals(before, state());
  }

  @Test
  void databaseCompositeFkAndRlsRejectMalformedLinksUnderAppLogin() {
    String before = state();
    var insert =
        TenantIssueStorageIntegrationTest.tx.execute(
            db ->
                db.sql(
                        "INSERT INTO"
                            + " taska.issue_comments(tenant_id,project_id,issue_id,id,author_user_id,body,created_at,updated_at,version)"
                            + " VALUES(:t,:p,:i,:id,:a,'Owned',now(),now(),1)")
                    .bind("t", A)
                    .bind("p", UUID.randomUUID())
                    .bind("i", issue)
                    .bind("id", UUID.randomUUID())
                    .bind("a", ACTOR)
                    .fetch()
                    .rowsUpdated());
    var fk =
        assertThrows(RuntimeException.class, () -> as(A, ACTOR, "subresource", insert).block(WAIT));
    assertEquals("23503", TenantIssueStorageIntegrationTest.state(fk));
    var rls =
        assertThrows(RuntimeException.class, () -> as(B, ACTOR, "subresource", insert).block(WAIT));
    assertEquals("42501", TenantIssueStorageIntegrationTest.state(rls));
    assertEquals(before, state());
    assertEquals(0, fixtures.count("issue_comments"));
  }

  @Test
  void physicalIssueCleanupCascadesBusinessDataAndReplayPayloads() {
    run(
        change(
            Kind.COMMENT,
            Operation.CREATE,
            null,
            "Удаляемые данные",
            null,
            null,
            "cleanup-comment"));
    run(
        change(
            Kind.WORKLOG, Operation.CREATE, null, "Удаляемый учёт", 30, null, "cleanup-worklog"));
    assertEquals(2, fixtures.count("issue_subresource_receipts"));
    assertEquals(
        1L,
        as(
                A,
                ACTOR,
                "subresource",
                TenantIssueStorageIntegrationTest.tx.execute(
                    db ->
                        db.sql("DELETE FROM taska.issues WHERE tenant_id=:t AND id=:i")
                            .bind("t", A)
                            .bind("i", issue)
                            .fetch()
                            .rowsUpdated()))
            .block(WAIT));
    for (String table : List.of("issue_comments", "issue_worklogs", "issue_subresource_receipts"))
      assertEquals(0, fixtures.count(table));
  }

  @Test
  void worklogDatesHonorConfiguredBoundaryAndEmptyUpdatePreservesState() {
    var api = api(3, Clock.fixed(Instant.parse("2026-12-01T22:30:00Z"), java.time.ZoneId.of("Europe/Moscow")));
    var list =
        ListIssueWorklogsBody.newBuilder()
            .setProjectId(PROJECT.toString())
            .setIssueId(issue.toString())
            .setActorUserId(ACTOR.toString())
            .build();
    var empty = as(A, ACTOR, "subresource", api.listIssueWorklogs(list)).block(WAIT);
    assertEquals(0, empty.getWorklogsCount());
    assertEquals(3, empty.getMaxFutureDays());
    assertEquals("2026-12-05", empty.getLatestWorkDate());
    var q =
        ru.taska.api.issue.v1.AddIssueWorklogBody.newBuilder()
            .setProjectId(PROJECT.toString())
            .setIssueId(issue.toString())
            .setActorUserId(ACTOR.toString())
            .setSpentMinutes(30)
            .setWorkDate(empty.getLatestWorkDate())
            .setIdempotencyKey("date-boundary")
            .build();
    var first = as(A, ACTOR, "subresource", api.addIssueWorklog(q)).block(WAIT);
    String before = state();
    assertEquals("2026-12-05", first.getWorklog().getWorkDate());
    assertEquals(
        DomainStatus.INVALID_ARGUMENT,
        assertThrows(
                DomainException.class,
                () ->
                    as(
                            A,
                            ACTOR,
                            "subresource",
                            api.addIssueWorklog(
                                q.toBuilder()
                                    .setWorkDate("2026-12-06")
                                    .setIdempotencyKey("future-create")
                                    .build()))
                        .block(WAIT))
            .getStatus());
    var update =
        ru.taska.api.issue.v1.UpdateIssueWorklogBody.newBuilder()
            .setProjectId(PROJECT.toString())
            .setIssueId(issue.toString())
            .setActorUserId(ACTOR.toString())
            .setWorklogId(first.getWorklog().getId())
            .setIdempotencyKey("empty-update")
            .build();
    assertEquals(
        DomainStatus.INVALID_ARGUMENT,
        assertThrows(
                DomainException.class,
                () -> as(A, ACTOR, "subresource", api.updateIssueWorklog(update)).block(WAIT))
            .getStatus());
    assertEquals(
        DomainStatus.INVALID_ARGUMENT,
        assertThrows(
                DomainException.class,
                () ->
                    as(
                            A,
                            ACTOR,
                            "subresource",
                            api.updateIssueWorklog(
                                update.toBuilder()
                                    .setWorkDate("2026-12-06")
                                    .setIdempotencyKey("future-update")
                                    .build()))
                        .block(WAIT))
            .getStatus());
    assertEquals(before, state());
  }
}
