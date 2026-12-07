package ru.taska.issuestorage;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;
import static ru.taska.security.tenant.IssueStorageTestContext.as;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.*;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import ru.taska.api.issue.v1.*;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.security.tenant.VerifiedTenantContext;

/** Настоящий app LOGIN, составные FK/RLS, конкуренция и атомарность PostgreSQL. */
@Testcontainers
@Timeout(120)
class TenantIssueLinkIntegrationTest {
  @Container static final PostgreSQLContainer<?> pg = TenantIssueStorageIntegrationTest.pg;
  static final UUID A = TenantIssueStorageIntegrationTest.A,
      B = TenantIssueStorageIntegrationTest.B,
      ACTOR = TenantIssueStorageIntegrationTest.ACTOR,
      PROJECT = TenantIssueStorageIntegrationTest.PROJECT;
  static final Duration WAIT = Duration.ofSeconds(30);
  static final TenantIssueStorageIntegrationTest fixtures = new TenantIssueStorageIntegrationTest();
  static TenantIssueLinkStore store;
  TenantIssueLinkApi api;
  UUID source, target;
  Set<UUID> denied = new HashSet<>();
  boolean expired, audit;
  TenantIssueAccess access;

  @BeforeAll
  static void setup() throws Exception {
    TenantIssueStorageIntegrationTest.setup();
    store =
        new TenantIssueLinkStore(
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
    source = fixtures.create(A, "link-source").id();
    target = fixtures.create(A, "link-target").id();
    denied.clear();
    expired = false;
    audit = false;
    access = mock(TenantIssueAccess.class);
    when(access.authorize(any(), any(), any()))
        .thenAnswer(
            call ->
                VerifiedTenantContext.current()
                    .flatMap(
                        c -> {
                          if (denied.contains(call.getArgument(2, UUID.class)))
                            return Mono.error(
                                new DomainException(
                                    DomainStatus.PERMISSION_DENIED, "CURRENT_POLICY_DENIED"));
                          return Mono.just(
                              new TenantIssueAccess.Permit(
                                  UUID.fromString(c.tenantId()),
                                  UUID.fromString(c.actorId()),
                                  c.action(),
                                  call.getArgument(1, UUID.class),
                                  Instant.now().plusSeconds(expired ? -1 : 30),
                                  false,
                                  audit,
                                  Set.of()));
                        }));
    api = new TenantIssueLinkApi(store, access);
  }

  <T> T run(String op, Mono<T> work) {
    return as(A, ACTOR, op, work).block(WAIT);
  }

  CreateIssueLinkRequestBody create(UUID s, UUID t, IssueLinkType type) {
    return CreateIssueLinkRequestBody.newBuilder()
        .setSourceIssueId(s.toString())
        .setTargetIssueId(t.toString())
        .setActorUserId(ACTOR.toString())
        .setLinkType(type)
        .build();
  }

  IssueLinkResponse create(IssueLinkType type) {
    return run("createIssueLink", api.create(create(source, target, type)));
  }

  Mono<DeleteIssueLinkResponse> delete(UUID issue, String link) {
    return api.delete(
        DeleteIssueLinkBody.newBuilder()
            .setIssueId(issue.toString())
            .setLinkId(link)
            .setActorUserId(ACTOR.toString())
            .build());
  }

  Mono<ListIssueLinksResponse> list(UUID issue) {
    return api.list(
        ListIssueLinksRequestBody.newBuilder()
            .setIssueId(issue.toString())
            .setActorUserId(ACTOR.toString())
            .build());
  }

  DomainException failure(String op, Mono<?> work, DomainStatus status) {
    var error = assertThrows(DomainException.class, () -> run(op, work));
    assertEquals(status, error.getStatus());
    return error;
  }

  long count(String table) {
    return fixtures.count(table);
  }

  long number(String sql) {
    return TenantIssueStorageIntegrationTest.operator
        .sql(sql)
        .map((r, m) -> ((Number) r.get(0)).longValue())
        .one()
        .block(WAIT);
  }

  int version(UUID id) {
    return run("getIssue", store.issue(id, true)).version();
  }

  String state() {
    return TenantIssueStorageIntegrationTest.operator
        .sql(
            """
            SELECT jsonb_build_object(
              'issues',(SELECT jsonb_agg(to_jsonb(i) ORDER BY id) FROM taska.issues i),
              'links',(SELECT jsonb_agg(to_jsonb(l) ORDER BY id) FROM taska.issue_links l),
              'history',(SELECT count(*) FROM taska.issue_history),
              'outbox',(SELECT count(*) FROM taska.outbox_events),
              'audit',(SELECT count(*) FROM taska.issue_authorization_audit))::text value
            """)
        .map((r, m) -> r.get("value", String.class))
        .one()
        .block(WAIT);
  }

  UUID otherProject() {
    return fixtures
        .create(
            A,
            ACTOR,
            "createIssue",
            UUID.randomUUID().toString(),
            new TenantIssueStore.CreateIssue(
                UUID.randomUUID(),
                "OTHER",
                "TASK",
                "Hidden project title",
                "private",
                "TODO",
                "MEDIUM",
                null,
                null,
                null,
                null,
                null,
                null))
        .block(WAIT)
        .id();
  }

  List<IssueHistoryResponse> history(UUID id) {
    return run(
        "getIssue",
        TenantIssueStorageIntegrationTest.store.execute(
            s ->
                s.history(
                    id,
                    new TenantIssueAccess.Permit(
                        A,
                        ACTOR,
                        "getIssue",
                        PROJECT,
                        Instant.now().plusSeconds(30),
                        false,
                        false,
                        Set.of()))));
  }

  @Test
  void directedViewsAndEffectsBelongToBothIssues() {
    var link = create(IssueLinkType.ISSUE_LINK_TYPE_BLOCKS);
    assertEquals(2, version(source));
    assertEquals(2, version(target));
    assertEquals(4, count("issue_history"));
    assertEquals(4, count("outbox_events"));
    var left = run("listIssueLinks", list(source)).getIssueLinks(0);
    var right = run("listIssueLinks", list(target)).getIssueLinks(0);
    assertEquals(IssueLinkViewType.ISSUE_LINK_VIEW_TYPE_BLOCKS, left.getViewLinkType());
    assertEquals(IssueLinkViewType.ISSUE_LINK_VIEW_TYPE_IS_BLOCKED_BY, right.getViewLinkType());
    assertEquals(target.toString(), left.getTarget().getId());
    assertEquals(source.toString(), right.getTarget().getId());
    assertEquals("Private summary", right.getTarget().getSummary());
    assertEquals(2, history(source).size());
    assertEquals(2, history(target).size());
    assertTrue(history(source).getLast().getPayload().contains(link.getId()));
    assertFalse(history(source).getLast().getPayload().contains("Private summary"));
    assertFalse(history(source).getLast().getPayload().contains("private description"));
    run("deleteIssueLink", delete(target, link.getId()));
    assertEquals(0, run("listIssueLinks", list(source)).getIssueLinksCount());
    assertEquals(0, run("listIssueLinks", list(target)).getIssueLinksCount());
    assertEquals(3, version(source));
    assertEquals(3, version(target));
    assertEquals(6, count("issue_history"));
    assertEquals(6, count("outbox_events"));
    String before = state();
    failure("deleteIssueLink", delete(source, link.getId()), DomainStatus.NOT_FOUND);
    assertEquals(before, state());
  }

  @Test
  void reverseRelatedDuplicateAndDirectedReverseKeepExistingSemantics() {
    create(IssueLinkType.ISSUE_LINK_TYPE_RELATES_TO);
    String before = state();
    failure(
        "createIssueLink",
        api.create(create(target, source, IssueLinkType.ISSUE_LINK_TYPE_RELATES_TO)),
        DomainStatus.ALREADY_EXISTS);
    assertEquals(before, state());
    for (var type :
        List.of(IssueLinkType.ISSUE_LINK_TYPE_BLOCKS, IssueLinkType.ISSUE_LINK_TYPE_DUPLICATES)) {
      create(type);
      run("createIssueLink", api.create(create(target, source, type)));
    }
    assertEquals(5, run("listIssueLinks", list(source)).getIssueLinksCount());
    assertEquals(6, version(source));
    assertEquals(6, version(target));
  }

  @Test
  void foreignTenantAndProjectEndpointsRefuseWithoutEffects() {
    UUID foreign = fixtures.create(B, "foreign").id(), other = otherProject();
    for (UUID hidden : List.of(foreign, other, UUID.randomUUID())) {
      String before = state();
      var error =
          failure(
              "createIssueLink",
              api.create(create(source, hidden, IssueLinkType.ISSUE_LINK_TYPE_BLOCKS)),
              DomainStatus.NOT_FOUND);
      assertEquals("RESOURCE_NOT_FOUND", error.getMessage());
      assertEquals(before, state());
    }
    var link = create(IssueLinkType.ISSUE_LINK_TYPE_BLOCKS);
    String before = state();
    failure("deleteIssueLink", delete(other, link.getId()), DomainStatus.NOT_FOUND);
    assertEquals(before, state());
    var error =
        assertThrows(
            DomainException.class,
            () -> as(B, ACTOR, "deleteIssueLink", delete(source, link.getId())).block(WAIT));
    assertEquals(DomainStatus.NOT_FOUND, error.getStatus());
    assertEquals(before, state());
  }

  @Test
  void bothEndpointPermissionsActorAndExpiryAreRequiredForMutation() {
    for (UUID endpoint : List.of(source, target)) {
      denied.add(endpoint);
      String before = state();
      failure(
          "createIssueLink",
          api.create(create(source, target, IssueLinkType.ISSUE_LINK_TYPE_BLOCKS)),
          DomainStatus.PERMISSION_DENIED);
      assertEquals(before, state());
      denied.clear();
    }
    var link = create(IssueLinkType.ISSUE_LINK_TYPE_BLOCKS);
    denied.add(target);
    String before = state();
    failure("deleteIssueLink", delete(source, link.getId()), DomainStatus.PERMISSION_DENIED);
    assertEquals(before, state());
    denied.clear();
    expired = true;
    failure("deleteIssueLink", delete(source, link.getId()), DomainStatus.UNAVAILABLE);
    assertEquals(before, state());
    expired = false;
    failure(
        "createIssueLink",
        api.create(
            create(source, target, IssueLinkType.ISSUE_LINK_TYPE_DUPLICATES).toBuilder()
                .setActorUserId(UUID.randomUUID().toString())
                .build()),
        DomainStatus.PERMISSION_DENIED);
    assertEquals(before, state());
  }

  @Test
  void selfAndUnspecifiedTypeCannotWrite() {
    String before = state();
    failure(
        "createIssueLink",
        api.create(create(source, source, IssueLinkType.ISSUE_LINK_TYPE_BLOCKS)),
        DomainStatus.INVALID_ARGUMENT);
    failure(
        "createIssueLink",
        api.create(create(source, target, IssueLinkType.ISSUE_LINK_TYPE_UNSPECIFIED)),
        DomainStatus.INVALID_ARGUMENT);
    assertEquals(before, state());
  }

  @Test
  void deletedAndDeniedTargetDisappearFromListDetailsAndLinkHistory() {
    var link = create(IssueLinkType.ISSUE_LINK_TYPE_BLOCKS);
    var details =
        GetIssueDetailsResponse.newBuilder()
            .setIssue(IssueDetailsResponse.newBuilder().setId(source.toString()))
            .build();
    assertEquals(
        1,
        run("getIssueDetails", api.enrich(details, ACTOR.toString()))
            .getIssue()
            .getLinks()
            .getIssueLinksCount());
    denied.add(target);
    assertEquals(0, run("listIssueLinks", list(source)).getIssueLinksCount());
    denied.clear();
    TenantIssueStorageIntegrationTest.sql(
        "UPDATE taska.issues SET deleted_at=now() WHERE id='" + target + "'");
    assertEquals(0, run("listIssueLinks", list(source)).getIssueLinksCount());
    assertEquals(
        0,
        run("getIssueDetails", api.enrich(details, ACTOR.toString()))
            .getIssue()
            .getLinks()
            .getIssueLinksCount());
    assertEquals(1, history(source).size());
    String before = state();
    failure(
        "createIssueLink",
        api.create(create(source, target, IssueLinkType.ISSUE_LINK_TYPE_DUPLICATES)),
        DomainStatus.NOT_FOUND);
    assertEquals(before, state());
    run("deleteIssueLink", delete(source, link.getId()));
    assertEquals(1, history(source).size());
    assertEquals(3, version(source));
  }

  @Test
  void concurrentReverseCreationCommitsOnePairOfEffects() {
    var results =
        Flux.range(0, 8)
            .flatMap(
                n ->
                    as(
                            A,
                            ACTOR,
                            "createIssueLink",
                            api.create(
                                create(
                                    n % 2 == 0 ? source : target,
                                    n % 2 == 0 ? target : source,
                                    IssueLinkType.ISSUE_LINK_TYPE_RELATES_TO)))
                        .materialize(),
                8)
            .collectList()
            .block(WAIT);
    assertEquals(1, results.stream().filter(s -> s.isOnNext()).count());
    assertEquals(
        7,
        results.stream()
            .filter(
                s ->
                    s.isOnError()
                        && s.getThrowable() instanceof DomainException d
                        && d.getStatus() == DomainStatus.ALREADY_EXISTS)
            .count());
    assertEquals(1, count("issue_links"));
    assertEquals(4, count("issue_history"));
    assertEquals(4, count("outbox_events"));
    assertEquals(2, version(source));
    assertEquals(2, version(target));
  }

  @Test
  void concurrentDeleteCommitsOnceAndCreateDeleteRemainSerializable() {
    var link = create(IssueLinkType.ISSUE_LINK_TYPE_RELATES_TO);
    var results =
        Flux.range(0, 6)
            .flatMap(
                n ->
                    as(
                            A,
                            ACTOR,
                            "deleteIssueLink",
                            delete(n % 2 == 0 ? source : target, link.getId()))
                        .materialize(),
                6)
            .collectList()
            .block(WAIT);
    assertEquals(1, results.stream().filter(s -> s.isOnNext()).count());
    assertEquals(
        5,
        results.stream()
            .filter(
                s ->
                    s.isOnError()
                        && s.getThrowable() instanceof DomainException d
                        && d.getStatus() == DomainStatus.NOT_FOUND)
            .count());
    var next = create(IssueLinkType.ISSUE_LINK_TYPE_RELATES_TO);
    var mixed =
        Flux.merge(
                as(
                        A,
                        ACTOR,
                        "createIssueLink",
                        api.create(
                            create(target, source, IssueLinkType.ISSUE_LINK_TYPE_RELATES_TO)))
                    .materialize(),
                as(A, ACTOR, "deleteIssueLink", delete(source, next.getId())).materialize())
            .collectList()
            .block(WAIT);
    assertTrue(mixed.stream().anyMatch(s -> s.isOnNext()));
    assertTrue(
        mixed.stream()
            .filter(s -> s.isOnError())
            .allMatch(
                s ->
                    s.getThrowable() instanceof DomainException d
                        && d.getStatus() == DomainStatus.ALREADY_EXISTS));
    long active = number("SELECT count(*) FROM taska.issue_links WHERE deleted_at IS NULL");
    assertTrue(active == 0 || active == 1);
    assertEquals(5 + active, version(source));
    assertEquals(5 + active, version(target));
    assertEquals(10 + 2 * active, count("issue_history"));
    assertEquals(10 + 2 * active, count("outbox_events"));
  }

  @Test
  void failedOutboxRollsBackCreateAndDeleteIncludingVersionsHistoryAndAudit() {
    var link = create(IssueLinkType.ISSUE_LINK_TYPE_BLOCKS);
    audit = true;
    TenantIssueStorageIntegrationTest.sql(
        "CREATE FUNCTION taska.reject_link_effect() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF"
            + " NEW.event_type IN ('ISSUE_LINK_CREATED','ISSUE_LINK_DELETED') THEN RAISE EXCEPTION"
            + " 'fixture rollback'; END IF; RETURN NEW; END $$; CREATE TRIGGER reject_link_effect"
            + " BEFORE INSERT ON taska.outbox_events FOR EACH ROW EXECUTE FUNCTION"
            + " taska.reject_link_effect()");
    try {
      String before = state();
      assertThrows(RuntimeException.class, () -> create(IssueLinkType.ISSUE_LINK_TYPE_DUPLICATES));
      assertEquals(before, state());
      assertThrows(
          RuntimeException.class, () -> run("deleteIssueLink", delete(source, link.getId())));
      assertEquals(before, state());
    } finally {
      TenantIssueStorageIntegrationTest.sql(
          "DROP TRIGGER reject_link_effect ON taska.outbox_events; DROP FUNCTION"
              + " taska.reject_link_effect()");
    }
  }

  @Test
  void failedMandatoryAuditRollsBackAlreadyWrittenLinkEffects() {
    audit = true;
    TenantIssueStorageIntegrationTest.sql(
        "CREATE FUNCTION taska.reject_link_audit() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN"
            + " RAISE EXCEPTION 'fixture audit rollback'; END $$; CREATE TRIGGER reject_link_audit"
            + " BEFORE INSERT ON taska.issue_authorization_audit FOR EACH ROW EXECUTE FUNCTION"
            + " taska.reject_link_audit()");
    try {
      String before = state();
      assertThrows(RuntimeException.class, () -> create(IssueLinkType.ISSUE_LINK_TYPE_BLOCKS));
      assertEquals(before, state());
    } finally {
      TenantIssueStorageIntegrationTest.sql(
          "DROP TRIGGER reject_link_audit ON taska.issue_authorization_audit; DROP FUNCTION"
              + " taska.reject_link_audit()");
    }
  }

  @Test
  void eachIssueEventUsesItsOwnAggregateVersion() {
    TenantIssueStorageIntegrationTest.sql(
        "UPDATE taska.issues SET version=7 WHERE id='"
            + source
            + "'; UPDATE taska.issues SET version=3 WHERE id='"
            + target
            + "'");
    create(IssueLinkType.ISSUE_LINK_TYPE_BLOCKS);
    assertEquals(8, version(source));
    assertEquals(4, version(target));
    assertEquals(
        2,
        number(
            "SELECT count(*) FROM taska.outbox_events e JOIN taska.issues i ON"
                + " i.tenant_id=e.tenant_id AND i.id=e.aggregate_id WHERE"
                + " e.event_type='ISSUE_LINK_CREATED' AND e.aggregate_type='ISSUE' AND"
                + " e.aggregate_version=i.version AND (e.payload->>'version')::bigint=i.version AND"
                + " e.payload->>'issueId'=i.id::text"));
  }

  @Test
  void auditIsCommittedWithAuthorizedMutation() {
    audit = true;
    create(IssueLinkType.ISSUE_LINK_TYPE_BLOCKS);
    assertEquals(1, count("issue_authorization_audit"));
    assertEquals(4, count("outbox_events"));
  }

  @Test
  void appForeignKeysAndRlsRejectCrossBoundaryLinks() {
    UUID foreign = fixtures.create(B, "foreign-fk").id(), other = otherProject();
    for (UUID invalid : List.of(foreign, other)) {
      var error =
          assertThrows(
              RuntimeException.class,
              () ->
                  as(
                          A,
                          ACTOR,
                          "createIssueLink",
                          TenantIssueStorageIntegrationTest.tx.execute(
                              db ->
                                  db.sql(
                                          "INSERT INTO"
                                              + " taska.issue_links(tenant_id,project_id,source_issue_id,target_issue_id,link_type,created_by)"
                                              + " VALUES(:t,:p,:s,:d,'BLOCKS',:a)")
                                      .bind("t", A)
                                      .bind("p", PROJECT)
                                      .bind("s", source)
                                      .bind("d", invalid)
                                      .bind("a", ACTOR)
                                      .then()))
                      .block(WAIT));
      assertEquals("23503", TenantIssueStorageIntegrationTest.state(error));
    }
    assertEquals(0, count("issue_links"));
    create(IssueLinkType.ISSUE_LINK_TYPE_BLOCKS);
    assertEquals(
        0,
        as(
                B,
                ACTOR,
                "listIssueLinks",
                TenantIssueStorageIntegrationTest.tx.execute(
                    db ->
                        db.sql("SELECT count(*) n FROM taska.issue_links")
                            .map((r, m) -> r.get("n", Long.class))
                            .one()))
            .block(WAIT));
  }

  @Test
  void projectPurgeCascadesOwnLinksAndPreservesForeignTenant() {
    create(IssueLinkType.ISSUE_LINK_TYPE_BLOCKS);
    UUID b1 = fixtures.create(B, "foreign-source").id(),
        b2 = fixtures.create(B, "foreign-target").id();
    as(
            B,
            ACTOR,
            "createIssueLink",
            api.create(create(b1, b2, IssueLinkType.ISSUE_LINK_TYPE_BLOCKS)))
        .block(WAIT);
    TenantIssueStorageIntegrationTest.sql(
        "DELETE FROM taska.outbox_events WHERE tenant_id='"
            + A
            + "'; DELETE FROM taska.idempotency_keys WHERE tenant_id='"
            + A
            + "'; DELETE FROM taska.issues WHERE tenant_id='"
            + A
            + "'");
    assertEquals(1, count("issue_links"));
    assertEquals(1, as(B, ACTOR, "listIssueLinks", list(b1)).block(WAIT).getIssueLinksCount());
  }
}
