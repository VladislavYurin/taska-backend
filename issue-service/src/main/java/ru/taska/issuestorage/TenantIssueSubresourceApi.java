package ru.taska.issuestorage;

import java.time.Clock;
import java.time.LocalDate;
import java.time.format.DateTimeParseException;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import ru.taska.api.common.v1.UserSummaryResponse;
import ru.taska.api.issue.v1.AddIssueCommentRequestBody;
import ru.taska.api.issue.v1.AddIssueCommentResponse;
import ru.taska.api.issue.v1.AddIssueWorklogBody;
import ru.taska.api.issue.v1.AddIssueWorklogResponse;
import ru.taska.api.issue.v1.DeleteIssueCommentRequestBody;
import ru.taska.api.issue.v1.DeleteIssueCommentResponse;
import ru.taska.api.issue.v1.DeleteIssueWorklogBody;
import ru.taska.api.issue.v1.DeleteIssueWorklogResponse;
import ru.taska.api.issue.v1.IssueCommentResponse;
import ru.taska.api.issue.v1.ListIssueCommentsRequestBody;
import ru.taska.api.issue.v1.ListIssueCommentsResponse;
import ru.taska.api.issue.v1.ListIssueWorklogsBody;
import ru.taska.api.issue.v1.ListIssueWorklogsResponse;
import ru.taska.api.issue.v1.UpdateIssueCommentRequestBody;
import ru.taska.api.issue.v1.UpdateIssueCommentResponse;
import ru.taska.api.issue.v1.UpdateIssueWorklogBody;
import ru.taska.api.issue.v1.UpdateIssueWorklogResponse;
import ru.taska.api.issue.v1.WorklogResponse;
import ru.taska.capability.Action;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.issuestorage.TenantIssueSubresourceStore.Change;
import ru.taska.issuestorage.TenantIssueSubresourceStore.Entry;
import ru.taska.issuestorage.TenantIssueSubresourceStore.Kind;
import ru.taska.issuestorage.TenantIssueSubresourceStore.Operation;
import ru.taska.security.tenant.VerifiedTenantContext;

/** Вложенный путь, проверенный actor и текущая project ACL обязательны даже при повторе запроса. */
public final class TenantIssueSubresourceApi {
  @FunctionalInterface
  public interface Authors {
    Mono<Map<UUID, UserSummaryResponse>> profiles(List<UUID> ids);
  }

  private final TenantIssueSubresourceStore store;
  private final TenantIssueMetadataStore issues;
  private final TenantIssueAccess access;
  private final Authors authors;
  private final int defaultSize, maxSize, maxFutureDays;
  private final Clock clock;

  public TenantIssueSubresourceApi(
      TenantIssueSubresourceStore store,
      TenantIssueMetadataStore issues,
      TenantIssueAccess access,
      Authors authors,
      int defaultSize,
      int maxSize) {
    this(store, issues, access, authors, defaultSize, maxSize, 1, Clock.systemDefaultZone());
  }

  public TenantIssueSubresourceApi(
      TenantIssueSubresourceStore store,
      TenantIssueMetadataStore issues,
      TenantIssueAccess access,
      Authors authors,
      int defaultSize,
      int maxSize,
      int maxFutureDays,
      Clock clock) {
    this.maxFutureDays = maxFutureDays;
    this.clock = java.util.Objects.requireNonNull(clock);
    this.store = store;
    this.issues = issues;
    this.access = access;
    this.authors = authors;
    this.defaultSize = defaultSize;
    if (defaultSize < 1 || maxSize < defaultSize)
      throw new IllegalArgumentException("INVALID_SUBRESOURCE_PAGINATION");
    this.maxSize = maxSize;
  }

  private Mono<TenantIssueAccess.Permit> scope(
      String actor, String project, String issue, Action action) {
    return VerifiedTenantContext.current()
        .flatMap(
            c -> {
              if (!actor.equals(c.actorId()))
                return Mono.error(
                    new DomainException(DomainStatus.PERMISSION_DENIED, "ACTOR_CONTEXT_MISMATCH"));
              UUID p = id(project), i = id(issue);
              return issues
                  .issue(i)
                  .flatMap(
                      row ->
                          row.project().equals(p)
                              ? access.authorize(action, p, i)
                              : Mono.error(
                                  new DomainException(
                                      DomainStatus.NOT_FOUND, "Resource not found",
                                      Map.of("code", "RESOURCE_NOT_FOUND"))));
            });
  }

  private LocalDate latestWorkDate() {
    return LocalDate.now(clock).plusDays(maxFutureDays);
  }

  private Mono<Entry> write(String actor, String project, Change change, Action action) {
    return Mono.defer(
        () -> {
          if (change.key() == null || change.key().isBlank() || change.key().length() > 200)
            throw invalid("INVALID_IDEMPOTENCY_KEY");
          if (change.expectedVersion() != null && change.expectedVersion() < 1)
            throw invalid("INVALID_VERSION");
          if (change.kind() == Kind.COMMENT
              && change.operation() != Operation.DELETE
              && (change.text() == null
                  || change.text().isBlank()
                  || change.text().length() > 10000)) throw invalid("INVALID_COMMENT");
          if (change.kind() == Kind.WORKLOG) {
            if (change.date() != null
                && change.date().isAfter(latestWorkDate()))
              throw invalid("INVALID_WORK_DATE");
            if (change.operation() == Operation.UPDATE
                && change.minutes() == null
                && change.date() == null
                && change.text() == null) throw invalid("EMPTY_WORKLOG_UPDATE");
            if (change.minutes() != null && change.minutes() < 1)
              throw invalid("INVALID_SPENT_MINUTES");
            if (change.text() != null && change.text().length() > 2000)
              throw invalid("INVALID_WORKLOG_COMMENT");
            if (change.operation() == Operation.CREATE
                && (change.date() == null || change.minutes() == null))
              throw invalid("INVALID_WORKLOG");
          }
          return scope(actor, project, change.issue().toString(), action)
              .flatMap(p -> store.mutate(p, change))
              .onErrorMap(
                  org.springframework.dao.DuplicateKeyException.class,
                  e -> new DomainException(DomainStatus.ALREADY_EXISTS, "IDEMPOTENCY_KEY_REUSED",
                      Map.of("code", "IDEMPOTENCY_KEY_REUSED")));
        });
  }

  private Mono<TenantIssueSubresourceStore.Page> page(
      String actor, String project, String issue, Kind kind, int page, int size) {
    if (page < 0 || size < 1 || size > maxSize)
      return Mono.error(invalid("INVALID_SUBRESOURCE_PAGE"));
    return scope(
            actor, project, issue, kind == Kind.COMMENT ? Action.COMMENT_READ : Action.WORKLOG_READ)
        .flatMap(p -> store.list(p, kind, id(issue), page, size));
  }

  private Mono<Map<UUID, UserSummaryResponse>> profiles(List<Entry> rows) {
    return Flux.fromIterable(rows.stream().map(Entry::author).distinct().toList())
        .buffer(100)
        .concatMap(authors::profiles)
        .reduce(
            new java.util.HashMap<UUID, UserSummaryResponse>(),
            (all, part) -> {
              all.putAll(part);
              return all;
            })
        .map(Map::copyOf);
  }

  private static UserSummaryResponse author(Entry e, Map<UUID, UserSummaryResponse> profiles) {
    return profiles.getOrDefault(
        e.author(),
        UserSummaryResponse.newBuilder()
            .setId(e.author().toString())
            .setDisplayName("Удалённый пользователь")
            .build());
  }

  private static IssueCommentResponse comment(Entry e, Map<UUID, UserSummaryResponse> profiles) {
    return IssueCommentResponse.newBuilder()
        .setId(e.id().toString())
        .setIssueId(e.issue().toString())
        .setProjectId(e.project().toString())
        .setAuthorUserId(e.author().toString())
        .setBody(e.text())
        .setCreatedAt(TenantIssueApi.timestamp(e.created()))
        .setUpdatedAt(TenantIssueApi.timestamp(e.updated()))
        .setVersion(e.version())
        .setAuthor(author(e, profiles))
        .build();
  }

  private static WorklogResponse worklog(Entry e, Map<UUID, UserSummaryResponse> profiles) {
    var b =
        WorklogResponse.newBuilder()
            .setId(e.id().toString())
            .setIssueId(e.issue().toString())
            .setProjectId(e.project().toString())
            .setAuthorUserId(e.author().toString())
            .setSpentMinutes(e.minutes())
            .setWorkDate(e.date().toString())
            .setCreatedAt(TenantIssueApi.timestamp(e.created()))
            .setUpdatedAt(TenantIssueApi.timestamp(e.updated()))
            .setVersion(e.version())
            .setAuthor(author(e, profiles));
    if (e.text() != null) b.setComment(e.text());
    return b.build();
  }

  private static UUID id(String s) {
    return TenantIssueMetadataApi.id(s);
  }

  private static LocalDate date(String s) {
    try {
      return LocalDate.parse(s);
    } catch (DateTimeParseException e) {
      throw invalid("INVALID_WORK_DATE");
    }
  }

  private static DomainException invalid(String code) {
    return new DomainException(DomainStatus.INVALID_ARGUMENT, code, Map.of("code", code));
  }

  public Mono<AddIssueCommentResponse> addIssueComment(AddIssueCommentRequestBody q) {
    return Mono.defer(
            () ->
                write(
                    q.getAuthorUserId(),
                    q.getProjectId(),
                    new Change(
                        Kind.COMMENT,
                        Operation.CREATE,
                        id(q.getIssueId()),
                        null,
                        q.getBody(),
                        null,
                        null,
                        q.hasExpectedVersion() ? q.getExpectedVersion() : null,
                        q.getIdempotencyKey()),
                    Action.COMMENT_CREATE))
        .flatMap(
            e ->
                profiles(List.of(e))
                    .map(
                        profiles ->
                            AddIssueCommentResponse.newBuilder()
                                .setComment(comment(e, profiles))
                                .build()));
  }

  public Mono<UpdateIssueCommentResponse> updateIssueComment(UpdateIssueCommentRequestBody q) {
    return Mono.defer(
            () ->
                write(
                    q.getActorUserId(),
                    q.getProjectId(),
                    new Change(
                        Kind.COMMENT,
                        Operation.UPDATE,
                        id(q.getIssueId()),
                        id(q.getCommentId()),
                        q.getBody(),
                        null,
                        null,
                        q.hasExpectedVersion() ? q.getExpectedVersion() : null,
                        q.getIdempotencyKey()),
                    Action.COMMENT_UPDATE))
        .flatMap(
            e ->
                profiles(List.of(e))
                    .map(
                        profiles ->
                            UpdateIssueCommentResponse.newBuilder()
                                .setComment(comment(e, profiles))
                                .build()));
  }

  public Mono<DeleteIssueCommentResponse> deleteIssueComment(DeleteIssueCommentRequestBody q) {
    return Mono.defer(
            () ->
                write(
                    q.getActorUserId(),
                    q.getProjectId(),
                    new Change(
                        Kind.COMMENT,
                        Operation.DELETE,
                        id(q.getIssueId()),
                        id(q.getCommentId()),
                        null,
                        null,
                        null,
                        q.hasExpectedVersion() ? q.getExpectedVersion() : null,
                        q.getIdempotencyKey()),
                    Action.COMMENT_DELETE))
        .map(e -> DeleteIssueCommentResponse.newBuilder().setCommentId(e.id().toString()).build());
  }

  public Mono<ListIssueCommentsResponse> listIssueComments(ListIssueCommentsRequestBody q) {
    int page = q.hasPage() ? q.getPage() : 0,
        size = q.hasPageSize() ? q.getPageSize() : defaultSize;
    return page(q.getActorUserId(), q.getProjectId(), q.getIssueId(), Kind.COMMENT, page, size)
        .flatMap(
            p ->
                profiles(p.rows())
                    .map(
                        profiles -> {
                          var b =
                              ListIssueCommentsResponse.newBuilder()
                                  .addAllComments(
                                      p.rows().stream().map(e -> comment(e, profiles)).toList())
                                  .setTotalCount(Math.toIntExact(p.total()));
                          return b.build();
                        }));
  }

  public Mono<AddIssueWorklogResponse> addIssueWorklog(AddIssueWorklogBody q) {
    return Mono.defer(
            () ->
                write(
                    q.getActorUserId(),
                    q.getProjectId(),
                    new Change(
                        Kind.WORKLOG,
                        Operation.CREATE,
                        id(q.getIssueId()),
                        null,
                        q.hasComment() ? q.getComment() : null,
                        q.getSpentMinutes(),
                        date(q.getWorkDate()),
                        q.hasExpectedVersion() ? q.getExpectedVersion() : null,
                        q.getIdempotencyKey()),
                    Action.WORKLOG_CREATE))
        .flatMap(
            e ->
                profiles(List.of(e))
                    .map(
                        profiles ->
                            AddIssueWorklogResponse.newBuilder()
                                .setWorklog(worklog(e, profiles))
                                .build()));
  }

  public Mono<UpdateIssueWorklogResponse> updateIssueWorklog(UpdateIssueWorklogBody q) {
    return Mono.defer(
            () ->
                write(
                    q.getActorUserId(),
                    q.getProjectId(),
                    new Change(
                        Kind.WORKLOG,
                        Operation.UPDATE,
                        id(q.getIssueId()),
                        id(q.getWorklogId()),
                        q.hasComment() ? q.getComment() : null,
                        q.hasSpentMinutes() ? q.getSpentMinutes() : null,
                        q.hasWorkDate() ? date(q.getWorkDate()) : null,
                        q.hasExpectedVersion() ? q.getExpectedVersion() : null,
                        q.getIdempotencyKey()),
                    Action.WORKLOG_UPDATE))
        .flatMap(
            e ->
                profiles(List.of(e))
                    .map(
                        profiles ->
                            UpdateIssueWorklogResponse.newBuilder()
                                .setWorklog(worklog(e, profiles))
                                .build()));
  }

  public Mono<DeleteIssueWorklogResponse> deleteIssueWorklog(DeleteIssueWorklogBody q) {
    return Mono.defer(
            () ->
                write(
                    q.getActorUserId(),
                    q.getProjectId(),
                    new Change(
                        Kind.WORKLOG,
                        Operation.DELETE,
                        id(q.getIssueId()),
                        id(q.getWorklogId()),
                        null,
                        null,
                        null,
                        q.hasExpectedVersion() ? q.getExpectedVersion() : null,
                        q.getIdempotencyKey()),
                    Action.WORKLOG_DELETE))
        .flatMap(
            e ->
                profiles(List.of(e))
                    .map(
                        profiles ->
                            DeleteIssueWorklogResponse.newBuilder()
                                .setWorklog(worklog(e, profiles))
                                .build()));
  }

  public Mono<ListIssueWorklogsResponse> listIssueWorklogs(ListIssueWorklogsBody q) {
    int page = q.hasPage() ? q.getPage() : 0,
        size = q.hasPageSize() ? q.getPageSize() : defaultSize;
    return page(q.getActorUserId(), q.getProjectId(), q.getIssueId(), Kind.WORKLOG, page, size)
        .flatMap(
            p ->
                profiles(p.rows())
                    .map(
                        profiles -> {
                          var b =
                              ListIssueWorklogsResponse.newBuilder()
                                  .setMaxFutureDays(maxFutureDays)
                                  .setLatestWorkDate(latestWorkDate().toString())
                                  .addAllWorklogs(
                                      p.rows().stream().map(e -> worklog(e, profiles)).toList())
                                  .setTotalCount(p.total());
                          b.setPage(page)
                              .setPageSize(size)
                              .setHasMore(((long) page + 1) * size < p.total());
                          return b.build();
                        }));
  }

  public Mono<ru.taska.api.issue.v1.GetIssueDetailsResponse> enrich(
      ru.taska.api.issue.v1.GetIssueDetailsResponse value, String actor) {
    var issue = value.getIssue();
    return page(actor, issue.getProjectId(), issue.getId(), Kind.COMMENT, 0, 1)
        .map(p -> value.toBuilder().setIssue(issue.toBuilder().setCommentCount(p.total())).build());
  }
}
