package ru.taska.issuestorage;

import java.util.List;
import java.util.UUID;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import ru.taska.api.issue.v1.IssueShortResponse;
import ru.taska.api.issue.v1.ListIssuesRequestBody;
import ru.taska.api.issue.v1.ListIssuesResponse;
import ru.taska.api.issue.v1.SearchIssuesRequestBody;
import ru.taska.api.issue.v1.SearchIssuesResponse;
import ru.taska.security.tenant.VerifiedTenantContext;

/** Публичный поиск использует полный подтверждённый scope без усечения первой сотней проектов. */
public final class TenantIssueQueryApi {
  private final TenantIssueQueries queries;
  private final TenantIssueAccess access;
  private final TenantIssueMetadataApi metadata;
  private final ru.taska.config.props.IssueProperties properties;

  public TenantIssueQueryApi(TenantIssueQueries queries, TenantIssueAccess access, TenantIssueMetadataApi metadata, ru.taska.config.props.IssueProperties properties) {
    this.queries = queries;
    this.access = access;
    this.metadata = metadata;
    this.properties = properties;
  }

  public Mono<ListIssuesResponse> list(ListIssuesRequestBody q) {
    return TenantIssueApi.actor(q.getActorUserId())
        .then(Mono.defer(() -> {
          UUID project = TenantIssueApi.uuid(q.getProjectId());
          String status = q.hasStatusKey() ? q.getStatusKey() : null;
          if (status != null && !status.matches("[A-Z][A-Z0-9_]{1,63}"))
            return Mono.error(TenantIssueQueries.invalid());
          int page = q.hasPage() ? q.getPage() : 0;
          int size = q.hasPageSize() ? q.getPageSize() : properties.pagination().defaultPageSize();
          if (page < 0 || size < 1 || size > properties.pagination().maxPageSize())
            return Mono.error(TenantIssueQueries.invalid());
          var filter = new TenantIssueQueries.Filter(
              null, null, status, q.hasAssigneeId() ? TenantIssueApi.uuid(q.getAssigneeId()) : null,
              null, null, q.hasLabelId() ? List.of(TenantIssueApi.uuid(q.getLabelId())) : List.of());
          return queries.list(project, filter, page, size);
        }))
        .map(page -> {
          var response = ListIssuesResponse.newBuilder().setTotalCount(Math.toIntExact(page.total()));
          for (var item : page.items()) {
            var issue = TenantIssueApi.response(item.issue()).toBuilder();
            item.labels().forEach(label -> issue.addLabels(TenantIssueMetadataApi.label(label)));
            response.addIssues(issue);
          }
          return response.build();
        });
  }

  public Mono<SearchIssuesResponse> search(SearchIssuesRequestBody q) {
    return VerifiedTenantContext.current().flatMap(c -> {
      if (!c.actorId().equals(q.getActorUserId())) return Mono.error(TenantIssueQueries.invalid());
      if (q.hasQuery() && q.getQuery().strip().length() < properties.search().minQueryLength()) return Mono.error(TenantIssueQueries.invalid());
      Mono<List<UUID>> scope = q.hasProjectId()
          ? Mono.just(List.of(TenantIssueApi.uuid(q.getProjectId()))) : access.visibleProjects();
      var filter = new TenantIssueQueries.Filter(q.hasQuery() ? q.getQuery() : null,
          q.hasIssueTypeKey() ? q.getIssueTypeKey() : q.hasIssueType() ? TenantIssueApi.legacy(q.getIssueType()) : null,
          q.hasStatusKey() ? q.getStatusKey() : null,
          q.hasAssigneeId() ? TenantIssueApi.uuid(q.getAssigneeId()) : null,
          q.hasReporterId() ? TenantIssueApi.uuid(q.getReporterId()) : null,
          q.hasPriority() ? TenantIssueApi.priority(q.getPriority()) : null);
      int page = q.hasPage() ? q.getPage() : 0;
      int size = q.hasPageSize() ? q.getPageSize() : properties.pagination().defaultPageSize();
      if (page < 0 || size < 1 || size > properties.pagination().maxPageSize()) return Mono.error(TenantIssueQueries.invalid());
      return scope.flatMap(ids -> ids.isEmpty() ? Mono.just(SearchIssuesResponse.getDefaultInstance())
          : queries.search(new TenantIssueQueries.Search(ids, filter, page, size))
              .map(p -> SearchIssuesResponse.newBuilder().setTotalCount(Math.toIntExact(p.total()))
                  .addAllIssues(p.issues().stream().map(row -> shortIssue(row, p.projects().get(row.identity().projectId()))).toList()).build()));
    });
  }

  public Mono<ru.taska.api.issue.v1.ListIssuesForBoardResponse> board(
      ru.taska.api.issue.v1.ListIssuesForBoardRequestBody q) {
    return VerifiedTenantContext.current().flatMap(c -> {
      if (!c.actorId().equals(q.getActorUserId())) return Mono.error(TenantIssueQueries.invalid());
      UUID project = TenantIssueApi.uuid(q.getProjectId());
      String type = q.hasIssueTypeKey() ? TenantIssueApi.type(q.getIssueTypeKey()) : TenantIssueApi.legacy(q.getIssueType());
      var f = new TenantIssueQueries.Filter(q.hasQuery() ? q.getQuery() : null, type,
          q.hasStatusKey() ? q.getStatusKey() : null,
          q.hasAssigneeId() ? TenantIssueApi.uuid(q.getAssigneeId()) : null, null,
          q.getPriority() == ru.taska.api.issue.v1.IssuePriority.ISSUE_PRIORITY_UNSPECIFIED ? null : TenantIssueApi.priority(q.getPriority()),
          q.getLabelIdsList().stream().map(TenantIssueApi::uuid).distinct().toList());
      boolean created = q.hasAfterCreatedAt(), updated = q.hasAfterUpdatedAt();
      if (created && updated || (created || updated) != q.hasAfterId()
          || (created || updated) && !q.hasStatusKey()) return Mono.error(TenantIssueQueries.invalid());
      var cursor = created || updated ? new TenantIssueQueries.Cursor(
          instant(updated ? q.getAfterUpdatedAt() : q.getAfterCreatedAt()), TenantIssueApi.uuid(q.getAfterId())) : null;
      int limit = q.hasPageSizePerColumn() ? q.getPageSizePerColumn() : properties.pagination().defaultPageSize();
      if (limit < 1 || limit > 200) return Mono.error(TenantIssueQueries.invalid());
      return access.boardWorkflow(project, type).flatMap(w -> {
        var ordering = q.hasColumnOrdering() ? java.util.Set.copyOf(q.getColumnOrdering().getUpdatedStatusKeysList()) : w.done();
        if (ordering.stream().anyMatch(k -> k.isBlank() || k.length() > 100)) return Mono.error(TenantIssueQueries.invalid());
        if (cursor != null && updated != ordering.contains(q.getStatusKey())) return Mono.error(TenantIssueQueries.invalid());
        var request = new TenantIssueQueries.Board(project, f, q.getIncludeDone(), limit,
            q.hasDoneSince() ? instant(q.getDoneSince()) : null, cursor, ordering);
        return queries.board(request).flatMap(page -> Mono.zip(queries.attachmentCounts(project,
            page.issues().stream().map(card -> card.issue().identity().id()).toList()),
            access.directoryMembers(page.issues().stream().map(card -> card.issue().assigneeId()).filter(java.util.Objects::nonNull).distinct().toList())).flatMap(facets ->
            Flux.fromIterable(page.issues()).concatMap(card -> metadata.enrich(TenantIssueApi.response(card.issue()), c.actorId())
                .map(issue -> {
                  var b = ru.taska.api.issue.v1.IssueBoardResponse.newBuilder()
                      .setId(issue.getId()).setIssueKey(issue.getIssueKey()).setSummary(issue.getSummary())
                      .setIssueType(issue.getIssueType()).setIssueTypeKey(issue.getIssueTypeKey())
                      .setStatusKey(issue.getStatusKey()).setAssigneeId(issue.getAssigneeId()).setReporterId(issue.getReporterId())
                      .setPriority(issue.getPriority()).setWatchersCount(issue.getWatchersCount())
                      .addAllLabelIds(issue.getLabelsList().stream().map(label -> label.getId()).toList())
                      .setCreatedAt(issue.getCreatedAt()).setUpdatedAt(issue.getUpdatedAt()).setVersion(issue.getVersion())
                      .setStatusTotalCount(card.statusTotal()).setAttachmentCount(facets.getT1().getOrDefault(card.issue().identity().id(), 0));
                  if (card.issue().assigneeId() != null && !facets.getT2().contains(card.issue().assigneeId())) b.clearAssigneeId();
                  if (card.issue().description() != null) b.setDescription(issue.getDescription());
                  if (issue.hasStoryPoints()) b.setStoryPoints(issue.getStoryPoints());
                  if (issue.hasDueDate()) b.setDueDate(issue.getDueDate());
                  return b.build();
                })).collectList().map(items -> {
                  var b = ru.taska.api.issue.v1.ListIssuesForBoardResponse.newBuilder().addAllIssues(items).setBoardReadVersion(1);
                  if (q.hasStatusKey()) b.setTotalCount(page.total()).setHasMore(page.issues().stream().anyMatch(TenantIssueQueries.Card::hasMore));
                  return b.build();
                })));
      });
    });
  }

  private static java.time.Instant instant(com.google.protobuf.Timestamp value) {
    if (value.getNanos() < 0 || value.getNanos() > 999999999 || value.getSeconds() < -62135596800L || value.getSeconds() > 253402300799L)
      throw TenantIssueQueries.invalid();
    return java.time.Instant.ofEpochSecond(value.getSeconds(), value.getNanos());
  }

  private static IssueShortResponse shortIssue(TenantIssueStore.Snapshot row, ru.taska.api.project.v1.ProjectShortInfo project) {
    var issue = TenantIssueApi.response(row);
    var result = IssueShortResponse.newBuilder().setId(issue.getId()).setIssueKey(issue.getIssueKey())
        .setSummary(issue.getSummary()).setIssueType(issue.getIssueType()).setIssueTypeKey(row.issueType())
        .setPriority(issue.getPriority()).setAssigneeId(issue.getAssigneeId())
        .setProjectId(issue.getProjectId()).setProjectKey(row.identity().key().substring(0, row.identity().key().lastIndexOf('-')))
        .setStatusKey(issue.getStatusKey());
    if (project != null) {
      result.setProjectKey(project.getKey());
      project.getIssueTypesList().stream().filter(type -> type.getCode().equals(row.issueType())).findFirst().ifPresent(type -> {
        result.setIssueTypeName(type.getName()).setIssueTypeColor(type.getColor()).setIssueTypeShape(type.getShape());
        if (type.hasIcon()) result.setIssueTypeIcon(type.getIcon());
      });
    }
    if (issue.hasStoryPoints()) result.setStoryPoints(issue.getStoryPoints());
    return result.build();
  }
}
