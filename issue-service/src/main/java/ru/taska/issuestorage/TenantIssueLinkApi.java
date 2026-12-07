package ru.taska.issuestorage;

import java.util.UUID;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import ru.taska.api.issue.v1.*;
import ru.taska.capability.Action;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.security.tenant.VerifiedTenantContext;

/** Текущая authority каждого конца проверяется до работы с БД и до выдачи preview. */
public final class TenantIssueLinkApi {
  private final TenantIssueLinkStore store;
  private final TenantIssueAccess access;

  public TenantIssueLinkApi(TenantIssueLinkStore store, TenantIssueAccess access) {
    this.store = store;
    this.access = access;
  }

  private record Pair(TenantIssueAccess.Permit source, TenantIssueAccess.Permit target) {}

  private Mono<Pair> pair(UUID source, UUID target, Action action, boolean deleted) {
    return store
        .issue(source, deleted)
        .flatMap(
            a ->
                store
                    .issue(target, deleted)
                    .flatMap(
                        b -> {
                          if (!a.project().equals(b.project()))
                            return Mono.error(TenantIssueLinkStore.missing());
                          return access
                              .authorize(action, a.project(), a.id())
                              .flatMap(
                                  p ->
                                      access
                                          .authorize(action, b.project(), b.id())
                                          .map(q -> new Pair(p, q)));
                        }));
  }

  public Mono<IssueLinkResponse> create(CreateIssueLinkRequestBody q) {
    return Mono.defer(
        () -> {
          UUID source = id(q.getSourceIssueId()), target = id(q.getTargetIssueId());
          if (source.equals(target)) return Mono.error(invalid("ISSUE_LINK_SELF"));
          String type =
              switch (q.getLinkType()) {
                case ISSUE_LINK_TYPE_BLOCKS -> "BLOCKS";
                case ISSUE_LINK_TYPE_DUPLICATES -> "DUPLICATES";
                case ISSUE_LINK_TYPE_RELATES_TO -> "RELATES_TO";
                default -> throw invalid("ISSUE_LINK_TYPE_REQUIRED");
              };
          return actor(q.getActorUserId())
              .then(pair(source, target, Action.LINK_CREATE, false))
              .flatMap(p -> store.create(p.source(), p.target(), source, target, type))
              .map(l -> response(l, source, null));
        });
  }

  public Mono<DeleteIssueLinkResponse> delete(DeleteIssueLinkBody q) {
    return Mono.defer(
        () ->
            actor(q.getActorUserId())
                .then(store.link(id(q.getLinkId()), id(q.getIssueId())))
                .flatMap(
                    l ->
                        pair(l.source(), l.target(), Action.LINK_DELETE, true)
                            .flatMap(p -> store.delete(p.source(), p.target(), l)))
                .map(
                    l ->
                        DeleteIssueLinkResponse.newBuilder()
                            .setLinkId(l.id().toString())
                            .setEventType(IssueEventType.ISSUE_EVENT_TYPE_LINK_DELETED)
                            .build()));
  }

  public Mono<ListIssueLinksResponse> list(ListIssueLinksRequestBody q) {
    return Mono.defer(
        () -> {
          UUID issue = id(q.getIssueId());
          return actor(q.getActorUserId())
              .then(store.issue(issue, false))
              .flatMap(i -> access.authorize(Action.LINK_READ, i.project(), i.id()))
              .flatMap(p -> store.list(p, issue))
              .flatMapMany(Flux::fromIterable)
              .concatMap(
                  v ->
                      access
                          .authorize(Action.LINK_READ, v.target().project(), v.target().id())
                          .map(p -> response(v.link(), issue, v.target()))
                          .onErrorResume(
                              DomainException.class,
                              e ->
                                  e.getStatus() == DomainStatus.NOT_FOUND
                                          || e.getStatus() == DomainStatus.PERMISSION_DENIED
                                      ? Mono.empty()
                                      : Mono.error(e)))
              .collectList()
              .map(rows -> ListIssueLinksResponse.newBuilder().addAllIssueLinks(rows).build());
        });
  }

  public Mono<GetIssueDetailsResponse> enrich(GetIssueDetailsResponse value, String actor) {
    return list(ListIssueLinksRequestBody.newBuilder()
            .setIssueId(value.getIssue().getId())
            .setActorUserId(actor)
            .build())
        .map(
            links ->
                value.toBuilder().setIssue(value.getIssue().toBuilder().setLinks(links)).build());
  }

  private Mono<Void> actor(String expected) {
    return VerifiedTenantContext.current()
        .flatMap(
            c ->
                expected.equals(c.actorId())
                    ? Mono.empty()
                    : Mono.error(
                        new DomainException(
                            DomainStatus.PERMISSION_DENIED, "ACTOR_CONTEXT_MISMATCH")));
  }

  private static UUID id(String value) {
    return TenantIssueMetadataApi.id(value);
  }

  private static DomainException invalid(String code) {
    return new DomainException(DomainStatus.INVALID_ARGUMENT, code);
  }

  static IssueLinkResponse response(
      TenantIssueLinkStore.Link l, UUID from, TenantIssueLinkStore.Endpoint target) {
    boolean forward = l.source().equals(from);
    var type =
        switch (l.type()) {
          case "BLOCKS" ->
              forward
                  ? IssueLinkViewType.ISSUE_LINK_VIEW_TYPE_BLOCKS
                  : IssueLinkViewType.ISSUE_LINK_VIEW_TYPE_IS_BLOCKED_BY;
          case "DUPLICATES" ->
              forward
                  ? IssueLinkViewType.ISSUE_LINK_VIEW_TYPE_DUPLICATES
                  : IssueLinkViewType.ISSUE_LINK_VIEW_TYPE_IS_DUPLICATED_BY;
          case "RELATES_TO" -> IssueLinkViewType.ISSUE_LINK_VIEW_TYPE_RELATES_TO;
          default -> throw new IllegalStateException("Unsupported stored link type");
        };
    var result =
        IssueLinkResponse.newBuilder()
            .setId(l.id().toString())
            .setProjectId(l.project().toString())
            .setSourceIssueId(l.source().toString())
            .setTargetIssueId(l.target().toString())
            .setViewLinkType(type)
            .setCreatedBy(l.creator().toString())
            .setCreatedAt(TenantIssueApi.timestamp(l.created()));
    if (l.deleted() != null) result.setDeletedAt(TenantIssueApi.timestamp(l.deleted()));
    if (target != null)
      result.setTarget(
          TargetIssueResponse.newBuilder()
              .setId(target.id().toString())
              .setProjectId(target.project().toString())
              .setIssueKey(target.key())
              .setSummary(target.summary())
              .setStatusKey(target.status()));
    return result.build();
  }
}
