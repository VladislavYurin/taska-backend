package ru.taska.issuestorage;

import com.google.protobuf.ByteString;
import io.r2dbc.spi.ConnectionFactory;
import java.util.*;
import mapper.GrpcExceptionMapper;
import org.springframework.grpc.server.service.GrpcService;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.capability.ManagedDomainReads;
import ru.taska.exception.*;
import ru.taska.r2dbc.TenantTransactionExecutor;
import ru.taska.security.tenant.*;
import ru.taska.storage.versioned.AttachmentContentObjects;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

@GrpcService
public final class IssueExportGrpc
    extends ReactorIssueExportServiceGrpc.IssueExportServiceImplBase {
  private static final JsonMapper JSON = JsonMapper.builder().build();
  private final TenantTransactionExecutor tx;
  private final PublicIssueAuthors authors;
  private final AttachmentLifecycleStore attachments;
  private final AttachmentContentObjects objects;

  public IssueExportGrpc(
      ConnectionFactory factory,
      ManagedDomainReads reads,
      AttachmentLifecycleStore attachments,
      AttachmentContentObjects objects) {
    this.tx = new TenantTransactionExecutor(factory);
    this.authors = new PublicIssueAuthors(new IssueAuthorClient(reads));
    this.attachments = attachments;
    this.objects = objects;
  }

  // Never serialize entire source rows. Old profile snapshots and arbitrary event payloads are
  // private.
  private static final String PAGE =
      """
      SELECT i.id,jsonb_build_object(
        'id',i.id,'key',i.issue_key,'type',i.issue_type,'summary',i.summary,
        'description',i.description,'status',i.status_key,'priority',i.priority,'dueDate',i.due_date,
        'assigneeId',i.assignee_id,'reporterId',i.reporter_id,'version',i.version,
        'comments',coalesce((SELECT jsonb_agg(jsonb_build_object('id',c.id,'authorId',c.author_user_id,
          'body',c.body,'createdAt',c.created_at,'updatedAt',c.updated_at) ORDER BY c.created_at,c.id)
          FROM taska.issue_comments c WHERE c.tenant_id=i.tenant_id AND c.project_id=i.project_id
            AND c.issue_id=i.id AND c.deleted_at IS NULL),'[]'::jsonb),
        'worklogs',coalesce((SELECT jsonb_agg(jsonb_build_object('id',w.id,'authorId',w.author_user_id,
          'comment',w.comment,'minutes',w.spent_minutes,'date',w.work_date) ORDER BY w.work_date,w.id)
          FROM taska.issue_worklogs w WHERE w.tenant_id=i.tenant_id AND w.project_id=i.project_id
            AND w.issue_id=i.id AND w.deleted_at IS NULL),'[]'::jsonb),
        'history',coalesce((SELECT jsonb_agg(jsonb_build_object('id',h.id,'authorId',h.actor_user_id,
          'event',h.event_type,'occurredAt',h.occurred_at) ORDER BY h.occurred_at,h.id)
          FROM taska.issue_history h WHERE h.tenant_id=i.tenant_id AND h.issue_id=i.id
            AND h.event_type NOT IN ('LINK_CREATED','LINK_DELETED')),'[]'::jsonb)
      )::text AS payload
      FROM taska.issues i WHERE i.tenant_id=:t AND i.project_id=:p AND i.deleted_at IS NULL
      AND (:first OR i.id>:after) ORDER BY i.id LIMIT 12
      """;

  private record Row(UUID id, ObjectNode json) {}

  @Override
  public Mono<ExportPage> page(Mono<ExportPageQuery> request) {
    return RpcContextBridge.inbound(
            request.flatMap(
                q ->
                    ExportReadAuthority.tenant("readExportPage")
                        .flatMap(
                            t -> {
                              var p = UUID.fromString(q.getProjectId());
                              return tx.execute(
                                      db ->
                                          db.sql(PAGE)
                                              .bind("t", t)
                                              .bind("p", p)
                                              .bind("first", !q.hasAfterId())
                                              .bind(
                                                  "after",
                                                  q.hasAfterId()
                                                      ? UUID.fromString(q.getAfterId())
                                                      : new UUID(0, 0))
                                              .map(
                                                  (r, m) ->
                                                      new Row(
                                                          r.get("id", UUID.class),
                                                          (ObjectNode)
                                                              JSON.readTree(
                                                                  r.get("payload", String.class))))
                                              .all()
                                              .collectList())
                                  .flatMap(rows -> enrich(rows, p, q.getAttachments()));
                            })))
        .onErrorMap(DomainException.class, GrpcExceptionMapper::toStatusRuntimeException)
        .onErrorMap(GrpcExceptionMapper::toGrpcStatus);
  }

  private Mono<ExportPage> enrich(List<Row> rows, UUID project, boolean include) {
    var ids = new LinkedHashSet<UUID>();
    for (var row : rows)
      for (var field : List.of("comments", "worklogs", "history"))
        for (var item : row.json().get(field))
          if (item.path("authorId").isString())
            ids.add(UUID.fromString(item.get("authorId").asString()));
    return authors
        .profiles(ids)
        .flatMapMany(
            profiles ->
                Flux.fromIterable(rows)
                    .concatMap(
                        row -> {
                          for (var field : List.of("comments", "worklogs", "history"))
                            for (var item : row.json().get(field))
                              if (item.path("authorId").isString()) {
                                var actor =
                                    profiles.get(UUID.fromString(item.get("authorId").asString()));
                                // No live names persisted either: a profile may close while an
                                // archive is READY.
                                if (actor != null
                                    && "Удалённый пользователь".equals(actor.getDisplayName()))
                                  ((ObjectNode) item).put("author", "Удалённый пользователь");
                              }
                          var issue =
                              ExportIssue.newBuilder()
                                  .setIssueId(row.id().toString())
                                  .setJson(ByteString.copyFrom(JSON.writeValueAsBytes(row.json())));
                          if (!include) return Mono.just(issue.build());
                          return attachments
                              .list(project, row.id())
                              .map(
                                  items -> {
                                    for (var file : items)
                                      issue.addFiles(
                                          ExportFile.newBuilder()
                                              .setId(file.id().toString())
                                              .setFileName(file.filename())
                                              .setSize(file.size())
                                              .setChecksum(file.checksum()));
                                    return issue.build();
                                  });
                        }))
        .collectList()
        .map(items -> ExportPage.newBuilder().addAllIssues(items).build());
  }

  @Override
  public Mono<ExportContent> content(Mono<ExportContentQuery> request) {
    return RpcContextBridge.inbound(
            request.flatMap(
                q ->
                    ExportReadAuthority.tenant("readExportContent")
                        .flatMap(
                            t ->
                                attachments.item(
                                    UUID.fromString(q.getProjectId()),
                                    UUID.fromString(q.getIssueId()),
                                    UUID.fromString(q.getAttachmentId()),
                                    true))
                        .flatMap(
                            file -> {
                              if (!file.checksum().equals(q.getChecksum())
                                  || q.getOffset() < 0
                                  || (file.size() > 0
                                      ? q.getOffset() >= file.size()
                                      : q.getOffset() != 0))
                                return Mono.error(
                                    new DomainException(
                                        DomainStatus.FAILED_PRECONDITION, "VERSION_CONFLICT"));
                              int count = (int) Math.min(262144L, file.size() - q.getOffset());
                              Mono<byte[]> data =
                                  count == 0
                                      ? objects
                                          .head(file.key(), file.version(), 0)
                                          .thenReturn(new byte[0])
                                      : objects.read(
                                          file.key(),
                                          file.version(),
                                          file.size(),
                                          q.getOffset(),
                                          count);
                              return data.filter(b -> b.length == count)
                                  .switchIfEmpty(
                                      Mono.error(
                                          new DomainException(
                                              DomainStatus.UNAVAILABLE,
                                              "EXPORT_SOURCE_UNAVAILABLE")))
                                  .map(
                                      b ->
                                          ExportContent.newBuilder()
                                              .setData(ByteString.copyFrom(b))
                                              .build());
                            })))
        .onErrorMap(DomainException.class, GrpcExceptionMapper::toStatusRuntimeException)
        .onErrorMap(GrpcExceptionMapper::toGrpcStatus);
  }
}
