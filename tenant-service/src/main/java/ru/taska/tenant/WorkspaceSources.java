package ru.taska.tenant;

import java.util.*;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.capability.ManagedDomainReads;

class WorkspaceSources {
  private final ManagedDomainReads reads;

  WorkspaceSources(ManagedDomainReads reads) {
    this.reads = reads;
  }

  Mono<List<ExportProject>> projects(
      UUID tenant, UUID actor, long generation, boolean administrator) {
    return reads
        .service(
            "EXPORT_BUILD",
            "project-service",
            ProjectExportServiceGrpc.getScopeMethod().getFullMethodName(),
            "readExportScope",
            tenant,
            Set.of("export:read"),
            ctx ->
                ExportScopeQuery.newBuilder()
                    .setContext(ctx)
                    .setActorId(actor.toString())
                    .setMembershipVersion(generation)
                    .setTenantAdmin(administrator)
                    .build(),
            (q, auth) ->
                ReactorProjectExportServiceGrpc.newReactorStub(reads.channel("project-service"))
                    .withInterceptors(auth)
                    .scope(q))
        .map(ExportProjects::getProjectsList);
  }

  Mono<ExportPage> page(UUID tenant, String project, String after, boolean attachments) {
    return reads.service(
        "EXPORT_BUILD",
        "issue-service",
        IssueExportServiceGrpc.getPageMethod().getFullMethodName(),
        "readExportPage",
        tenant,
        Set.of("export:read"),
        ctx -> {
          var q =
              ExportPageQuery.newBuilder()
                  .setContext(ctx)
                  .setProjectId(project)
                  .setAttachments(attachments);
          if (after != null) q.setAfterId(after);
          return q.build();
        },
        (q, auth) ->
            ReactorIssueExportServiceGrpc.newReactorStub(reads.channel("issue-service"))
                .withInterceptors(auth)
                .page(q));
  }

  Mono<byte[]> content(UUID tenant, String project, String issue, ExportFile file, long offset) {
    return reads
        .service(
            "EXPORT_BUILD",
            "issue-service",
            IssueExportServiceGrpc.getContentMethod().getFullMethodName(),
            "readExportContent",
            tenant,
            Set.of("export:read"),
            ctx ->
                ExportContentQuery.newBuilder()
                    .setContext(ctx)
                    .setProjectId(project)
                    .setIssueId(issue)
                    .setAttachmentId(file.getId())
                    .setChecksum(file.getChecksum())
                    .setOffset(offset)
                    .build(),
            (q, auth) ->
                ReactorIssueExportServiceGrpc.newReactorStub(reads.channel("issue-service"))
                    .withInterceptors(auth)
                    .content(q))
        .map(chunk -> chunk.getData().toByteArray());
  }
}
