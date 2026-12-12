package ru.taska.tenant;

import java.io.*;
import java.util.*;
import java.util.zip.*;
import reactor.core.publisher.*;
import reactor.core.scheduler.Schedulers;
import ru.taska.api.b2b.v1.*;
import tools.jackson.databind.json.JsonMapper;

/** One writer, one source range at a time. Never use user-provided filenames as ZIP paths. */
final class WorkspaceArchive implements AutoCloseable {
  private static final JsonMapper JSON = JsonMapper.builder().build();
  private static final int CHUNK = 262144;
  private final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
  private final ZipOutputStream zip = new ZipOutputStream(bytes);
  private long remaining;
  private final WorkspaceSources sources;
  private final UUID tenant;

  private final Mono<Void> recheck;

  WorkspaceArchive(WorkspaceSources sources, UUID tenant, long limit, Mono<Void> recheck) {
    this.recheck = recheck;
    this.sources = sources;
    this.tenant = tenant;
    this.remaining = limit;
  }

  Mono<byte[]> build(List<ExportProject> projects, boolean include) {
    return Mono.fromRunnable(
            () ->
                put(
                    "manifest.json",
                    JSON.writeValueAsBytes(
                        Map.of(
                            "tenantId",
                            tenant,
                            "includeAttachments",
                            include,
                            "projects",
                            projects.stream().map(ExportProject::getProjectId).toList()))))
        .thenMany(Flux.fromIterable(projects).concatMap(p -> project(p, include), 1))
        .then(
            Mono.fromCallable(
                () -> {
                  zip.finish();
                  return bytes.toByteArray();
                }))
        .subscribeOn(Schedulers.boundedElastic())
        .doFinally(s -> close());
  }

  private Mono<Void> project(ExportProject p, boolean include) {
    String id = UUID.fromString(p.getProjectId()).toString();
    put(
        id + "/project.json",
        JSON.writeValueAsBytes(
            Map.of(
                "id",
                id,
                "key",
                p.getProjectKey(),
                "name",
                p.getName(),
                "description",
                p.getDescription(),
                "archived",
                p.getArchived())));
    return recheck
        .then(Mono.defer(() -> sources.page(tenant, id, null, include)))
        .expand(
            page -> {
              if (page.getIssuesCount() == 0) return Mono.empty();
              return recheck.then(
                  Mono.defer(
                      () ->
                          sources.page(
                              tenant,
                              id,
                              page.getIssues(page.getIssuesCount() - 1).getIssueId(),
                              include)));
            },
            1)
        .concatMapIterable(ExportPage::getIssuesList, 1)
        .publishOn(Schedulers.boundedElastic(), 1)
        .concatMap(
            issue -> {
              String dir = id + "/issues/" + UUID.fromString(issue.getIssueId()) + "/";
              put(dir + "issue.json", issue.getJson().toByteArray());
              if (!include) return Mono.empty();
              return Flux.fromIterable(issue.getFilesList())
                  .publishOn(Schedulers.boundedElastic(), 1)
                  .concatMap(file -> file(id, issue.getIssueId(), dir, file), 1)
                  .then();
            },
            1)
        .then();
  }

  private Mono<Void> file(String project, String issue, String dir, ExportFile file) {
    long length = file.getSize();
    if (length < 0 || length > remaining) throw new IllegalStateException("EXPORT_SIZE_LIMIT");
    String path = dir + "attachments/" + UUID.fromString(file.getId());
    put(
        path + ".json",
        JSON.writeValueAsBytes(
            Map.of("name", file.getFileName(), "size", length, "checksum", file.getChecksum())));
    begin(path + ".bin");
    return Flux.range(0, (int) Math.max(1, (length + CHUNK - 1) / CHUNK))
        .concatMap(
            part -> {
              long offset = (long) part * CHUNK;
              return recheck
                  .then(Mono.defer(() -> sources.content(tenant, project, issue, file, offset)))
                  .switchIfEmpty(Mono.error(new IllegalStateException("MISSING_RANGE")))
                  .publishOn(Schedulers.boundedElastic())
                  .doOnNext(
                      data -> {
                        if (data.length != Math.min(CHUNK, length - offset))
                          throw new IllegalStateException("SHORT_RANGE");
                        write(data);
                      });
            },
            1)
        .then(Mono.fromRunnable(this::end));
  }

  private void put(String path, byte[] data) {
    begin(path);
    write(data);
    end();
  }

  private void begin(String path) {
    remaining -= 128L + 2L * path.length();
    if (remaining < 0) throw new IllegalStateException("EXPORT_SIZE_LIMIT");
    try {
      zip.putNextEntry(new ZipEntry(path));
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private void write(byte[] data) {
    remaining -= data.length;
    if (remaining < 0) throw new IllegalStateException("EXPORT_SIZE_LIMIT");
    try {
      zip.write(data);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private void end() {
    try {
      zip.closeEntry();
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  @Override
  public void close() {
    try {
      zip.close();
    } catch (IOException ignored) {
      /* no external stream */
    }
  }
}
