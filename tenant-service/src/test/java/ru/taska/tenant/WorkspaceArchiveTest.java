package ru.taska.tenant;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.google.protobuf.ByteString;
import java.io.ByteArrayInputStream;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.zip.ZipInputStream;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;

class WorkspaceArchiveTest {
  private final WorkspaceSources source = mock(WorkspaceSources.class);
  private final UUID tenant = UUID.randomUUID();
  private final String project = UUID.randomUUID().toString();
  private final String issue = UUID.randomUUID().toString();
  private final ExportFile file =
      ExportFile.newBuilder()
          .setId(UUID.randomUUID().toString())
          .setFileName("../../secret.txt")
          .setSize(262145)
          .setChecksum("etag")
          .build();

  private Mono<byte[]> archive(Mono<Void> guard, long limit) {
    var p = ExportProject.newBuilder().setProjectId(project).build();
    when(source.page(tenant, project, null, true))
        .thenReturn(
            Mono.just(
                ExportPage.newBuilder()
                    .addIssues(
                        ExportIssue.newBuilder()
                            .setIssueId(issue)
                            .setJson(ByteString.copyFromUtf8("{}"))
                            .addFiles(file))
                    .build()));
    when(source.page(tenant, project, issue, true))
        .thenReturn(Mono.just(ExportPage.getDefaultInstance()));
    return new WorkspaceArchive(source, tenant, limit, guard).build(List.of(p), true);
  }

  @Test
  void boundedChunksAndSafePaths() throws Exception {
    when(source.content(tenant, project, issue, file, 0)).thenReturn(Mono.just(new byte[262144]));
    when(source.content(tenant, project, issue, file, 262144))
        .thenReturn(Mono.just(new byte[] {7}));
    var checks = new AtomicInteger();
    var data = archive(Mono.fromRunnable(checks::incrementAndGet), 300000).block();
    assertEquals(4, checks.get());
    var entries = new HashMap<String, byte[]>();
    try (var zip = new ZipInputStream(new ByteArrayInputStream(data))) {
      for (var e = zip.getNextEntry(); e != null; e = zip.getNextEntry()) {
        assertFalse(e.getName().contains(".."));
        entries.put(e.getName(), zip.readAllBytes());
      }
    }
    assertEquals(5, entries.size());
    var bytes = entries.get(project + "/issues/" + issue + "/attachments/" + file.getId() + ".bin");
    assertEquals(262145, bytes.length);
    assertEquals(7, bytes[262144]);
  }

  @Test
  void revocationStopsBeforeRead() {
    assertThrows(
        IllegalStateException.class,
        () -> archive(Mono.error(new IllegalStateException("revoked")), 300000).block());
    verify(source, never()).page(any(), anyString(), any(), anyBoolean());
  }

  @Test
  void rejectOversizeAndShortRange() {
    assertThrows(IllegalStateException.class, () -> archive(Mono.empty(), 1024).block());
    verify(source, never()).content(any(), anyString(), anyString(), any(), anyLong());
    when(source.content(tenant, project, issue, file, 0)).thenReturn(Mono.just(new byte[] {1}));
    assertThrows(IllegalStateException.class, () -> archive(Mono.empty(), 300000).block());
  }
}
