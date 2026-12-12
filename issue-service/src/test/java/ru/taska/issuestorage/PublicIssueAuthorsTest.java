package ru.taska.issuestorage;

import static org.junit.jupiter.api.Assertions.*;

import java.util.*;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;
import ru.taska.api.common.v1.UserSummaryResponse;
import ru.taska.api.issue.v1.GetIssueDetailsResponse;
import ru.taska.api.issue.v1.IssueDetailsResponse;
import ru.taska.api.issue.v1.IssueHistoryResponse;

class PublicIssueAuthorsTest {
  @Test
  void profilesOfReporterAssigneeAndHistoryShareOneBoundedLookup() {
    UUID reporter = UUID.randomUUID(), assignee = UUID.randomUUID();
    var author =
        UserSummaryResponse.newBuilder().setId(reporter.toString()).setDisplayName("Автор").build();
    var owner =
        UserSummaryResponse.newBuilder()
            .setId(assignee.toString())
            .setDisplayName("Исполнитель")
            .build();
    var calls = new ArrayList<List<UUID>>();
    var authors =
        new PublicIssueAuthors(
            ids -> {
              calls.add(ids);
              return Mono.just(Map.of(reporter, author, assignee, owner));
            });
    var source =
        GetIssueDetailsResponse.newBuilder()
            .setIssue(
                IssueDetailsResponse.newBuilder()
                    .setReporterId(reporter.toString())
                    .setAssigneeId(assignee.toString()))
            .addHistory(IssueHistoryResponse.newBuilder().setActorUserId(reporter.toString()))
            .build();
    var result = authors.details(source).block();
    assertEquals(List.of(List.of(reporter, assignee)), calls);
    assertEquals(author, result.getIssue().getReporter());
    assertEquals(owner, result.getIssue().getAssignee());
    assertEquals(author, result.getHistory(0).getActor());
    assertFalse(source.getIssue().hasReporter());
  }

  @Test
  void inaccessibleProfilesCannotRestoreSnapshotsOrHideDirectoryFailure() {
    UUID reporter = UUID.randomUUID(), assignee = UUID.randomUUID();
    var stale = UserSummaryResponse.newBuilder().setDisplayName("private").setAvatarUrl("old");
    var source =
        GetIssueDetailsResponse.newBuilder()
            .setIssue(
                IssueDetailsResponse.newBuilder()
                    .setReporterId(reporter.toString())
                    .setAssigneeId(assignee.toString())
                    .setReporter(stale)
                    .setAssignee(stale))
            .build();
    var result = new PublicIssueAuthors(ids -> Mono.just(Map.of())).details(source).block();
    assertEquals(reporter.toString(), result.getIssue().getReporter().getId());
    assertEquals("Пользователь недоступен", result.getIssue().getReporter().getDisplayName());
    assertFalse(result.getIssue().getReporter().hasAvatarUrl());
    assertFalse(result.getIssue().hasAssignee());
    var failure = new IllegalStateException("profile service unavailable");
    var unavailable = new PublicIssueAuthors(ids -> Mono.error(failure));
    assertSame(
        failure,
        assertThrows(IllegalStateException.class, () -> unavailable.details(source).block()));
  }

  @Test
  void oldSnapshotAndParticipantsAreReplacedWithoutTouchingProse() {
    UUID former = UUID.randomUUID(), missing = UUID.randomUUID();
    var old =
        UserSummaryResponse.newBuilder()
            .setId(former.toString())
            .setDisplayName("Private name")
            .setAvatarUrl("old-avatar")
            .build();
    var safe =
        UserSummaryResponse.newBuilder()
            .setId(former.toString())
            .setDisplayName("Удалённый пользователь")
            .build();
    var event =
        IssueHistoryResponse.newBuilder()
            .setActorUserId(former.toString())
            .setActor(old)
            .putParticipants(former.toString(), old)
            .setPayload(
                """
                {"authorUserId":"%s","previousAssigneeId":"%s","actorSnapshot":{"name":"Old"},
                 "body":"literal: email and displayName","nested":[{"author_email":"old@example.invalid"}]}
                """
                    .formatted(former, missing))
            .build();
    var result =
        new PublicIssueAuthors(ids -> Mono.just(Map.of(former, safe)))
            .history(List.of(event))
            .block()
            .getFirst();
    assertEquals(safe, result.getActor());
    assertEquals(Map.of(former.toString(), safe), result.getParticipantsMap());
    assertTrue(result.getPayload().contains("literal: email and displayName"));
    assertTrue(result.getPayload().contains(former.toString()));
    assertFalse(result.getPayload().contains("Old"));
    assertFalse(result.getPayload().contains("old@example.invalid"));
    assertTrue(event.getPayload().contains("Old"));
    assertEquals(old, event.getActor());
  }

  @Test
  void lookupUsesBoundedDistinctIdsAndNeverFallsBackToStaleCards() {
    List<Integer> sizes = new ArrayList<>();
    var authors =
        new PublicIssueAuthors(
            ids -> {
              sizes.add(ids.size());
              return Mono.just(Map.of());
            });
    var events = new ArrayList<IssueHistoryResponse>();
    for (int i = 0; i < 101; i++)
      events.add(
          IssueHistoryResponse.newBuilder()
              .setActorUserId(UUID.randomUUID().toString())
              .setActor(UserSummaryResponse.newBuilder().setDisplayName("not current"))
              .build());
    events.add(events.getFirst());
    var result = authors.history(events).block();
    assertEquals(List.of(100, 1), sizes);
    assertTrue(result.stream().noneMatch(IssueHistoryResponse::hasActor));
    assertEquals(102, result.size());
  }
}
