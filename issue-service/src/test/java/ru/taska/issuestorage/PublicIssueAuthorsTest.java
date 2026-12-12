package ru.taska.issuestorage;

import static org.junit.jupiter.api.Assertions.*;

import java.util.*;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;
import ru.taska.api.common.v1.UserSummaryResponse;
import ru.taska.api.issue.v1.IssueHistoryResponse;

class PublicIssueAuthorsTest {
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
