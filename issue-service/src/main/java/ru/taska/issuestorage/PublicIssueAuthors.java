package ru.taska.issuestorage;

import java.util.*;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import ru.taska.api.common.v1.UserSummaryResponse;
import ru.taska.api.issue.v1.GetIssueDetailsResponse;
import ru.taska.api.issue.v1.IssueHistoryResponse;
import ru.taska.util.HistoryParticipants;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

/** Materialize public identities after ACL checks. Never trust a profile embedded in old events. */
public final class PublicIssueAuthors {
  private static final JsonMapper JSON = JsonMapper.builder().build();
  private final TenantIssueSubresourceApi.Authors directory;
  private static final Set<String> PROFILE_FIELDS =
      Set.of(
          "displayname",
          "email",
          "emailaddress",
          "avatar",
          "avatarurl",
          "avatarkey",
          "profile",
          "userprofile",
          "authorname",
          "actorname",
          "authorprofile",
          "actorprofile",
          "authorsnapshot",
          "actorsnapshot",
          "profilesnapshot",
          "usersnapshot",
          "userdisplayname",
          "authordisplayname",
          "actordisplayname",
          "actoremail",
          "authoremail",
          "actoravatar",
          "authoravatar",
          "actoravatarurl",
          "authoravatarurl",
          "assigneename",
          "reportername",
          "participantprofiles");
  private static final Set<String> PEOPLE =
      Set.of(
          "author",
          "actor",
          "user",
          "reporter",
          "assignee",
          "previousassignee",
          "watchers",
          "participants");

  public PublicIssueAuthors(TenantIssueSubresourceApi.Authors directory) {
    this.directory = directory;
  }

  public Mono<Map<UUID, UserSummaryResponse>> profiles(Collection<UUID> authors) {
    return Flux.fromIterable(authors)
        .distinct()
        .buffer(100)
        .concatMap(directory::profiles)
        .reduce(
            new HashMap<UUID, UserSummaryResponse>(),
            (all, part) -> {
              all.putAll(part);
              return all;
            })
        .map(Map::copyOf);
  }

  // Inspect server-owned JSON properties only. A comment or description is opaque,
  // even when its text happens to look like JSON, a name or an email address.
  private static void strip(JsonNode node) {
    if (node instanceof ObjectNode object) {
      for (var entry : List.copyOf(object.properties())) {
        String key = entry.getKey().replace("_", "").replace("-", "").toLowerCase(Locale.ROOT);
        JsonNode value = entry.getValue();
        if (PROFILE_FIELDS.contains(key) || PEOPLE.contains(key)) object.remove(entry.getKey());
        else strip(value);
      }
    } else if (node.isArray()) {
      for (JsonNode child : node) strip(child);
    }
  }

  private record Row(IssueHistoryResponse event, Set<UUID> participants) {}

  public Mono<List<IssueHistoryResponse>> history(List<IssueHistoryResponse> source) {
    return resolve(source, List.of()).map(Resolved::history);
  }

  private record Resolved(
      List<IssueHistoryResponse> history, Map<UUID, UserSummaryResponse> profiles) {}

  Mono<GetIssueDetailsResponse> details(GetIssueDetailsResponse source) {
    var issue = source.getIssue();
    UUID reporter = UUID.fromString(issue.getReporterId());
    UUID assignee = issue.hasAssigneeId() ? UUID.fromString(issue.getAssigneeId()) : null;
    return resolve(
            source.getHistoryList(),
            assignee == null ? List.of(reporter) : List.of(reporter, assignee))
        .map(
            resolved -> {
              var card = issue.toBuilder().clearReporter().clearAssignee();
              // The reporter object is required by REST. The ID is already public on this card.
              var profile = resolved.profiles().get(reporter);
              if (profile == null) {
                profile =
                    UserSummaryResponse.newBuilder()
                        .setId(issue.getReporterId())
                        .setDisplayName("Пользователь недоступен")
                        .build();
              }
              card.setReporter(profile);
              if (assignee != null && resolved.profiles().containsKey(assignee))
                card.setAssignee(resolved.profiles().get(assignee));
              return source.toBuilder()
                  .setIssue(card)
                  .clearHistory()
                  .addAllHistory(resolved.history())
                  .build();
            });
  }

  private Mono<Resolved> resolve(List<IssueHistoryResponse> source, Collection<UUID> cardIds) {
    var ids = new LinkedHashSet<>(cardIds);
    var rows = new ArrayList<Row>();
    for (var original : source) {
      var event = original.toBuilder().clearActor().clearParticipants();
      ids.add(UUID.fromString(original.getActorUserId()));
      Set<UUID> participants = Set.of();
      if (!original.getPayload().isBlank()) {
        var payload = JSON.readTree(original.getPayload());
        participants = HistoryParticipants.ids(payload);
        ids.addAll(participants);
        strip(payload);
        event.setPayload(JSON.writeValueAsString(payload));
      }
      rows.add(new Row(event.build(), participants));
    }
    return profiles(ids)
        .map(
            profiles ->
                new Resolved(
                    rows.stream()
                        .map(
                            row -> {
                              var builder = row.event().toBuilder();
                              var actor = profiles.get(UUID.fromString(builder.getActorUserId()));
                              if (actor != null) builder.setActor(actor);
                              for (UUID id : row.participants())
                                if (profiles.containsKey(id))
                                  builder.putParticipants(id.toString(), profiles.get(id));
                              return builder.build();
                            })
                        .toList(),
                    profiles));
  }
}
