package ru.taska.mcp;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

@Component
public class WriteTools implements ToolContributor {
  private static final Map<String, String> PATCH =
      Map.ofEntries(
          Map.entry("summary", "summary"),
          Map.entry("description", "description"),
          Map.entry("priority", "priority"),
          Map.entry("issue_type", "issueType"),
          Map.entry("story_points", "storyPoints"),
          Map.entry("start_date", "startDate"),
          Map.entry("due_date", "dueDate"),
          Map.entry("original_estimate_minutes", "originalEstimateMinutes"),
          Map.entry("remaining_estimate_minutes", "remainingEstimateMinutes"));
  private final GatewayClient gateway;
  private final WriteToolSupport support;
  private final ToolSchemas schemas;
  private final JsonMapper mapper;

  public WriteTools(
      GatewayClient gateway, WriteToolSupport support, ToolSchemas schemas, JsonMapper mapper) {
    this.gateway = gateway;
    this.support = support;
    this.schemas = schemas;
    this.mapper = mapper;
  }

  @Override
  public List<ToolRegistration> tools() {
    return List.of(
        tool(
            "create_issue",
            "Create one issue after user authorization. The required idempotency_key is a"
                + " new UUID for each new intent; retries keep the same UUID and arguments."
                + " Assignment and labels are separate steps; partial_success returns the created key and"
                + " the remaining steps.",
            true,
            this::createIssue),
        tool(
            "update_issue",
            "Conditionally update issue fields. PATCH preserves absent fields; explicit null clears"
                + " nullable fields. On conflict, read the current version again; do not overwrite"
                + " automatically.",
            false,
            this::updateIssue),
        tool(
            "transition_issue",
            "Transition one issue to an exact target status/key of its workflow using If-Match. An"
                + " already reached status performs no write. If a transition is unavailable, allowed"
                + " alternatives are shown.",
            true,
            this::transitionIssue),
        tool(
            "assign_issue",
            "Conditionally assign one assignee (me, UUID, exact name/email); null removes the"
                + " assignee. Ambiguity returns candidates. The same assignee performs no"
                + " write.",
            true,
            this::assignIssue),
        tool(
            "add_comment",
            "Add one comment (up to 10000 characters). idempotency_key is required: a new UUID"
                + " for a new command. Native tenant-storage supports retrying with the same key and"
                + " arguments; after a disconnect on legacy, read comments again first.",
            false,
            call ->
                issueWrite(
                    call,
                    GatewayMutation.COMMENT,
                    Map.of("body", call.arguments().string("body")),
                    "comment added")),
        tool(
            "log_work",
            "Add one worklog for a date, 1..1440 minutes, with comment up to 2000 characters. Requires"
                + " idempotency_key. Native tenant-storage supports retrying with the same key and"
                + " arguments; after a disconnect on legacy, read worklogs again first.",
            false,
            this::logWork),
        tool(
            "add_label",
            "Attach an existing project label to one issue; an existing attachment does not create"
                + " another event.",
            true,
            call -> label(call, true)),
        tool(
            "remove_label",
            "Remove only the label attachment from an issue; the label itself is not deleted. A missing attachment"
                + " performs no write.",
            true,
            call -> label(call, false)),
        tool(
            "link_issues",
            "Link two accessible issues. Durable idempotency is unavailable: after a disconnect, read"
                + " links again through get_issue; do not retry automatically if the outcome is ambiguous.",
            false,
            this::linkIssues),
        tool(
            "watch_issue",
            "Watch one issue as the current user; retrying is safe.",
            true,
            call -> issueWrite(call, GatewayMutation.WATCH, null, "watching enabled")),
        tool(
            "unwatch_issue",
            "Stop watching one issue as the current user; retrying is safe.",
            true,
            call -> issueWrite(call, GatewayMutation.UNWATCH, null, "watching disabled")),
        tool(
            "mark_notifications_read",
            "Mark exactly one of your own notifications read by UUID; a bulk operation is"
                + " unavailable, retrying is safe.",
            true,
            this::markNotification));
  }

  private ToolRegistration tool(
      String name,
      String description,
      boolean idempotent,
      Function<ToolInvocation, Mono<ToolData>> handler) {
    return new ToolRegistration(
        schemas.definition(
            "/schemas/write-tools.json", name, description, "write", false, idempotent),
        handler);
  }

  private Mono<ToolData> updateIssue(ToolInvocation call) {
    if (call.arguments().has("summary") && call.arguments().string("summary").isBlank())
      return Mono.error(ToolArguments.invalid("summary must not contain only whitespace."));
    return call.resolver()
        .issue(call.arguments().key("issue_key"))
        .flatMap(
            issue -> {
              ObjectNode body = mapper.createObjectNode();
              PATCH.forEach(
                  (argument, field) -> {
                    if (call.arguments().has(argument))
                      body.set(field, mapper.valueToTree(call.arguments().values().get(argument)));
                  });
              Mono<Void> validate =
                  call.arguments().has("issue_type")
                      ? support
                          .project(call, issue)
                          .flatMap(project -> call.resolver().projectContext(project))
                          .doOnNext(
                              context ->
                                  WriteToolSupport.type(
                                      context, call.arguments().string("issue_type")))
                          .then()
                      : Mono.empty();
              return validate
                  .then(
                      Mono.defer(
                          () ->
                              support.conditional(
                                  call,
                                  issue,
                                  GatewayMutation.PATCH_ISSUE,
                                  Map.of("issueId", issue.id()),
                                  body)))
                  .map(data -> new ToolData(data, issue.context(), WriteToolSupport.summary(data)));
            });
  }

  private Mono<ToolData> assignIssue(ToolInvocation call) {
    return call.resolver()
        .issue(call.arguments().key("issue_key"))
        .flatMap(
            issue -> {
              String requested = call.arguments().string("assignee");
              Mono<String> selector =
                  requested == null ? Mono.just("") : call.resolver().user(requested);
              return selector.flatMap(
                  id -> {
                    if (id.equals(issue.value().path("assigneeId").asText("")))
                      return Mono.just(
                          new ToolData(
                              issue.value(),
                              issue.context(),
                              WriteToolSupport.summary(issue.value())
                                  + "; the assignee is already set"));
                    ObjectNode body = mapper.createObjectNode();
                    if (requested == null) body.putNull("assigneeId");
                    else body.put("assigneeId", id);
                    return support
                        .conditional(
                            call,
                            issue,
                            GatewayMutation.PATCH_ISSUE,
                            Map.of("issueId", issue.id()),
                            body)
                        .map(
                            data ->
                                new ToolData(
                                    data, issue.context(), WriteToolSupport.summary(data)));
                  });
            });
  }

  private Mono<ToolData> transitionIssue(ToolInvocation call) {
    return call.resolver()
        .issue(call.arguments().key("issue_key"))
        .flatMap(
            issue ->
                support
                    .project(call, issue)
                    .flatMap(project -> call.resolver().projectContext(project))
                    .flatMap(
                        context -> {
                          String type = ToolResolver.requiredText(issue.value(), "issueType"),
                              status = ToolResolver.requiredText(issue.value(), "status");
                          JsonNode workflow = null;
                          for (JsonNode entry : ToolResolver.requiredArray(context, "workflows"))
                            if (type.equals(entry.path("issueType").asText())) {
                              if (workflow != null)
                                return Mono.error(
                                    new GatewayToolException(
                                        "upstream_error", "The issue type workflow is ambiguous."));
                              workflow = entry.get("workflow");
                            }
                          if (workflow == null)
                            return Mono.error(
                                new GatewayToolException(
                                    "failed_precondition",
                                    "The custom issue type has no workflow.",
                                    Map.of("reason", "WORKFLOW_NOT_CONFIGURED")));
                          String target = call.arguments().string("target_status").trim();
                          List<JsonNode> targets = new ArrayList<>();
                          String currentId = null;
                          for (JsonNode value : ToolResolver.requiredArray(workflow, "statuses")) {
                            if (status.equals(value.path("statusKey").asText()))
                              currentId = ToolResolver.requiredText(value, "id");
                            if (target.equals(value.path("statusKey").asText())
                                || target.equals(value.path("name").asText())
                                || target.equals(value.path("id").asText())) targets.add(value);
                          }
                          List<String> allowed = new ArrayList<>();
                          List<String> matches = new ArrayList<>();
                          for (JsonNode edge :
                              ToolResolver.requiredArray(workflow, "transitions")) {
                            if (currentId == null
                                || !currentId.equals(edge.path("fromStatusId").asText())
                                || edge.path("hidden").asBoolean(false)) continue;
                            for (JsonNode value : ToolResolver.requiredArray(workflow, "statuses"))
                              if (value
                                  .path("id")
                                  .asText()
                                  .equals(edge.path("toStatusId").asText()))
                                allowed.add(
                                    ToolResultFactory.codePoints(
                                        value.path("statusKey").asText()
                                            + " ("
                                            + value.path("name").asText()
                                            + ")",
                                        200));
                            if (targets.size() == 1
                                && targets
                                    .getFirst()
                                    .path("id")
                                    .asText()
                                    .equals(edge.path("toStatusId").asText()))
                              matches.add(ToolResolver.requiredText(edge, "id"));
                          }
                          if (targets.size() == 1
                              && status.equals(targets.getFirst().path("statusKey").asText()))
                            return Mono.just(
                                new ToolData(
                                    mapper.valueToTree(
                                        Map.of("issue", issue.value(), "history", List.of())),
                                    issue.context(),
                                    WriteToolSupport.summary(issue.value())
                                        + "; the target status has already been reached"));
                          if (targets.size() != 1 || matches.size() != 1)
                            return Mono.error(
                                new GatewayToolException(
                                    "invalid_argument",
                                    "No unambiguous allowed transition exists from the current status."
                                        + " Choose an available target status.",
                                    Map.of(
                                        "reason",
                                        "TRANSITION_NOT_AVAILABLE",
                                        "allowed_values",
                                        allowed.stream().distinct().limit(100).toList())));
                          return support
                              .conditional(
                                  call,
                                  issue,
                                  GatewayMutation.TRANSITION_ISSUE,
                                  Map.of("issueId", issue.id(), "transitionId", matches.getFirst()),
                                  null)
                              .map(
                                  data ->
                                      new ToolData(
                                          data,
                                          issue.context(),
                                          WriteToolSupport.summary(data.path("issue"))));
                        }));
  }

  private Mono<ToolData> logWork(ToolInvocation call) {
    try {
      java.time.LocalDate.parse(call.arguments().string("work_date"));
    } catch (java.time.format.DateTimeParseException error) {
      return Mono.error(
          ToolArguments.invalid("work_date must be a valid YYYY-MM-DD date."));
    }
    if (call.arguments().has("comment") && call.arguments().string("comment").length() > 2000)
      return Mono.error(
          new GatewayToolException(
              "invalid_argument",
              "comment: at most 2000 UTF-16 characters.",
              Map.of("reason", "TEXT_LIMIT")));
    Map<String, Object> body = new LinkedHashMap<>();
    body.put("spentMinutes", call.arguments().integer("spent_minutes", 0));
    body.put("workDate", call.arguments().string("work_date"));
    if (call.arguments().has("comment")) body.put("comment", call.arguments().string("comment"));
    return issueWrite(call, GatewayMutation.WORKLOG, body, "worklog added");
  }

  private Mono<ToolData> issueWrite(
      ToolInvocation call, GatewayMutation operation, Map<String, Object> body, String summary) {
    if (body != null
        && body.get("body") instanceof String text
        && (text.isBlank() || text.length() > 10000))
      return Mono.error(
          new GatewayToolException(
              "invalid_argument",
              "body: 1 to 10000 UTF-16 characters, not only whitespace.",
              Map.of("reason", "TEXT_LIMIT")));
    return call.resolver()
        .issue(call.arguments().key("issue_key"))
        .flatMap(
            issue ->
                gateway
                    .write(
                        operation,
                        call.context(),
                        issue.path(),
                        body == null ? null : mapper.valueToTree(body),
                        operation == GatewayMutation.COMMENT || operation == GatewayMutation.WORKLOG
                            ? GatewayWriteOptions.create(call.arguments().string("idempotency_key"))
                            : GatewayWriteOptions.none())
                    .map(
                        data ->
                            new ToolData(
                                data, issue.context(), summary + "; issue " + issue.key())));
  }

  private Mono<ToolData> label(ToolInvocation call, boolean add) {
    return call.resolver()
        .issue(call.arguments().key("issue_key"))
        .flatMap(
            issue ->
                support
                    .project(call, issue)
                    .flatMap(project -> call.resolver().projectContext(project))
                    .flatMap(
                        context -> {
                          String id =
                              WriteToolSupport.label(context, call.arguments().string("label"));
                          boolean exists = WriteToolSupport.hasLabel(issue.value(), id);
                          if (exists == add) return Mono.just(labelData(issue, issue.value()));
                          Map<String, Object> path = new LinkedHashMap<>(issue.path());
                          if (!add) path.put("labelId", id);
                          return gateway
                              .write(
                                  add ? GatewayMutation.ADD_LABEL : GatewayMutation.REMOVE_LABEL,
                                  call.context(),
                                  path,
                                  add ? mapper.valueToTree(Map.of("labelId", id)) : null,
                                  GatewayWriteOptions.none())
                              .then(support.fresh(call, issue.key()))
                              .map(current -> labelData(issue, current));
                        }));
  }

  private ToolData labelData(ToolResolver.Issue issue, JsonNode current) {
    return new ToolData(
        mapper.valueToTree(
            Map.of("issue", current, "labels", ToolResolver.requiredArray(current, "labels"))),
        issue.context(),
        WriteToolSupport.summary(current));
  }

  private Mono<ToolData> linkIssues(ToolInvocation call) {
    return call.resolver()
        .issue(call.arguments().key("issue_key"))
        .flatMap(
            source ->
                call.resolver()
                    .issue(call.arguments().key("target_issue_key"))
                    .flatMap(
                        target -> {
                          if (source.id().equals(target.id()))
                            return Mono.error(
                                ToolArguments.invalid("An issue cannot be linked to itself."));
                          call.auditTarget().record(source.key());
                          return gateway
                              .write(
                                  GatewayMutation.LINK_ISSUES,
                                  call.context(),
                                  Map.of("issueId", source.id()),
                                  mapper.valueToTree(
                                      Map.of(
                                          "targetIssueId",
                                          target.id(),
                                          "linkType",
                                          call.arguments().string("link_type"))),
                                  GatewayWriteOptions.none())
                              .map(
                                  data ->
                                      new ToolData(
                                          data,
                                          source.context(),
                                          "link "
                                              + source.key()
                                              + " → "
                                              + target.key()
                                              + " created"));
                        }));
  }

  private Mono<ToolData> markNotification(ToolInvocation call) {
    String id = call.arguments().string("notification_id");
    call.auditTarget().record(id);
    return gateway
        .write(
            GatewayMutation.MARK_NOTIFICATION_READ,
            call.context(),
            Map.of("notificationId", id),
            null,
            GatewayWriteOptions.none())
        .map(
            notification -> {
              if (!id.equals(notification.path("id").asText())
                  || !notification.path("readAt").isString())
                throw new GatewayToolException(
                    "upstream_error",
                    "The notification state is unconfirmed. Do not retry the write automatically;"
                        + " read list_notifications again.",
                    Map.of("reason", "WRITE_OUTCOME_UNKNOWN"));
              return new ToolData(
                  mapper.valueToTree(Map.of("notification_id", id, "read", true)),
                  "notification marked read");
            });
  }

  private record CreatePlan(
      ToolResolver.Project project, String type, String assignee, List<String> labels) {}

  private Mono<ToolData> createIssue(ToolInvocation call) {
    if (call.arguments().string("summary").isBlank())
      return Mono.error(ToolArguments.invalid("summary must not contain only whitespace."));
    return call.resolver()
        .project(call.arguments().key("project_key"))
        .flatMap(
            project -> {
              WriteToolSupport.requireActive(project);
              return call.resolver()
                  .projectContext(project)
                  .flatMap(
                      context -> {
                        String type =
                            WriteToolSupport.type(context, call.arguments().string("issue_type"));
                        List<String> labels = new ArrayList<>();
                        if (call.arguments().has("labels"))
                          for (Object selector :
                              (List<?>) call.arguments().values().get("labels")) {
                            String id = WriteToolSupport.label(context, selector.toString());
                            if (!labels.contains(id)) labels.add(id);
                          }
                        Mono<String> assignee =
                            call.arguments().has("assignee")
                                ? call.resolver().user(call.arguments().string("assignee"))
                                : Mono.just("");
                        return assignee.map(
                            id -> new CreatePlan(project, type, id, List.copyOf(labels)));
                      });
            })
        .flatMap(
            plan -> {
              Map<String, Object> body =
                  Map.of(
                      "issueType",
                      plan.type(),
                      "summary",
                      call.arguments().string("summary"),
                      "description",
                      call.arguments().has("description")
                          ? call.arguments().string("description")
                          : "",
                      "priority",
                      call.arguments().has("priority")
                          ? call.arguments().string("priority")
                          : "MEDIUM");
              return gateway
                  .write(
                      GatewayMutation.CREATE_ISSUE,
                      call.context(),
                      Map.of("projectId", plan.project().id()),
                      mapper.valueToTree(body),
                      GatewayWriteOptions.create(call.arguments().string("idempotency_key")))
                  .flatMap(created -> completeCreate(call, plan, created));
            });
  }

  private Mono<ToolData> completeCreate(ToolInvocation call, CreatePlan plan, JsonNode created) {
    String key = ToolResolver.requiredText(created, "issueKey");
    call.auditTarget().record(key);
    List<String> completed = new ArrayList<>(List.of("create"));
    List<String> remaining = new ArrayList<>();
    if (!plan.assignee().isEmpty()) remaining.add("assign");
    for (String id : plan.labels()) remaining.add("label:" + id);
    remaining.add("verify_state");
    return support
        .fresh(call, key)
        .flatMap(
            current -> {
              String id = ToolResolver.requiredText(current, "id");
              Mono<JsonNode> assign = Mono.just(current);
              if (!plan.assignee().isEmpty()) {
                if (plan.assignee().equals(current.path("assigneeId").asText())) {
                  remaining.remove("assign");
                  completed.add("assign");
                } else if (!current.path("assigneeId").asText("").isEmpty())
                  return Mono.error(WriteToolSupport.conflict(current));
                else
                  assign =
                      gateway
                          .write(
                              GatewayMutation.PATCH_ISSUE,
                              call.context(),
                              Map.of("issueId", id),
                              mapper.valueToTree(Map.of("assigneeId", plan.assignee())),
                              GatewayWriteOptions.version(current.path("version").asInt()))
                          .doOnNext(
                              value -> {
                                remaining.remove("assign");
                                completed.add("assign");
                              });
              }
              return assign
                  .flatMap(
                      state ->
                          Flux.fromIterable(plan.labels())
                              .concatMap(
                                  label -> {
                                    String step = "label:" + label;
                                    Mono<?> action =
                                        WriteToolSupport.hasLabel(state, label)
                                            ? Mono.just(state)
                                            : gateway.write(
                                                GatewayMutation.ADD_LABEL,
                                                call.context(),
                                                Map.of(
                                                    "projectId",
                                                    plan.project().id(),
                                                    "issueId",
                                                    id),
                                                mapper.valueToTree(Map.of("labelId", label)),
                                                GatewayWriteOptions.none());
                                    return action.doOnNext(
                                        ignored -> {
                                          remaining.remove(step);
                                          completed.add(step);
                                        });
                                  })
                              .then(support.fresh(call, key)))
                  .map(
                      state -> {
                        remaining.remove("verify_state");
                        completed.add("verify_state");
                        Map<String, Object> metadata =
                            new LinkedHashMap<>(plan.project().context());
                        metadata.put("issue_key", key);
                        metadata.put("issue_summary", state.path("summary").asText());
                        return new ToolData(state, metadata, WriteToolSupport.summary(state));
                      });
            })
        .onErrorMap(
            GatewayToolException.class,
            failure -> {
              Map<String, Object> details =
                  new LinkedHashMap<>(
                      Map.of(
                          "created_issue_key",
                          key,
                          "completed_steps",
                          List.copyOf(completed),
                          "remaining_steps",
                          List.copyOf(remaining),
                          "reason",
                          failure.code().toUpperCase(java.util.Locale.ROOT)));
              if (failure.details().get("current_version") instanceof Number version
                  && version.longValue() >= 1
                  && version.longValue() <= Integer.MAX_VALUE)
                details.put("current_version", version.intValue());
              if (failure.details().get("current_status") instanceof String status
                  && !status.isBlank()
                  && status.codePointCount(0, status.length()) <= 64)
                details.put("current_status", status);
              return new GatewayToolException(
                  "partial_success",
                  "Issue "
                      + key
                      + " was created, but additional steps are incomplete. Do not create a new"
                      + " issue: the same idempotency_key and arguments will complete only the missing"
                      + " steps. On an assignee conflict, use assign_issue after"
                      + " confirmation.",
                  details);
            });
  }
}
