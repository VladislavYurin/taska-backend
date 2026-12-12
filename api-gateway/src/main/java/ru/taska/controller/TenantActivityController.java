package ru.taska.controller;

import java.util.*;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;
import ru.taska.api.auth.profile.v1.UserDetails;
import ru.taska.api.b2b.v1.*;
import ru.taska.domain.*;
import ru.taska.filter.GatewayRequestExecutor;
import ru.taska.service.TenantManagementClient;
import ru.taska.transport.grpc.GrpcUserProfileServiceClient;

@RestController
public class TenantActivityController {
  private final GatewayRequestExecutor executor;
  private final TenantManagementClient activity;
  private final GrpcUserProfileServiceClient profiles;

  public TenantActivityController(
      GatewayRequestExecutor executor,
      TenantManagementClient activity,
      GrpcUserProfileServiceClient profiles) {
    this.executor = executor;
    this.activity = activity;
    this.profiles = profiles;
  }

  @GetMapping("/api/v1/tenants/{tenantId}/activity")
  public Mono<ResponseEntity<Map<String, Object>>> list(
      @PathVariable String tenantId, ServerWebExchange exchange) {
    exchange.getResponse().getHeaders().setCacheControl("private, no-store");
    return executor.execute(
        exchange,
        EndpointSecurity.JWT_SESSION_REQUIRED,
        c -> {
          var tenant = TenantRestInput.uuid(tenantId, "tenantId");
          var params = exchange.getRequest().getQueryParams();
          for (var entry : params.entrySet()) {
            String key = entry.getKey();
            if (!Set.of("cursor", "limit", "actorUserId", "kind").contains(key))
              throw TenantRestInput.invalid("query");
            if ((!key.equals("kind") && entry.getValue().size() != 1)
                || entry.getValue().stream().anyMatch(Objects::isNull))
              throw TenantRestInput.invalid(key);
          }
          var limit = params.getFirst("limit");
          if (limit != null && !limit.matches("[1-9][0-9]{0,2}"))
            throw TenantRestInput.invalid("limit");
          var page =
              TenantRestInput.page(
                  params.getFirst("cursor"), limit == null ? 50 : Integer.parseInt(limit));
          UUID actor =
              params.containsKey("actorUserId")
                  ? TenantRestInput.uuid(params.getFirst("actorUserId"), "actorUserId")
                  : null;
          var kinds = params.getOrDefault("kind", List.of());
          if (kinds.size() > 16
              || kinds.stream().anyMatch(k -> k == null || !k.matches("[A-Z_]{1,48}")))
            throw TenantRestInput.invalid("kind");
          return activity
              .activity(tenant, page, actor, kinds, c)
              .flatMap(records -> enrich(tenant, c, records))
              .map(ResponseEntity::ok);
        });
  }

  private Mono<Map<String, Object>> enrich(
      UUID tenant, GatewayContext context, TenantActivityPage records) {
    if (records.getItemsList().stream().anyMatch(i -> !tenant.toString().equals(i.getTenantId())))
      return Mono.error(io.grpc.Status.PERMISSION_DENIED.asRuntimeException());
    var active = Set.copyOf(records.getActiveUserIdsList());
    var ids = new LinkedHashSet<UUID>();
    for (var item : records.getItemsList()) {
      if (active.contains(item.getActorUserId())) ids.add(UUID.fromString(item.getActorUserId()));
      if (item.getTargetType().equals("MEMBER") && active.contains(item.getTargetId()))
        ids.add(UUID.fromString(item.getTargetId()));
    }
    if (ids.isEmpty()) return Mono.just(view(records, Map.of()));
    // The directory verifies membership again and can refuse a concurrent departure. In that case
    // return only the immutable identifiers. Never request or disclose a non-member's new contact.
    return profiles
        .getUserDetailsByIds(List.copyOf(ids), context)
        .map(
            response -> {
              var directory = new HashMap<String, UserDetails>();
              for (var user : response.getUserDetailsList())
                if (active.contains(user.getUserId())) directory.put(user.getUserId(), user);
              return view(records, directory);
            })
        .onErrorResume(
            io.grpc.StatusRuntimeException.class,
            error ->
                error.getStatus().getCode() == io.grpc.Status.Code.NOT_FOUND
                    ? Mono.just(view(records, Map.of()))
                    : Mono.error(error));
  }

  private static void contact(Map<String, Object> fields, UserDetails user) {
    if (user == null) return;
    if (!user.getDisplayName().isBlank()) fields.put("displayName", user.getDisplayName());
    if (!user.getEmail().isBlank()) fields.put("email", user.getEmail());
  }

  static Map<String, Object> view(TenantActivityPage page, Map<String, UserDetails> directory) {
    var result = new LinkedHashMap<String, Object>();
    var items = new ArrayList<Map<String, Object>>();
    for (var row : page.getItemsList()) {
      var actor = new LinkedHashMap<String, Object>();
      actor.put("userId", row.getActorUserId());
      actor.put("platformAdmin", row.getPlatformAdmin());
      contact(actor, directory.get(row.getActorUserId()));
      var target = new LinkedHashMap<String, Object>();
      target.put("type", row.getTargetType());
      target.put("id", row.getTargetId());
      if ("MEMBER".equals(row.getTargetType())) contact(target, directory.get(row.getTargetId()));
      items.add(
          Map.of(
              "id",
              row.getId(),
              "tenantId",
              row.getTenantId(),
              "createdAt",
              row.getCreatedAt(),
              "kind",
              row.getKind(),
              "outcome",
              "SUCCEEDED",
              "actor",
              actor,
              "target",
              target));
    }
    result.put("items", items);
    if (page.hasNextCursor()) result.put("nextCursor", page.getNextCursor());
    return result;
  }
}
