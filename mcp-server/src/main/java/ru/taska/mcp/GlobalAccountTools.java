package ru.taska.mcp;

import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;
import tools.jackson.databind.json.JsonMapper;

/** The gateway verifies the platform grant again. No tenant, role or actor comes from arguments. */
@Component
public record GlobalAccountTools(GatewayClient gateway, ToolSchemas schemas, JsonMapper mapper)
    implements ToolContributor {
  static final String SCOPE = "accounts:manage";

  @Override
  public List<ToolRegistration> tools() {
    return List.of(
        new ToolRegistration(
            schemas.definition(
                "/schemas/read-tools.json",
                "get_global_account",
                "Account role, state and version without the profile. Requires platform account"
                    + " management.",
                SCOPE,
                true,
                true),
            this::read),
        new ToolRegistration(
            schemas.definition(
                "/schemas/write-tools.json",
                "change_global_account",
                "Change a global role or block status. Obtain explicit user"
                    + " confirmation. Supply a reason, the version from get_global_account and a unique"
                    + " retry UUID.",
                SCOPE,
                false,
                true),
            this::change));
  }

  private static UUID uuid(String text) {
    try {
      UUID id = UUID.fromString(text);
      if (id.toString().equalsIgnoreCase(text)) return id;
    } catch (IllegalArgumentException ignored) {
    }
    throw ToolArguments.invalid("A valid UUID is required.");
  }

  private Mono<ToolData> read(ToolInvocation call) {
    var path = Map.of("userId", uuid(call.arguments().string("user_id")));
    return gateway
        .get(GatewayEndpoint.GLOBAL_ACCOUNT, call.context(), path, Map.of())
        .map(data -> new ToolData(data, "Account state retrieved."));
  }

  private Mono<ToolData> change(ToolInvocation call) {
    var args = call.arguments();
    var path = Map.of("userId", uuid(args.string("user_id")));
    if (!args.bool("confirmed", false) || args.string("reason").isBlank())
      throw ToolArguments.invalid("Provide confirmation and a reason.");
    long version;
    try {
      version = Long.parseLong(args.string("version"));
    } catch (NumberFormatException ex) {
      throw ToolArguments.invalid("The version from get_global_account is required.");
    }
    var body =
        mapper
            .createObjectNode()
            .put("action", args.string("action"))
            .put("reason", args.string("reason"))
            .put("confirmed", true);
    return gateway
        .write(
            GatewayMutation.CHANGE_GLOBAL_ACCOUNT,
            call.context(),
            path,
            body,
            new GatewayWriteOptions(null, uuid(args.string("idempotency_key")), version))
        .map(data -> new ToolData(data, "Account management command completed."));
  }
}
