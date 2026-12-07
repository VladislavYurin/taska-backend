package ru.taska.transport.grpc;

import com.google.protobuf.Message;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.server.ServerWebExchange;

/** Вложенный путь и условия изменения входят в подписанное protobuf-тело запроса. */
public record IssueSubresourceScope(String projectId, Integer version, String key) {
  public static IssueSubresourceScope from(
      UUID project, ServerWebExchange exchange, String requestId, boolean requireStableKey) {
    String match = exchange.getRequest().getHeaders().getFirst("If-Match");
    Integer version = null;
    if (match != null) {
      try {
        if (match.matches("\"[1-9][0-9]*\"")) match = match.substring(1, match.length() - 1);
        if (!match.matches("[1-9][0-9]*")) throw new NumberFormatException();
        version = Integer.valueOf(match);
      } catch (NumberFormatException e) {
        throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "INVALID_VERSION");
      }
    }
    String key = exchange.getRequest().getHeaders().getFirst("Idempotency-Key");
    if (requireStableKey && key == null
        && !org.springframework.http.HttpMethod.GET.equals(exchange.getRequest().getMethod()))
      throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "IDEMPOTENCY_KEY_REQUIRED");
    if (key == null) key = requestId;
    if (key == null || key.isBlank() || key.length() > 200)
      throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "INVALID_IDEMPOTENCY_KEY");
    return new IssueSubresourceScope(project.toString(), version, key);
  }

  /**
   * Общие поля нескольких protobuf-тел задаются по дескриптору без изменения их остальных полей.
   */
  @SuppressWarnings("unchecked")
  public <T extends Message> T bind(T request) {
    var result = request.toBuilder();
    var bodyField = request.getDescriptorForType().findFieldByName("body");
    var body = ((Message) request.getField(bodyField)).toBuilder();
    body.setField(body.getDescriptorForType().findFieldByName("project_id"), projectId);
    var expected = body.getDescriptorForType().findFieldByName("expected_version");
    if (expected != null && version != null) body.setField(expected, version);
    var idempotency = body.getDescriptorForType().findFieldByName("idempotency_key");
    if (idempotency != null) body.setField(idempotency, key);
    result.setField(bodyField, body.build());
    return (T) result.build();
  }
}
