package ru.taska.controller;

import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.BillingAddress;
import ru.taska.api.b2b.v1.BuyerDetails;
import ru.taska.api.b2b.v1.MutationOptions;
import ru.taska.api.b2b.v1.PageRequest;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import tools.jackson.core.StreamReadFeature;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** Bounded strict JSON and unchanged mutation receipts at the public REST boundary. */
final class TenantRestInput {
  private static final JsonMapper JSON =
      JsonMapper.builder()
          .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
          .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
          .build();

  static Mono<JsonNode> body(ServerWebExchange exchange, Set<String> fields) {
    return body(exchange, fields, Set.of());
  }

  static Mono<JsonNode> body(ServerWebExchange exchange, Set<String> fields, Set<String> optional) {
    var requiredInOrder = fields.stream().sorted().toList();
    return DataBufferUtils.join(exchange.getRequest().getBody(), 16 * 1024)
        .onErrorMap(
            org.springframework.core.io.buffer.DataBufferLimitException.class,
            e -> new ResponseStatusException(HttpStatus.PAYLOAD_TOO_LARGE))
        .map(
            buffer -> {
              byte[] bytes = new byte[buffer.readableByteCount()];
              try {
                buffer.read(bytes);
              } finally {
                DataBufferUtils.release(buffer);
              }
              final JsonNode value;
              try {
                value = JSON.readTree(bytes);
              } catch (RuntimeException error) {
                throw invalid("body");
              }
              if (value == null) throw invalid("body", "REQUIRED");
              if (!value.isObject() || value.size() > fields.size() + optional.size())
                throw invalid("body");
              for (String field : value.propertyNames())
                if (!fields.contains(field) && !optional.contains(field)) throw invalid(field);
              for (String field : requiredInOrder) if (!value.has(field)) throw invalid(field, "REQUIRED");
              return value;
            })
        .switchIfEmpty(Mono.error(invalid("body", "REQUIRED")));
  }

  static String text(JsonNode body, String field, int maximum) {
    var value = body.get(field);
    if (value == null || value.isNull() || value.isTextual() && value.asString().isBlank())
      throw invalid(field, "REQUIRED");
    if (!value.isTextual() || value.asString().length() > maximum) throw invalid(field);
    return value.asString();
  }

  private static JsonNode object(JsonNode parent, String key, Set<String> allowed) {
    JsonNode node = parent.get(key);
    if (node == null || !node.isObject() || !allowed.containsAll(node.propertyNames()))
      throw invalid(key);
    return node;
  }

  static BuyerDetails buyer(JsonNode body) {
    var b = object(body, "buyer", Set.of("kind", "name", "email", "address", "taxId"));
    var a = object(b, "address", Set.of("country", "postalCode", "city", "line1", "line2"));
    var address = BillingAddress.newBuilder().setCountry(text(a,"country",2))
        .setPostalCode(text(a,"postalCode",32)).setCity(text(a,"city",120))
        .setLine1(text(a,"line1",200));
    if (a.has("line2")) address.setLine2(text(a,"line2",200));
    var kind = switch (text(b, "kind", 16)) {
      case "BUSINESS" -> BuyerDetails.KindValue.KIND_BUSINESS;
      case "CONSUMER" -> BuyerDetails.KindValue.KIND_CONSUMER;
      default -> throw invalid("kind");
    };
    var buyer = BuyerDetails.newBuilder().setKind(kind).setName(text(b,"name",200))
        .setEmail(text(b,"email",254)).setAddress(address);
    if (b.has("taxId")) buyer.setTaxId(text(b,"taxId",80));
    return buyer.build();
  }

  static PageRequest page(String cursor, int limit) {
    if (limit < 1 || limit > 100) throw invalid("limit");
    var page = PageRequest.newBuilder().setLimit(limit);
    if (cursor != null) {
      if (cursor.isEmpty() || cursor.length() > 2048) throw invalid("cursor");
      page.setCursor(cursor);
    }
    return page.build();
  }

  static boolean confirmed(JsonNode body) {
    if (!body.has("confirmed") || !body.get("confirmed").isBoolean()) throw invalid("confirmed");
    return body.get("confirmed").asBoolean();
  }

  static UUID uuid(String raw, String field) {
    if (raw == null || raw.isBlank()) throw invalid(field, "REQUIRED");
    try {
      var id = UUID.fromString(raw);
      if (!id.toString().equals(raw)) throw invalid(field);
      return id;
    } catch (IllegalArgumentException error) {
      throw invalid(field);
    }
  }

  /** Выход допускает отсутствие версии, но переданный If-Match нельзя игнорировать. */
  static MutationOptions membershipLeaveMutation(ServerWebExchange exchange) {
    var result = mutation(exchange,
        !exchange.getRequest().getHeaders().getOrEmpty("If-Match").isEmpty());
    if (result.hasExpectedVersion() && "0".equals(result.getExpectedVersion()))
      throw invalid("If-Match");
    return result;
  }

  static MutationOptions mutation(ServerWebExchange exchange, boolean version) {
    var keys = exchange.getRequest().getHeaders().getOrEmpty("Idempotency-Key");
    if (keys.isEmpty()) throw invalid("Idempotency-Key", "REQUIRED");
    if (keys.size() != 1) throw invalid("Idempotency-Key");
    var result =
        MutationOptions.newBuilder()
            .setIdempotencyKey(uuid(keys.getFirst(), "Idempotency-Key").toString());
    if (version) {
      var versions = exchange.getRequest().getHeaders().getOrEmpty("If-Match");
      if (versions.isEmpty())
        throw new DomainException(
            DomainStatus.FAILED_PRECONDITION,
            "VERSION_CONFLICT",
            Map.of("code", "VERSION_CONFLICT"));
      if (versions.size() != 1 || !versions.getFirst().matches("\"(?:0|[1-9][0-9]{0,18})\""))
        throw invalid("If-Match");
      String raw = versions.getFirst().substring(1, versions.getFirst().length() - 1);
      try {
        Long.parseLong(raw);
      } catch (NumberFormatException e) {
        throw invalid("If-Match");
      }
      result.setExpectedVersion(raw);
    }
    return result.build();
  }

  static DomainException invalid(String field) {
    return invalid(field, "FORMAT");
  }

  static DomainException invalid(String field, String violation) {
    return new DomainException(
        DomainStatus.INVALID_ARGUMENT,
        "VALIDATION_FAILED",
        Map.of("code", "VALIDATION_FAILED", "field", field, "violation", violation));
  }
}
