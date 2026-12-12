package ru.taska.controller;

import java.util.Set;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;
import ru.taska.domain.EndpointSecurity;
import ru.taska.filter.GatewayRequestExecutor;
import ru.taska.service.TenantInvitationAccessClient;
import ru.taska.service.TenantRestViews;

@RestController
public class TenantInvitationAccessController {
  private static final Set<String> TOKEN = Set.of("token");
  private static final Set<String> REGISTRATION = Set.of("displayName", "password", "termsAccepted");
  private final GatewayRequestExecutor executor;
  private final TenantInvitationAccessClient client;

  public TenantInvitationAccessController(
      GatewayRequestExecutor executor, TenantInvitationAccessClient client) {
    this.executor = executor;
    this.client = client;
  }

  @PostMapping(path = "/api/v1/tenant-invitations/preview", consumes = MediaType.APPLICATION_JSON_VALUE)
  public Mono<Object> preview(ServerWebExchange exchange) {
    exchange.getResponse().getHeaders().setCacheControl("private, no-store");
    return executor.execute(exchange, EndpointSecurity.PUBLIC, context -> {
      TenantRestInput.mutation(exchange, false);
      return TenantRestInput.body(exchange, TOKEN)
          .flatMap(body -> client.preview(TenantRestInput.text(body, "token", 512)));
    }).map(TenantRestViews::rest);
  }

  @PostMapping(path = "/api/v1/tenant-invitations/accept", consumes = MediaType.APPLICATION_JSON_VALUE)
  public Mono<Object> accept(ServerWebExchange exchange) {
    exchange.getResponse().getHeaders().setCacheControl("private, no-store");
    boolean signedIn = exchange.getRequest().getHeaders().containsHeader(HttpHeaders.AUTHORIZATION);
    return executor.execute(exchange, signedIn ? EndpointSecurity.JWT_SESSION_REQUIRED : EndpointSecurity.PUBLIC,
        context -> {
          String operation = TenantRestInput.mutation(exchange, false).getIdempotencyKey();
          return TenantRestInput.body(exchange, TOKEN, signedIn ? Set.of() : REGISTRATION)
              .flatMap(body -> {
                String token = TenantRestInput.text(body, "token", 512);
                if (signedIn || body.size() == 1) return client.accept(token, operation, context);
                if (!body.has("termsAccepted") || !body.get("termsAccepted").isBoolean()
                    || !body.get("termsAccepted").asBoolean()) {
                  return Mono.error(TenantRestInput.invalid("termsAccepted"));
                }
                String name = TenantRestInput.text(body, "displayName", 256);
                String password = TenantRestInput.text(body, "password", 128);
                if (password.codePointCount(0, password.length()) < 12)
                  return Mono.error(new ru.taska.exception.DomainException(
                      ru.taska.exception.DomainStatus.INVALID_ARGUMENT, "Invalid password length",
                      java.util.Map.of("code", "VALIDATION_FAILED", "field", "password",
                          "reason", "PASSWORD_LENGTH", "violation", "FORMAT")));
                return client.register(token, operation, name, password);
              });
        }).map(TenantRestViews::rest);
  }
}
