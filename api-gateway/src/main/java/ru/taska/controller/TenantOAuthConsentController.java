package ru.taska.controller;

import java.util.Map;
import java.util.Set;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;
import ru.taska.domain.EndpointSecurity;
import ru.taska.filter.GatewayRequestExecutor;
import ru.taska.service.TenantOAuthConsentClient;

@RestController
public class TenantOAuthConsentController {
  private final GatewayRequestExecutor executor;
  private final TenantOAuthConsentClient client;

  public TenantOAuthConsentController(
      GatewayRequestExecutor executor, TenantOAuthConsentClient client) {
    this.executor = executor;
    this.client = client;
  }

  @PostMapping("/api/v1/auth/tenant-oauth-consents")
  public Mono<ResponseEntity<Map<String, Object>>> approve(ServerWebExchange exchange) {
    exchange.getResponse().getHeaders().setCacheControl("private, no-store");
    return executor
        .execute(
            exchange,
            EndpointSecurity.JWT_SESSION_REQUIRED,
            context -> {
              var mutation = TenantRestInput.mutation(exchange, false);
              return TenantRestInput.body(exchange, Set.of("tenantId", "authorizationRequestId"))
                  .flatMap(
                      body -> {
                        String state = TenantRestInput.text(body, "authorizationRequestId", 256);
                        if (!state.matches("[A-Za-z0-9_.~=-]{1,256}"))
                          throw TenantRestInput.invalid("authorizationRequestId");
                        var tenant =
                            TenantRestInput.uuid(
                                TenantRestInput.text(body, "tenantId", 36), "tenantId");
                        return client.approve(tenant, state, mutation, context);
                      });
            })
        .map(result -> ResponseEntity.status(201).body(result));
  }
}
