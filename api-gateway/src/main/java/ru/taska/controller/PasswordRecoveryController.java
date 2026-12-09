package ru.taska.controller;

import java.util.Map;
import java.util.Set;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;
import ru.taska.domain.EndpointSecurity;
import ru.taska.filter.GatewayRequestExecutor;
import ru.taska.security.SignupClientAddress;
import ru.taska.service.PasswordRecoveryClient;

@RestController
public class PasswordRecoveryController {
  private final GatewayRequestExecutor executor;
  private final PasswordRecoveryClient client;
  private final SignupClientAddress addresses;

  public PasswordRecoveryController(
      GatewayRequestExecutor executor,
      PasswordRecoveryClient client,
      SignupClientAddress addresses) {
    this.executor = executor;
    this.client = client;
    this.addresses = addresses;
  }

  @PostMapping("/api/v1/auth/password-recovery")
  public Mono<ResponseEntity<Object>> request(ServerWebExchange e) {
    e.getResponse().getHeaders().setCacheControl("no-store");
    return executor
        .execute(
            e,
            EndpointSecurity.PUBLIC,
            c -> {
              var mutation = TenantRestInput.mutation(e, false);
              return TenantRestInput.body(e, Set.of("email"))
                  .flatMap(
                      b ->
                          client.request(
                              TenantRestInput.text(b, "email", 320),
                              addresses.resolve(e),
                              mutation))
                  .map(
                      ack ->
                          (Object)
                              Map.of(
                                  "accepted",
                                  ack.getAccepted(),
                                  "retryAfterSeconds",
                                  ack.getRetryAfterSeconds()));
            })
        .map(body -> ResponseEntity.accepted().body(body));
  }

  @PostMapping("/api/v1/auth/password-recovery/complete")
  public Mono<ResponseEntity<Void>> complete(ServerWebExchange e) {
    e.getResponse().getHeaders().setCacheControl("no-store");
    return executor
        .execute(
            e,
            EndpointSecurity.PUBLIC,
            c -> {
              var mutation = TenantRestInput.mutation(e, false);
              return TenantRestInput.body(e, Set.of("token", "newPassword"))
                  .flatMap(
                      b ->
                          client.complete(
                              TenantRestInput.text(b, "token", 512),
                              TenantRestInput.text(b, "newPassword", 512),
                              mutation,
                              addresses.resolve(e)));
            })
        .thenReturn(ResponseEntity.noContent().build());
  }
}
