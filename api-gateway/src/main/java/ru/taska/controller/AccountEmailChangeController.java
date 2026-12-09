package ru.taska.controller;

import java.util.*;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.EmailChangeChallenge;
import ru.taska.domain.EndpointSecurity;
import ru.taska.filter.GatewayRequestExecutor;
import ru.taska.security.SignupClientAddress;
import ru.taska.service.TenantManagementClient;

@RestController
public class AccountEmailChangeController {
  private final GatewayRequestExecutor executor;
  private final TenantManagementClient client;
  private final SignupClientAddress addresses;

  public AccountEmailChangeController(
      GatewayRequestExecutor executor,
      TenantManagementClient client,
      SignupClientAddress addresses) {
    this.executor = executor;
    this.client = client;
    this.addresses = addresses;
  }

  static Map<String, Object> view(EmailChangeChallenge c) {
    return Map.of(
        "challengeId",
        c.getChallengeId(),
        "purpose",
        c.getPurpose(),
        "expiresAt",
        c.getExpiresAt(),
        "delivery",
        c.getDelivery(),
        "maskedDestination",
        c.getMaskedDestination(),
        "retryAfterSeconds",
        c.getRetryAfterSeconds(),
        "resendsRemaining",
        c.getResendsRemaining());
  }

  @PostMapping("/api/v1/account/email-changes")
  public Mono<ResponseEntity<Object>> start(ServerWebExchange e) {
    return executor
        .execute(
            e,
            EndpointSecurity.JWT_SESSION_REQUIRED,
            c -> {
              var mutation = TenantRestInput.mutation(e, false);
              return TenantRestInput.body(e, Set.of("newEmail"), Set.of("currentPassword"))
                  .flatMap(
                      b ->
                          client.startEmailChange(
                              TenantRestInput.text(b, "newEmail", 320),
                              b.has("currentPassword")
                                  ? TenantRestInput.text(b, "currentPassword", 512)
                                  : "",
                              addresses.resolve(e),
                              mutation,
                              c))
                  .map(v -> (Object) view(v));
            })
        .map(v -> ResponseEntity.status(201).body(v));
  }

  @PostMapping("/api/v1/account/email-changes/confirm")
  public Mono<ResponseEntity<Void>> confirm(ServerWebExchange e) {
    return executor
        .execute(
            e,
            EndpointSecurity.JWT_SESSION_REQUIRED,
            c -> {
              var mutation = TenantRestInput.mutation(e, false);
              return TenantRestInput.body(e, Set.of("challengeId", "code"))
                  .flatMap(
                      b -> {
                        String code = TenantRestInput.text(b, "code", 8);
                        if (!code.matches("[0-9]{8}")) throw TenantRestInput.invalid("code");
                        return client.confirmEmailChange(
                            TenantRestInput.uuid(
                                    TenantRestInput.text(b, "challengeId", 36), "challengeId")
                                .toString(),
                            code,
                            mutation,
                            c);
                      });
            })
        .thenReturn(ResponseEntity.noContent().build());
  }

  @PostMapping("/api/v1/account/email-changes/{challengeId}/resend")
  public Mono<ResponseEntity<Object>> resend(
      @PathVariable String challengeId, ServerWebExchange e) {
    return executor
        .execute(
            e,
            EndpointSecurity.JWT_SESSION_REQUIRED,
            c -> {
              String id = TenantRestInput.uuid(challengeId, "challengeId").toString();
              var mutation = TenantRestInput.mutation(e, false);
              // This command has no public body.
              return org.springframework.core.io.buffer.DataBufferUtils.join(
                      e.getRequest().getBody(), 16 * 1024)
                  .onErrorMap(
                      org.springframework.core.io.buffer.DataBufferLimitException.class,
                      error -> TenantRestInput.invalid("body"))
                  .flatMap(
                      b -> {
                        org.springframework.core.io.buffer.DataBufferUtils.release(b);
                        return Mono.<EmailChangeChallenge>error(TenantRestInput.invalid("body"));
                      })
                  .switchIfEmpty(Mono.defer(() -> client.resendEmailChange(id, mutation, c)))
                  .map(v -> (Object) view(v));
            })
        .map(v -> ResponseEntity.status(201).body(v));
  }
}
