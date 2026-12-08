package ru.taska.controller;

import java.util.*;
import org.springframework.http.*;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;
import ru.taska.domain.EndpointSecurity;
import ru.taska.filter.BearerTokenExtractor;
import ru.taska.filter.GatewayRequestExecutor;
import ru.taska.security.SignupClientAddress;
import ru.taska.service.AccountDeletionClient;
import ru.taska.service.TenantRestViews;

@RestController
public class AccountDeletionController {
  private final GatewayRequestExecutor executor;
  private final AccountDeletionClient client;
  private final BearerTokenExtractor bearer;
  private final SignupClientAddress addresses;

  public AccountDeletionController(
      GatewayRequestExecutor executor,
      AccountDeletionClient client,
      BearerTokenExtractor bearer,
      SignupClientAddress addresses) {
    this.executor = executor;
    this.client = client;
    this.bearer = bearer;
    this.addresses = addresses;
  }

  private String token(ServerWebExchange e) {
    if (e.getRequest().getHeaders().getOrEmpty(HttpHeaders.AUTHORIZATION).size() != 1)
      throw new org.springframework.web.server.ResponseStatusException(HttpStatus.UNAUTHORIZED);
    return bearer.extract(e, Objects.toString(e.getAttribute("requestId"), "account-deletion"));
  }

  @GetMapping("/api/v1/account/deletion-prerequisites")
  public Mono<ResponseEntity<Object>> prerequisites(ServerWebExchange e) {
    return executor
        .execute(
            e,
            EndpointSecurity.PUBLIC,
            c ->
                client
                    .prerequisites(token(e))
                    .map(
                        p ->
                            (Object)
                                tools.jackson.databind.json.JsonMapper.builder()
                                    .build()
                                    .readTree(p.getJson())))
        .map(v -> ResponseEntity.ok().cacheControl(CacheControl.noStore()).body(v));
  }

  @PostMapping("/api/v1/account/deletion-challenges")
  public Mono<ResponseEntity<Object>> start(ServerWebExchange e) {
    return executor
        .execute(
            e,
            EndpointSecurity.PUBLIC,
            c -> {
              String t = token(e);
              var mutation = TenantRestInput.mutation(e, false);
              return TenantRestInput.body(e, Set.of("channel"))
                  .flatMap(
                      b -> {
                        String channel = TenantRestInput.text(b, "channel", 8);
                        if (!Set.of("EMAIL", "TELEGRAM").contains(channel))
                          throw TenantRestInput.invalid("channel");
                        return client.start(t, channel, addresses.resolve(e), mutation);
                      })
                  .map(
                      v ->
                          (Object)
                              Map.of(
                                  "challengeId",
                                  v.getChallengeId(),
                                  "purpose",
                                  v.getPurpose(),
                                  "expiresAt",
                                  v.getExpiresAt(),
                                  "delivery",
                                  v.getDelivery(),
                                  "maskedDestination",
                                  v.getMaskedDestination()));
            })
        .map(v -> ResponseEntity.status(201).cacheControl(CacheControl.noStore()).body(v));
  }

  @PostMapping("/api/v1/account/deletion")
  public Mono<ResponseEntity<Object>> confirm(ServerWebExchange e) {
    return executor
        .execute(
            e,
            EndpointSecurity.PUBLIC,
            c -> {
              String t = token(e);
              var mutation = TenantRestInput.mutation(e, false);
              return TenantRestInput.body(e, Set.of("challengeId", "code", "confirmed"))
                  .flatMap(
                      b -> {
                        if (!TenantRestInput.confirmed(b))
                          throw TenantRestInput.invalid("confirmed");
                        String code = TenantRestInput.text(b, "code", 8);
                        if (!code.matches("[0-9]{8}")) throw TenantRestInput.invalid("code");
                        return client.confirm(
                            t,
                            TenantRestInput.uuid(
                                    TenantRestInput.text(b, "challengeId", 36), "challengeId")
                                .toString(),
                            code,
                            mutation);
                      })
                  .map(TenantRestViews::rest);
            })
        .map(v -> ResponseEntity.accepted().cacheControl(CacheControl.noStore()).body(v));
  }
}
