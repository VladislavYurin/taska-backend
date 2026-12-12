package ru.taska.controller;

import io.grpc.Status;
import java.util.*;
import lombok.RequiredArgsConstructor;
import mapper.GrpcErrorDetails;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;
import ru.taska.api.GlobalAccountsApi;
import ru.taska.api.b2b.v1.AdminAccount;
import ru.taska.api.b2b.v1.AdminAccountRequest;
import ru.taska.api.b2b.v1.AdminDeleteAccountRequest;
import ru.taska.api.b2b.v1.MutationOptions;
import ru.taska.domain.EndpointSecurity;
import ru.taska.domain.dto.AdminAccountDto;
import ru.taska.domain.dto.AdminAccountRequestDto;
import ru.taska.domain.dto.AdminDeleteAccountRequestDto;
import ru.taska.domain.dto.OperationDto;
import ru.taska.filter.GatewayRequestExecutor;
import ru.taska.service.TenantManagementClient;

@RestController
@RequiredArgsConstructor
public class GlobalAccountController implements GlobalAccountsApi {
  private final GatewayRequestExecutor executor;
  private final TenantManagementClient client;

  private static RuntimeException invalid() {
    return Status.INVALID_ARGUMENT
        .withDescription("Invalid account command")
        .asRuntimeException(GrpcErrorDetails.encode(Map.of("code", "VALIDATION_FAILED")));
  }

  private static AdminAccountDto view(UUID target, AdminAccount value) {
    try {
      if (!target.toString().equals(value.getUserId())
          || !value.getVersion().matches("[1-9][0-9]{0,18}")
          || Long.parseLong(value.getVersion()) < 1) throw new IllegalArgumentException();
      return new AdminAccountDto()
          .userId(target)
          .state(AdminAccountDto.StateEnum.valueOf(value.getState().name().substring(6)))
          .role(AdminAccountDto.RoleEnum.valueOf(value.getRole().name().substring(5)))
          .version(value.getVersion());
    } catch (IllegalArgumentException ex) {
      throw Status.UNAVAILABLE.withDescription("Invalid account response").asRuntimeException();
    }
  }

  @Override
  public Mono<ResponseEntity<AdminAccountDto>> getGlobalAccount(
      UUID userId, ServerWebExchange exchange) {
    exchange.getResponse().getHeaders().setCacheControl("private, no-store");
    return executor
        .execute(
            exchange,
            EndpointSecurity.PROTECTED,
            c -> client.getGlobalAccount(userId, c).map(v -> view(userId, v)))
        .map(ResponseEntity::ok);
  }

  @Override
  public Mono<ResponseEntity<AdminAccountDto>> changeGlobalAccount(
      UUID userId,
      String idempotencyKey,
      String ifMatch,
      Mono<AdminAccountRequestDto> payload,
      ServerWebExchange exchange) {
    exchange.getResponse().getHeaders().setCacheControl("private, no-store");
    return executor
        .execute(
            exchange,
            EndpointSecurity.PROTECTED,
            c -> {
              var options = options(exchange, idempotencyKey, ifMatch);
              return payload
                  .switchIfEmpty(Mono.error(invalid()))
                  .flatMap(
                      p -> {
                        if (p.getAction() == null
                            || !Boolean.TRUE.equals(p.getConfirmed())
                            || p.getReason() == null
                            || p.getReason().isBlank()) throw invalid();
                        var body =
                            AdminAccountRequest.newBuilder()
                                .setAction(
                                    AdminAccountRequest.ActionValue.valueOf(
                                        "ACTION_" + p.getAction().name()))
                                .setConfirmed(true)
                                .setReason(p.getReason())
                                .build();
                        return client
                            .changeGlobalAccount(userId, body, options, c)
                            .map(v -> view(userId, v));
                      });
            })
        .map(ResponseEntity::ok);
  }

  private static MutationOptions options(
      ServerWebExchange exchange, String idempotencyKey, String ifMatch) {
    var headers = exchange.getRequest().getHeaders();
    if (headers.getOrEmpty("Idempotency-Key").size() != 1
        || headers.getOrEmpty("If-Match").size() != 1
        || !ifMatch.matches("\"[1-9][0-9]{0,18}\"")) throw invalid();
    String version = ifMatch.substring(1, ifMatch.length() - 1);
    try {
      if (!UUID.fromString(idempotencyKey).toString().equals(idempotencyKey)
          || Long.parseLong(version) < 1) throw invalid();
    } catch (IllegalArgumentException ex) {
      throw invalid();
    }
    return MutationOptions.newBuilder()
        .setIdempotencyKey(idempotencyKey)
        .setExpectedVersion(version)
        .build();
  }

  @Override
  public Mono<ResponseEntity<OperationDto>> adminDeleteAccount(
      UUID userId,
      String idempotencyKey,
      String ifMatch,
      Mono<AdminDeleteAccountRequestDto> payload,
      ServerWebExchange exchange) {
    exchange.getResponse().getHeaders().setCacheControl("private, no-store");
    return executor
        .execute(
            exchange,
            EndpointSecurity.PROTECTED,
            c -> {
              var options = options(exchange, idempotencyKey, ifMatch);
              return payload
                  .switchIfEmpty(Mono.error(invalid()))
                  .flatMap(
                      p -> {
                        if (!Boolean.TRUE.equals(p.getConfirmed())
                            || p.getReason() == null
                            || p.getReason().isBlank()
                            || !options.getExpectedVersion().equals(p.getExpectedAccountVersion()))
                          throw invalid();
                        var body =
                            AdminDeleteAccountRequest.newBuilder()
                                .setReason(p.getReason())
                                .setConfirmed(true)
                                .setExpectedAccountVersion(p.getExpectedAccountVersion())
                                .build();
                        return client.adminDeleteAccount(userId, body, options, c);
                      })
                  .map(
                      op ->
                          new OperationDto(
                              UUID.fromString(op.getId()),
                              op.getType(),
                              OperationDto.StateEnum.valueOf(op.getState().name().substring(6)),
                              java.time.OffsetDateTime.parse(op.getCreatedAt()),
                              java.time.OffsetDateTime.parse(op.getUpdatedAt())));
            })
        .map(dto -> ResponseEntity.accepted().body(dto));
  }
}
