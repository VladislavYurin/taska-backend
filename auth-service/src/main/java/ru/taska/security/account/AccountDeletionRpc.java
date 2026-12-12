package ru.taska.security.account;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.grpc.server.service.GrpcService;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.security.tenant.*;

@GrpcService
@ConditionalOnProperty(name = "taska.b2b.sessions.enabled", havingValue = "true")
public class AccountDeletionRpc
    extends ReactorAccountDeletionServiceGrpc.AccountDeletionServiceImplBase {
  private final AccountDeletionStore store;
  private final AccountDeletionOutbox outbox;

  public AccountDeletionRpc(AccountDeletionStore store, AccountDeletionOutbox outbox) {
    this.store = store;
    this.outbox = outbox;
  }

  private <T> Mono<T> safe(Mono<T> m) {
    return RpcContextBridge.inbound(m)
        .onErrorMap(
            java.util.concurrent.TimeoutException.class,
            e ->
                io.grpc.Status.DEADLINE_EXCEEDED
                    .withDescription("Account deletion outcome unknown")
                    .asRuntimeException(
                        mapper.GrpcErrorDetails.encode(
                            java.util.Map.of(
                                "code", "DEPENDENCY_UNAVAILABLE", "outcome", "UNKNOWN"))))
        .onErrorMap(
            e -> io.grpc.Status.fromThrowable(e).getCode() == io.grpc.Status.Code.UNIMPLEMENTED,
            e ->
                io.grpc.Status.UNAVAILABLE
                    .withDescription("Account deletion unavailable")
                    .asRuntimeException(
                        mapper.GrpcErrorDetails.encode(
                            java.util.Map.of(
                                "code", "DEPENDENCY_UNAVAILABLE", "outcome", "UNKNOWN"))))
        .onErrorMap(
            ru.taska.exception.DomainException.class,
            mapper.GrpcExceptionMapper::toStatusRuntimeException)
        .onErrorMap(mapper.GrpcExceptionMapper::toGrpcStatus);
  }

  private static void mutation(MutationOptions q) {
    if (q.hasExpectedVersion() || !q.getUnknownFields().asMap().isEmpty())
      throw AccountDeletionStore.error("VALIDATION_FAILED");
  }

  public Mono<AccountDeletionPrerequisites> prerequisites(Mono<AccountDeletionReadRequest> input) {
    return safe(
        input.flatMap(
            q ->
                AccountSecurityAuthority.require(
                        "api-gateway", "getAccountDeletionPrerequisites", "account-security:read")
                    .then(Mono.defer(() -> store.prerequisites(q.getBearer())))));
  }

  public Mono<AccountDeletionChallenge> start(Mono<AccountDeletionStartRequest> input) {
    return safe(
        input.flatMap(
            q ->
                AccountSecurityAuthority.require(
                        "api-gateway", "createAccountDeletionChallenge", "account-security:write")
                    .then(
                        Mono.defer(
                            () -> {
                              mutation(q.getMutation());
                              return store.start(
                                  q.getBearer(),
                                  q.getChannel(),
                                  q.getClientAddress(),
                                  AccountDeletionStore.uuid(q.getMutation().getIdempotencyKey()));
                            }))));
  }

  public Mono<Operation> confirm(Mono<AccountDeletionConfirmRequest> input) {
    return safe(
        input.flatMap(
            q ->
                AccountSecurityAuthority.require(
                        "api-gateway", "deleteAccount", "account-security:write")
                    .then(
                        Mono.defer(
                            () -> {
                              mutation(q.getMutation());
                              return store.confirm(
                                  q.getBearer(),
                                  AccountDeletionStore.uuid(q.getChallengeId()),
                                  q.getCode(),
                                  q.getConfirmed(),
                                  AccountDeletionStore.uuid(q.getMutation().getIdempotencyKey()));
                            }))));
  }

  public Mono<com.google.protobuf.Empty> runOutbox(Mono<AccountDeletionReadRequest> input) {
    return safe(
        input
            .flatMap(
                q ->
                    AccountSecurityAuthority.require(
                            "auth-service", "runAccountDeletionOutbox", "account-security:dispatch")
                        .then(store.recoverPending())
                        .then(store.cleanup())
                        .then(outbox.run())
                        .then(store.cleanupAccounts()))
            .thenReturn(com.google.protobuf.Empty.getDefaultInstance()));
  }
}
