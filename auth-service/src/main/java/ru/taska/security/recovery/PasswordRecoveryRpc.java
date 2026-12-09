package ru.taska.security.recovery;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.grpc.server.service.GrpcService;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.security.tenant.RpcContextBridge;

@GrpcService
@ConditionalOnProperty(name = "taska.b2b.sessions.enabled", havingValue = "true")
public class PasswordRecoveryRpc
    extends ReactorPasswordRecoveryServiceGrpc.PasswordRecoveryServiceImplBase {
  private final PasswordRecoveryStore store;
  private final RecoveryOutbox outbox;

  public PasswordRecoveryRpc(PasswordRecoveryStore store, RecoveryOutbox outbox) {
    this.store = store;
    this.outbox = outbox;
  }

  @Override
  public Mono<PasswordRecoveryAcknowledgement> requestPasswordRecovery(
      Mono<RequestPasswordRecoveryRpcRequest> input) {
    return RecoveryAuthority.errors(
        RpcContextBridge.inbound(
            input.flatMap(
                q ->
                    RecoveryAuthority.service(
                            "api-gateway",
                            "ACCOUNT_RECOVERY",
                            "requestPasswordRecovery",
                            "recovery:request")
                        .then(
                            Mono.defer(
                                () ->
                                    store.request(
                                        q.getEmail(),
                                        q.getClientAddress(),
                                        RecoveryAuthority.key(
                                            q.getMutation().getIdempotencyKey()))))
                        .thenReturn(
                            PasswordRecoveryAcknowledgement.newBuilder()
                                .setAccepted(true)
                                .setRetryAfterSeconds(60)
                                .build()))));
  }

  @Override
  public Mono<com.google.protobuf.Empty> completePasswordRecovery(
      Mono<CompletePasswordRecoveryRpcRequest> input) {
    return RecoveryAuthority.errors(
        RpcContextBridge.inbound(
            input.flatMap(
                q ->
                    RecoveryAuthority.service(
                            "api-gateway",
                            "ACCOUNT_RECOVERY",
                            "completePasswordRecovery",
                            "recovery:complete")
                        .then(
                            Mono.defer(
                                () ->
                                    store.complete(
                                        q.getToken(),
                                        q.getNewPassword(),
                                        RecoveryAuthority.key(q.getMutation().getIdempotencyKey()),
                                        q.getClientAddress())))
                        .thenReturn(com.google.protobuf.Empty.getDefaultInstance()))));
  }

  @Override
  public Mono<MyPasswordState> getMyPasswordState(Mono<MyPasswordStateRequest> input) {
    return RecoveryAuthority.errors(
        RpcContextBridge.inbound(
            input.flatMap(
                q ->
                    RecoveryAuthority.own()
                        .flatMap(c -> store.passwordSet(java.util.UUID.fromString(c.actorId())))
                        .map(set -> MyPasswordState.newBuilder().setPasswordSet(set).build()))));
  }

  @Override
  public Mono<PasswordRecoveryOutboxResult> runOutbox(
      Mono<RunPasswordRecoveryOutboxRequest> input) {
    return RecoveryAuthority.errors(
        RpcContextBridge.inbound(
            input.flatMap(
                q ->
                    RecoveryAuthority.service(
                            "auth-service",
                            "ACCOUNT_RECOVERY",
                            "runPasswordRecoveryOutbox",
                            "recovery:dispatch")
                        .then(outbox.run())
                        .map(
                            n ->
                                PasswordRecoveryOutboxResult.newBuilder()
                                    .setDispatched(n)
                                    .build()))));
  }
}
