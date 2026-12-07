package ru.taska.security.recovery;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.grpc.server.service.GrpcService;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.security.tenant.RpcContextBridge;

@GrpcService
@ConditionalOnProperty(name = "taska.b2b.sessions.enabled", havingValue = "true")
public class RecoveryPrivateSourceRpc
    extends ReactorPrivateDeliverySourceServiceGrpc.PrivateDeliverySourceServiceImplBase {
  private final PasswordRecoveryStore store;

  public RecoveryPrivateSourceRpc(PasswordRecoveryStore store) {
    this.store = store;
  }

  @Override
  public Mono<PreparedPrivateDelivery> prepare(Mono<PreparePrivateDeliveryRequest> input) {
    return RecoveryAuthority.errors(
        RpcContextBridge.inbound(
            input.flatMap(
                q ->
                    RecoveryAuthority.service(
                            "notification-service",
                            "NOTIFICATION_DELIVERY",
                            "preparePrivateNotificationDelivery",
                            "notifications:prepare")
                        .then(Mono.defer(() -> store.prepare(q))))));
  }
}
