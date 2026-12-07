package ru.taska.notificationstorage;

import mapper.GrpcExceptionMapper;
import org.springframework.context.annotation.Profile;
import org.springframework.grpc.server.service.GrpcService;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.security.tenant.RpcContextBridge;

@GrpcService
@Profile("tenant-storage")
public class NotificationIngressRpc
    extends ReactorNotificationIngressServiceGrpc.NotificationIngressServiceImplBase {
  private final NativeNotificationEvents events;

  public NotificationIngressRpc(NativeNotificationEvents events) {
    this.events = events;
  }

  @Override
  public Mono<NotificationAdmission> publishTenantEvent(Mono<NotificationEventRequest> input) {
    return safe(input.flatMap(q -> events.publish(q.getEventJson(), true)));
  }

  @Override
  public Mono<NotificationAdmission> publishAccountEvent(Mono<NotificationEventRequest> input) {
    return safe(input.flatMap(q -> events.publish(q.getEventJson(), false)));
  }

  @Override
  public Mono<NotificationAdmission> createOwnerNotice(Mono<CreateOwnerNoticeRequest> input) {
    return safe(input.flatMap(events::owner));
  }

  private <T> Mono<T> safe(Mono<T> work) {
    return RpcContextBridge.inbound(work)
        .onErrorMap(NativeNotificationErrors::safe)
        .onErrorMap(
            ru.taska.exception.DomainException.class,
            GrpcExceptionMapper::toStatusRuntimeException);
  }
}
