package ru.taska.capability;

import java.util.Set;
import org.springframework.beans.factory.ObjectProvider;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.NotificationEventRequest;
import ru.taska.api.b2b.v1.NotificationIngressServiceGrpc;
import ru.taska.api.b2b.v1.ReactorNotificationIngressServiceGrpc;
import ru.taska.event.TaskaEvent;
import ru.taska.event.TaskaEventContract;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.jobs.TenantNotificationTransport;
import tools.jackson.databind.ObjectMapper;

/** Отправляет выделенные записи outbox в подписанный канал уведомлений компании. */
public final class TenantNotificationPublisher implements TenantNotificationTransport {
  private static final String AUDIENCE = "notification-service";
  private final ObjectProvider<ManagedDomainReads> clients;
  private final ObjectMapper json;

  public TenantNotificationPublisher(ObjectProvider<ManagedDomainReads> clients, ObjectMapper json) {
    this.clients = clients;
    this.json = json;
  }

  @Override
  public Mono<Void> publish(TaskaEvent row) {
    return Mono.defer(() -> {
      var reads = clients.getIfAvailable();
      if (reads == null) {
        return Mono.error(new DomainException(DomainStatus.UNAVAILABLE, "Notification ingress unavailable"));
      }
      var event = new TaskaEvent(row.id(), row.scopeKind(), row.tenantId(), row.scopeId(),
          row.aggregateType(), row.aggregateId(), row.eventType().substring(PREFIX.length()),
          row.payload(), row.requestId(), row.occurredAt(), row.producerService(), row.schemaVersion());
      var body = json.writeValueAsString(TaskaEventContract.requireValid(event));
      var rpc = NotificationIngressServiceGrpc.getPublishTenantEventMethod().getFullMethodName();
      return reads.service("NOTIFICATION_INGEST", AUDIENCE, rpc, "publishTenantNotificationEvent",
              event.tenantId(), Set.of("notifications:publish"),
              context -> NotificationEventRequest.newBuilder().setContext(context).setEventJson(body).build(),
              (request, auth) -> ReactorNotificationIngressServiceGrpc.newReactorStub(reads.channel(AUDIENCE))
                  .withInterceptors(auth).publishTenantEvent(request))
          .filter(receipt -> event.id().toString().equals(receipt.getEventId()))
          .switchIfEmpty(Mono.error(new DomainException(DomainStatus.UNAVAILABLE, "Missing notification receipt")))
          .then();
    });
  }
}
