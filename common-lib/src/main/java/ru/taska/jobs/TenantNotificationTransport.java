package ru.taska.jobs;

import reactor.core.publisher.Mono;
import ru.taska.event.EventType;
import ru.taska.event.TaskaEvent;

/** Отправка записи outbox в notification-service. */
public interface TenantNotificationTransport {
  String PREFIX = "notification:";

  static String outboxType(EventType type) {
    return PREFIX + type.getValue();
  }

  Mono<Void> publish(TaskaEvent event);
}
