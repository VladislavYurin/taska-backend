package ru.taska.notificationstorage;

import java.util.Set;
import java.util.UUID;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;
import ru.taska.domain.Notification;
import ru.taska.domain.NotificationListResult;
import ru.taska.service.NotificationInboxService;

@Service
@Profile("tenant-storage")
public class NativeNotificationInbox implements NotificationInboxService {
  private final NativeNotificationStore store;
  private final NativeNotificationPolicy policy;

  public NativeNotificationInbox(NativeNotificationStore store, NativeNotificationPolicy policy) {
    this.store = store;
    this.policy = policy;
  }

  public Mono<NotificationListResult> listNotifications(
      UUID user, boolean unread, int size, long offset) {
    int limit = size <= 0 ? 20 : Math.min(size, 100);
    long start = Math.max(offset, 0);
    return policy
        .self(user, "read", true)
        .flatMap(
            p ->
                store
                    .projects(p.tenant(), user)
                    .flatMap(ids -> policy.visibleProjects(p, ids))
                    .flatMap(visible -> store.list(p, visible, unread, limit, start)))
        .onErrorMap(NativeNotificationErrors::safe);
  }

  public Mono<Notification> markAsRead(UUID id, UUID user) {
    return policy
        .self(user, "write", true)
        .flatMap(
            p ->
                store
                    .target(p, id)
                    .flatMap(
                        t ->
                            (t.project() == null
                                    ? Mono.just(Set.<UUID>of())
                                    : policy.visibleProjects(p, Set.of(t.project())))
                                .flatMap(visible -> store.mark(p, visible, id))))
        .onErrorMap(NativeNotificationErrors::safe);
  }

  public Mono<Long> markAllAsRead(UUID user) {
    return policy
        .self(user, "write", true)
        .flatMap(
            p ->
                store
                    .projects(p.tenant(), user)
                    .flatMap(ids -> policy.visibleProjects(p, ids))
                    .flatMap(visible -> store.markAll(p, visible)))
        .onErrorMap(NativeNotificationErrors::safe);
  }
}
