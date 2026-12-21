package ru.taska.notificationstorage;

import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.NotificationDeliveryServiceGrpc;
import ru.taska.jobs.TenantWorkScheduler;
import ru.taska.security.tenant.ManagedServiceContexts;
import ru.taska.security.tenant.RpcContextBridge;
import ru.taska.security.tenant.RpcContextSecurity;

@Component
@Profile("tenant-storage")
@EnableScheduling
public class NativeDeliveryScheduler {
  private static final org.slf4j.Logger log =
      org.slf4j.LoggerFactory.getLogger(NativeDeliveryScheduler.class);
  private final ManagedServiceContexts contexts;
  private final NativeDeliveryWorker worker;
  private final boolean enabled;
  private final TenantWorkScheduler queue;
  private final AtomicBoolean running = new AtomicBoolean();

  public NativeDeliveryScheduler(
      ManagedServiceContexts contexts,
      NativeDeliveryWorker worker,
      TenantWorkScheduler queue,
      @Value("${notification.native-delivery.scheduler-enabled:false}") boolean enabled) {
    this.contexts = contexts;
    this.worker = worker;
    this.queue = queue;
    this.enabled = enabled;
  }

  @Scheduled(fixedDelayString = "${notification.native-delivery.poll-interval:1s}")
  public void tick() {
    if (!enabled || !running.compareAndSet(false, true)) return;
    queue.run(4, lease -> run(lease.tenantId(), lease).then())
        .then()
        .onErrorResume(
            error -> {
              log.warn("Tenant notification delivery temporarily unavailable");
              return Mono.empty();
            })
        .then(Mono.defer(() -> run(null, null)))
        .doFinally(s -> running.set(false))
        .subscribe(n -> {}, e -> log.warn("Account notification delivery temporarily unavailable"));
  }

  private Mono<Integer> run(UUID tenant, TenantWorkScheduler.Lease lease) {
    boolean scoped = tenant != null;
    return contexts
        .authorize(
            "NOTIFICATION_DELIVERY",
            "notification-service",
            scoped
                ? NotificationDeliveryServiceGrpc.getRunTenantMethod().getFullMethodName()
                : NotificationDeliveryServiceGrpc.getRunAccountMethod().getFullMethodName(),
            scoped ? "runTenantNotificationDelivery" : "runAccountNotificationDelivery",
            tenant,
            Set.of("notifications:deliver"),
            new RpcContextSecurity.Policy(scoped, false))
        .flatMap(
            context ->
                RpcContextBridge.install(
                    lease == null ? worker.run(scoped) : worker.run(lease), context));
  }
}
