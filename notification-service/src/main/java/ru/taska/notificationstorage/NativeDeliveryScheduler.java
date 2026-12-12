package ru.taska.notificationstorage;

import java.util.*;
import java.util.concurrent.atomic.AtomicBoolean;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.scheduling.annotation.*;
import org.springframework.stereotype.Component;
import reactor.core.publisher.*;
import ru.taska.api.b2b.v1.NotificationDeliveryServiceGrpc;
import ru.taska.security.tenant.*;

@Component
@Profile("tenant-storage")
@EnableScheduling
public class NativeDeliveryScheduler {
  private static final org.slf4j.Logger log =
      org.slf4j.LoggerFactory.getLogger(NativeDeliveryScheduler.class);
  private final ManagedServiceContexts contexts;
  private final NativeDeliveryWorker worker;
  private final boolean enabled;
  private final List<UUID> tenants;
  private final AtomicBoolean running = new AtomicBoolean();
  private ru.taska.jobs.TenantWorkScheduler fair;

  @org.springframework.beans.factory.annotation.Autowired
  void configureQueue(io.r2dbc.spi.ConnectionFactory factory) {
    fair =
        new ru.taska.jobs.TenantWorkScheduler(
            org.springframework.r2dbc.core.DatabaseClient.create(factory), "EMAIL");
  }

  public NativeDeliveryScheduler(
      ManagedServiceContexts contexts,
      NativeDeliveryWorker worker,
      @Value("${notification.native-delivery.scheduler-enabled:false}") boolean enabled,
      @Value("${notification.native-delivery.tenants:}") String tenantList) {
    this.contexts = contexts;
    this.worker = worker;
    this.enabled = enabled;
    var ids = new LinkedHashSet<UUID>();
    if (!tenantList.isBlank())
      for (String text : tenantList.split(",", -1)) {
        String clean = text.trim();
        UUID id = UUID.fromString(clean);
        if (!id.toString().equals(clean) || !ids.add(id) || ids.size() > 100)
          throw new IllegalArgumentException("Invalid bounded notification tenant allowlist");
      }
    this.tenants = List.copyOf(ids);
  }

  @Scheduled(fixedDelayString = "${notification.native-delivery.poll-interval:1s}")
  public void tick() {
    if (!enabled || !running.compareAndSet(false, true)) return;
    Mono<Void> tenantWork =
        fair == null
            ? Flux.fromIterable(tenants).concatMap(this::run).then()
            : fair.run(4, tenants, lease -> run(lease.tenantId(), lease).then()).then();
    tenantWork
        .onErrorResume(
            error -> {
              log.warn("Tenant notification delivery temporarily unavailable");
              return Mono.empty();
            })
        .then(run(null))
        .doFinally(s -> running.set(false))
        .subscribe(n -> {}, e -> log.warn("Account notification delivery temporarily unavailable"));
  }

  Mono<Integer> run(UUID tenant) {
    return run(tenant, null);
  }

  private Mono<Integer> run(UUID tenant, ru.taska.jobs.TenantWorkScheduler.Lease lease) {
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
