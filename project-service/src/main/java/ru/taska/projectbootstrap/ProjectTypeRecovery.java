package ru.taska.projectbootstrap;

import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.context.annotation.Profile;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import ru.taska.api.registry.v1.ProjectTypeOperationsGrpc;
import ru.taska.capability.TypeOperationAuthority;
import ru.taska.projectstorage.ProjectTypeRecoveryService;
import ru.taska.security.tenant.ManagedServiceContexts;
import ru.taska.security.tenant.RpcContextBridge;
import ru.taska.security.tenant.RpcContextSecurity;

/** Ограниченный worklist оператора; технический actor завершает только сохранённые intents. */
@Component
@Profile("tenant-storage")
@ConditionalOnExpression(
    "${taska.rpc.context.enabled:false} && '${taska.rpc.trust.snapshot:}' != ''")
public final class ProjectTypeRecovery {
  private static final org.slf4j.Logger log =
      org.slf4j.LoggerFactory.getLogger(ProjectTypeRecovery.class);
  private final ProjectTypeRecoveryService lifecycle;
  private final ManagedServiceContexts contexts;
  private final List<UUID> tenants;
  private final AtomicBoolean running = new AtomicBoolean();

  public ProjectTypeRecovery(
      ProjectTypeRecoveryService lifecycle,
      ManagedServiceContexts contexts,
      @Value("${taska.projects.type-recovery-tenants:}") String configured) {
    this.lifecycle = lifecycle;
    this.contexts = contexts;
    tenants =
        configured.isBlank()
            ? List.of()
            : Arrays.stream(configured.split(","))
                .map(String::trim)
                .map(UUID::fromString)
                .distinct()
                .toList();
    if (tenants.size() > 100)
      throw new IllegalArgumentException("Bounded type recovery worklist required");
  }

  private <T> Mono<T> authorized(UUID tenant, Supplier<Mono<T>> work) {
    return contexts
        .authorize(
            TypeOperationAuthority.PURPOSE,
            "project-service",
            ProjectTypeOperationsGrpc.getRecoverMethod().getFullMethodName(),
            "recoverProjectTypeOperation",
            tenant,
            TypeOperationAuthority.SCOPES,
            new RpcContextSecurity.Policy(true, true))
        .flatMap(c -> RpcContextBridge.install(Mono.defer(work), c));
  }

  @Scheduled(fixedDelayString = "${taska.projects.type-recovery-interval:30s}")
  public void tick() {
    if (tenants.isEmpty() || !running.compareAndSet(false, true)) return;
    Flux.fromIterable(tenants)
        .concatMap(
            tenant ->
                authorized(tenant, lifecycle::recoveryWorklist)
                    .flatMapMany(Flux::fromIterable)
                    .concatMap(
                        item ->
                            authorized(
                                    tenant,
                                    () -> lifecycle.recover(item.project(), item.operation()))
                                .onErrorResume(
                                    error -> {
                                      log.debug("Type continuation deferred: {}", code(error));
                                      return Mono.empty();
                                    }))
                    .onErrorResume(
                        error -> {
                          log.debug("Type recovery worklist deferred: {}", code(error));
                          return Flux.empty();
                        }))
        .doFinally(signal -> running.set(false))
        .subscribe();
  }

  private static String code(Throwable error) {
    return error instanceof ru.taska.exception.DomainException d
        ? d.getStatus().name()
        : error instanceof io.grpc.StatusRuntimeException e
            ? e.getStatus().getCode().name()
            : error.getClass().getSimpleName();
  }
}
