package ru.taska.security.session;

import io.grpc.Status;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.EnqueuePrivateDeliveryRequest;
import ru.taska.api.b2b.v1.NotificationDeliveryServiceGrpc;
import ru.taska.api.b2b.v1.PrivateDeliveryPurpose;
import ru.taska.api.b2b.v1.ReactorNotificationDeliveryServiceGrpc;
import ru.taska.capability.ManagedDomainReads;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;

/** Повторы передают тот же идентификатор события, пока доставка его не приняла. */
@Component
@ConditionalOnProperty(name = "taska.b2b.sessions.enabled", havingValue = "true")
final class AdminMfaDelivery {
  private static final Logger log = LoggerFactory.getLogger(AdminMfaDelivery.class);
  private final AdminMfaStore store;
  private final ObjectProvider<ManagedDomainReads> providers;
  private final AtomicBoolean running = new AtomicBoolean();

  AdminMfaDelivery(AdminMfaStore store, ObjectProvider<ManagedDomainReads> providers) {
    this.store = store;
    this.providers = providers;
  }

  @Scheduled(fixedDelayString = "${taska.b2b.sessions.mfa-delivery-poll:PT1S}")
  void schedule() {
    var reads = providers.getIfAvailable();
    if (reads == null || !running.compareAndSet(false, true)) return;
    store.claimDelivery().flatMap(message -> enqueue(reads, message)
        .onErrorResume(error -> {
          var status = error instanceof TimeoutException
              ? Status.Code.DEADLINE_EXCEEDED : Status.fromThrowable(error).getCode();
          log.warn("Доставка кода MFA будет повторена после паузы, статус RPC {}", status);
          return Mono.empty();
        }), 4)
        .then(store.prune())
        .doFinally(signal -> running.set(false))
        .subscribe(ignored -> {}, error -> log.warn("Обработка очереди MFA будет повторена"));
  }

  private Mono<Void> enqueue(ManagedDomainReads reads, AdminMfaStore.Delivery message) {
    return reads.service(
        "NOTIFICATION_INGEST", "notification-service",
        NotificationDeliveryServiceGrpc.getEnqueueAccountPrivateMethod().getFullMethodName(),
        "enqueueAccountPrivateDelivery", null, Set.of("notifications:publish"),
        context -> EnqueuePrivateDeliveryRequest.newBuilder().setContext(context)
            .setEventId(message.event().toString()).setIdentityId(message.id().toString())
            .setSecretRef(message.secretRef().toString()).setExpiresAt(message.expiresAt().toString())
            .setPurpose(PrivateDeliveryPurpose.ADMIN_LOGIN).build(),
        (request, auth) -> ReactorNotificationDeliveryServiceGrpc.newReactorStub(reads.channel("notification-service"))
            .withDeadlineAfter(5, TimeUnit.SECONDS).withInterceptors(auth).enqueueAccountPrivate(request))
        .flatMap(receipt -> receipt.getEventId().equals(message.event().toString())
            ? store.markEnqueued(message)
            : Mono.error(new DomainException(DomainStatus.UNAVAILABLE, "Недействительная квитанция доставки MFA")));
  }
}
