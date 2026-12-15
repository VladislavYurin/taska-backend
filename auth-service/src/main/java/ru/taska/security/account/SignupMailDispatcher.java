package ru.taska.security.account;

import java.time.Duration;
import java.util.Set;
import java.util.concurrent.TimeUnit;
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

@Component
@ConditionalOnProperty(name = "taska.b2b.sessions.enabled", havingValue = "true")
final class SignupMailDispatcher {
  private static final Logger log = LoggerFactory.getLogger(SignupMailDispatcher.class);
  private final SignupMail store;
  private final ObjectProvider<ManagedDomainReads> providers;
  private final AtomicBoolean running = new AtomicBoolean();

  SignupMailDispatcher(SignupMail store, ObjectProvider<ManagedDomainReads> providers) {
    this.store = store;
    this.providers = providers;
  }

  @Scheduled(fixedDelayString = "${taska.signup.delivery-poll:PT2S}")
  void schedule() {
    var reads = providers.getIfAvailable();
    if (reads == null || !running.compareAndSet(false, true)) return;
    store.claim().collectList().flatMapIterable(rows -> rows)
        .flatMap(job -> enqueue(reads, job).onErrorResume(error -> {
          log.warn("Private signup admission will be retried");
          return Mono.empty();
        }), 4)
        .then(store.prune())
        .timeout(Duration.ofSeconds(25)) // Release the poller before the 30-second delivery lease expires.
        .doFinally(signal -> running.set(false))
        .subscribe(ignored -> {}, error -> log.warn("Signup queue unavailable"));
  }

  private Mono<Void> enqueue(ManagedDomainReads reads, SignupMail.Delivery job) {
    return reads.service(
        "NOTIFICATION_INGEST", "notification-service",
        NotificationDeliveryServiceGrpc.getEnqueueAccountPrivateMethod().getFullMethodName(),
        "enqueueAccountPrivateDelivery", null, Set.of("notifications:publish"),
        context -> EnqueuePrivateDeliveryRequest.newBuilder().setContext(context)
            .setEventId(job.event().toString()).setIdentityId(job.identity().toString())
            .setSecretRef(job.ref().toString()).setExpiresAt(job.expiry().toString())
            .setPurpose(PrivateDeliveryPurpose.ACCOUNT_CONFIRMATION).build(),
        (request, auth) -> ReactorNotificationDeliveryServiceGrpc.newReactorStub(reads.channel("notification-service"))
            .withDeadlineAfter(5, TimeUnit.SECONDS).withInterceptors(auth).enqueueAccountPrivate(request))
        .flatMap(receipt -> receipt.getEventId().equals(job.event().toString())
            ? store.acknowledge(job)
            : Mono.error(new IllegalStateException("Invalid signup admission receipt")));
  }
}
