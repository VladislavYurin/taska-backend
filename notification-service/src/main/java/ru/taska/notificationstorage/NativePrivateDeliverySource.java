package ru.taska.notificationstorage;

import java.util.Set;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.capability.ManagedDomainReads;

public interface NativePrivateDeliverySource {
  Mono<PreparedPrivateDelivery> prepare(NativeDeliveryStore.Job job);
}

@Component
@Profile("tenant-storage")
class ManagedPrivateDeliverySource implements NativePrivateDeliverySource {
  private final ManagedDomainReads reads;

  ManagedPrivateDeliverySource(ManagedDomainReads reads) {
    this.reads = reads;
  }

  public Mono<PreparedPrivateDelivery> prepare(NativeDeliveryStore.Job j) {
    return reads.service(
        "NOTIFICATION_DELIVERY",
        j.producer(),
        PrivateDeliverySourceServiceGrpc.getPrepareMethod().getFullMethodName(),
        "preparePrivateNotificationDelivery",
        j.tenant(),
        Set.of("notifications:prepare"),
        c ->
            PreparePrivateDeliveryRequest.newBuilder()
                .setContext(c)
                .setDeliveryId(j.id().toString())
                .setEventId(j.event().toString())
                .setIdentityId(j.identity().toString())
                .setSecretRef(j.secretRef().toString())
                .setPurpose(PrivateDeliveryPurpose.valueOf(j.purpose()))
                .build(),
        (q, auth) ->
            ReactorPrivateDeliverySourceServiceGrpc.newReactorStub(reads.channel(j.producer()))
                .withDeadlineAfter(5, java.util.concurrent.TimeUnit.SECONDS)
                .withInterceptors(auth)
                .prepare(q));
  }
}
