package ru.taska.security.session;

import java.time.Instant;
import java.util.UUID;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.PreparePrivateDeliveryRequest;
import ru.taska.api.b2b.v1.PreparedPrivateDelivery;
import ru.taska.api.b2b.v1.PrivateDeliveryPurpose;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;

/** Источник действующего кода для приватного почтового worker. */
@Component
@ConditionalOnProperty(name = "taska.b2b.sessions.enabled", havingValue = "true")
public class AdminMfaDeliverySource {

  private final AdminMfaStore store;

  public AdminMfaDeliverySource(AdminMfaStore store) {
    this.store = store;
  }

  public Mono<PreparedPrivateDelivery> prepare(PreparePrivateDeliveryRequest request) {
    var response = PreparedPrivateDelivery.newBuilder().setDeliveryId(request.getDeliveryId())
        .setEventId(request.getEventId()).setIdentityId(request.getIdentityId())
        .setSecretRef(request.getSecretRef()).setPurpose(request.getPurpose());
    if (request.getPurpose() != PrivateDeliveryPurpose.ADMIN_LOGIN) return Mono.just(response.build());
    return store.prepare(id(request.getIdentityId()), id(request.getEventId()), id(request.getSecretRef()))
        .map(secret -> {
          Instant until = Instant.now().plusSeconds(4);
          if (until.isAfter(secret.expiresAt())) until = secret.expiresAt();
          return response.setActive(true).setValidUntil(until.toString()).setExpiresAt(secret.expiresAt().toString())
              .setEmail(secret.email()).setSecret(secret.code()).build();
        }).defaultIfEmpty(response.build());
  }

  private static UUID id(String value) {
    try {
      UUID id = UUID.fromString(value);
      if (id.toString().equals(value)) return id;
    } catch (IllegalArgumentException ignored) {
      // Ни идентификаторы, ни содержимое запроса не входят в ошибку.
    }
    throw new DomainException(DomainStatus.INVALID_ARGUMENT, "INVALID_PRIVATE_DELIVERY");
  }
}
