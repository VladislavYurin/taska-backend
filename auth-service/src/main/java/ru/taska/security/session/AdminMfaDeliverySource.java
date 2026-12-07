package ru.taska.security.session;

import java.time.Instant;
import java.util.Set;
import java.util.UUID;
import mapper.GrpcExceptionMapper;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.grpc.server.service.GrpcService;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.CredentialKind;
import ru.taska.api.b2b.v1.PreparePrivateDeliveryRequest;
import ru.taska.api.b2b.v1.PreparedPrivateDelivery;
import ru.taska.api.b2b.v1.PrivateDeliveryPurpose;
import ru.taska.api.b2b.v1.ReactorPrivateDeliverySourceServiceGrpc;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.security.tenant.RpcContextBridge;
import ru.taska.security.tenant.VerifiedTenantContext;

/** Источник действующего кода для приватного почтового worker. */
@GrpcService
@ConditionalOnProperty(name = "taska.b2b.sessions.enabled", havingValue = "true")
public class AdminMfaDeliverySource extends ReactorPrivateDeliverySourceServiceGrpc.PrivateDeliverySourceServiceImplBase {
  static final String ACTION = "preparePrivateNotificationDelivery";

  private final AdminMfaStore store;

  public AdminMfaDeliverySource(AdminMfaStore store) {
    this.store = store;
  }

  @Override
  public Mono<PreparedPrivateDelivery> prepare(Mono<PreparePrivateDeliveryRequest> input) {
    return RpcContextBridge.inbound(input.flatMap(request -> VerifiedTenantContext.current()
        .flatMap(context -> prepare(request, context))))
        .onErrorMap(DomainException.class, GrpcExceptionMapper::toStatusRuntimeException)
        .onErrorMap(GrpcExceptionMapper::toGrpcStatus);
  }

  private Mono<PreparedPrivateDelivery> prepare(PreparePrivateDeliveryRequest request, VerifiedTenantContext context) {
    var claims = RpcContextBridge.details(context).getContext();
    if (claims.getCredentialKind() != CredentialKind.CREDENTIAL_KIND_SERVICE
        || !claims.getIssuerService().equals("notification-service")
        || !claims.getAudienceService().equals("auth-service")
        || !claims.getServiceIdentity().equals("notification-service")
        || !claims.getServicePurpose().equals("NOTIFICATION_DELIVERY")
        || !ACTION.equals(context.action()) || !context.scopes().equals(Set.of("notifications:prepare"))
        || context.tenantId() != null || context.actorId() != null)
      return Mono.error(new DomainException(DomainStatus.PERMISSION_DENIED, "PRIVATE_DELIVERY_AUTHORITY_REQUIRED"));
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
