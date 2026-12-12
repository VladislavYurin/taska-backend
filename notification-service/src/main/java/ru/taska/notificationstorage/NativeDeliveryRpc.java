package ru.taska.notificationstorage;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import mapper.GrpcExceptionMapper;
import org.springframework.context.annotation.Profile;
import org.springframework.grpc.server.service.GrpcService;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.EnqueuePrivateDeliveryRequest;
import ru.taska.api.b2b.v1.NotificationDeliveryResult;
import ru.taska.api.b2b.v1.PrivateDeliveryPurpose;
import ru.taska.api.b2b.v1.PrivateDeliveryReceipt;
import ru.taska.api.b2b.v1.ReactorNotificationDeliveryServiceGrpc;
import ru.taska.api.b2b.v1.ReadTenantInvitationDeliveryRequest;
import ru.taska.api.b2b.v1.RunNotificationDeliveryRequest;
import ru.taska.api.b2b.v1.TenantInvitationDeliveryState;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.security.tenant.RpcContextBridge;

@GrpcService
@Profile("tenant-storage")
public class NativeDeliveryRpc
    extends ReactorNotificationDeliveryServiceGrpc.NotificationDeliveryServiceImplBase {
  private final NativeDeliveryStore store;
  private final NativeDeliveryWorker worker;
  private final NativeNotificationEvents hashes;

  public NativeDeliveryRpc(
      NativeDeliveryStore store, NativeDeliveryWorker worker, NativeNotificationEvents hashes) {
    this.store = store;
    this.worker = worker;
    this.hashes = hashes;
  }

  @Override
  public Mono<PrivateDeliveryReceipt> enqueueTenantPrivate(
      Mono<EnqueuePrivateDeliveryRequest> input) {
    return safe(input.flatMap(r -> enqueue(r, true)));
  }

  @Override
  public Mono<PrivateDeliveryReceipt> enqueueAccountPrivate(
      Mono<EnqueuePrivateDeliveryRequest> input) {
    return safe(input.flatMap(r -> enqueue(r, false)));
  }

  @Override
  public Mono<TenantInvitationDeliveryState> readTenantInvitationDelivery(
      Mono<ReadTenantInvitationDeliveryRequest> input) {
    return safe(input.flatMap(this::invitationDeliveryState));
  }

  Mono<TenantInvitationDeliveryState> invitationDeliveryState(
      ReadTenantInvitationDeliveryRequest request) {
    return NativeDeliveryWorker.authority(
            true, "tenant-service", "readTenantInvitationDelivery", "NOTIFICATION_INGEST",
            Set.of("notifications:receipt"))
        .flatMap(scope -> {
          try {
            UUID event = UUID.fromString(request.getEventId());
            UUID identity = UUID.fromString(request.getIdentityId());
            UUID ref = UUID.fromString(request.getSecretRef());
            if (!event.toString().equals(request.getEventId())
                || !identity.toString().equals(request.getIdentityId())
                || !ref.toString().equals(request.getSecretRef())) throw invalid();
            return store.invitationDeliveryState(scope.tenant(), event, identity, ref);
          } catch (IllegalArgumentException error) {
            return Mono.error(invalid());
          }
        });
  }

  @Override
  public Mono<NotificationDeliveryResult> runTenant(Mono<RunNotificationDeliveryRequest> input) {
    return safe(
        input
            .flatMap(r -> worker.run(true))
            .map(n -> NotificationDeliveryResult.newBuilder().setClaimed(n).build()));
  }

  @Override
  public Mono<NotificationDeliveryResult> runAccount(Mono<RunNotificationDeliveryRequest> input) {
    return safe(
        input
            .flatMap(r -> worker.run(false))
            .map(n -> NotificationDeliveryResult.newBuilder().setClaimed(n).build()));
  }

  Mono<PrivateDeliveryReceipt> enqueue(EnqueuePrivateDeliveryRequest r, boolean tenant) {
    return Mono.defer(
            () -> {
              for (String id : List.of(r.getEventId(), r.getIdentityId(), r.getSecretRef()))
                if (!UUID.fromString(id).toString().equals(id)) throw invalid();
              Instant expiry = Instant.parse(r.getExpiresAt());
              if (!Instant.now().isBefore(expiry)
                  || expiry.isAfter(Instant.now().plus(Duration.ofDays(30)))) throw invalid();
              boolean valid =
                  tenant
                      ? Set.of(
                              PrivateDeliveryPurpose.TENANT_INVITATION,
                              PrivateDeliveryPurpose.OWNER_CONFIRMATION)
                          .contains(r.getPurpose())
                      : Set.of(
                              PrivateDeliveryPurpose.ACCOUNT_RECOVERY,
                              PrivateDeliveryPurpose.ACCOUNT_CONFIRMATION,
                              PrivateDeliveryPurpose.ADMIN_LOGIN,
                              PrivateDeliveryPurpose.ADMIN_EMAIL_ENROLLMENT,
                              PrivateDeliveryPurpose.CHANGE_EMAIL,
                              PrivateDeliveryPurpose.EMAIL_CHANGE_SECURITY,
                              PrivateDeliveryPurpose.DELETE_ACCOUNT, PrivateDeliveryPurpose.DELETE_TENANT)
                          .contains(r.getPurpose());
              String channel = r.getChannel().isEmpty() ? "EMAIL" : r.getChannel();
              if (!valid
                  || !Set.of("EMAIL", "TELEGRAM").contains(channel)
                  || channel.equals("TELEGRAM")
                      && r.getPurpose() != PrivateDeliveryPurpose.DELETE_ACCOUNT && r.getPurpose()!=PrivateDeliveryPurpose.DELETE_TENANT) throw invalid();
              String producer = tenant ? "tenant-service" : "auth-service";
              return NativeDeliveryWorker.authority(
                      tenant,
                      producer,
                      tenant ? "enqueueTenantPrivateDelivery" : "enqueueAccountPrivateDelivery",
                      "NOTIFICATION_INGEST",
                      Set.of("notifications:publish"))
                  .flatMap(
                      scope ->
                          store.enqueue(
                              tenant
                                  ? NativeDeliveryStore.Queue.INVITATION
                                  : NativeDeliveryStore.Queue.PRIVATE_ACCOUNT,
                              scope.tenant(),
                              producer,
                              r,
                              hashes.hash(
                                  List.of(
                                      r.getEventId(),
                                      r.getIdentityId(),
                                      r.getSecretRef(),
                                      r.getPurpose().name(),
                                      r.getExpiresAt()
                                          + (r.getPurpose() == PrivateDeliveryPurpose.DELETE_ACCOUNT || r.getPurpose()==PrivateDeliveryPurpose.DELETE_TENANT
                                              ? "\n" + channel
                                              : "")))));
            })
        .onErrorMap(IllegalArgumentException.class, e -> invalid())
        .onErrorMap(java.time.format.DateTimeParseException.class, e -> invalid());
  }

  private static DomainException invalid() {
    return new DomainException(DomainStatus.INVALID_ARGUMENT, "INVALID_PRIVATE_DELIVERY");
  }

  private <T> Mono<T> safe(Mono<T> m) {
    return RpcContextBridge.inbound(m)
        .onErrorMap(NativeNotificationErrors::safe)
        .onErrorMap(DomainException.class, GrpcExceptionMapper::toStatusRuntimeException);
  }
}
