package ru.taska.security.notification;

import java.util.Set;
import java.util.UUID;
import mapper.GrpcExceptionMapper;
import org.springframework.context.annotation.Profile;
import org.springframework.grpc.server.service.GrpcService;
import org.springframework.r2dbc.core.DatabaseClient;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.security.tenant.RpcContextBridge;
import ru.taska.security.tenant.VerifiedTenantContext;

/** Current contact is exposed only to the designated notification sender, never to actor facts. */
@GrpcService
@Profile("tenant-storage")
public class NotificationContactRpc
    extends ReactorNotificationContactServiceGrpc.NotificationContactServiceImplBase {
  private final DatabaseClient db;

  public NotificationContactRpc(DatabaseClient db) {
    this.db = db;
  }

  @Override
  public Mono<NotificationContact> read(Mono<NotificationContactRequest> input) {
    return RpcContextBridge.inbound(
            input.flatMap(
                q ->
                    VerifiedTenantContext.current()
                        .flatMap(
                            c -> {
                              var claim = RpcContextBridge.details(c).getContext();
                              if (c.actorId() != null
                                  || c.tenantId() != null
                                  || !c.action().equals("readNotificationContact")
                                  || !c.scopes().equals(Set.of("notifications:contact"))
                                  || claim.getCredentialKind()
                                      != CredentialKind.CREDENTIAL_KIND_SERVICE
                                  || !claim.getIssuerService().equals("notification-service")
                                  || !claim.getServiceIdentity().equals("notification-service")
                                  || !claim.getServicePurpose().equals("NOTIFICATION_CONTACT"))
                                return Mono.error(
                                    new DomainException(
                                        DomainStatus.PERMISSION_DENIED,
                                        "CONTACT_AUTHORITY_REQUIRED"));
                              UUID user;
                              try {
                                user = UUID.fromString(q.getUserId());
                              } catch (IllegalArgumentException error) {
                                return Mono.error(
                                    new DomainException(
                                        DomainStatus.INVALID_ARGUMENT, "INVALID_USER_ID"));
                              }
                              return db.sql(
                                      "SELECT email,status,contact_version FROM taska.users WHERE"
                                          + " id=:u")
                                  .bind("u", user)
                                  .map(
                                      (r, m) -> {
                                        var result =
                                            NotificationContact.newBuilder()
                                                .setUserId(user.toString());
                                        String email = r.get("email", String.class),
                                            status = r.get("status", String.class);
                                        if (email == null
                                            || email.isBlank()
                                            || "DELETED".equals(status)) return result.build();
                                        return result
                                            .setFound(true)
                                            .setActive("ACTIVE".equals(status))
                                            .setEmail(email)
                                            .setContactVersion(
                                                Long.toString(r.get("contact_version", Long.class)))
                                            .build();
                                      })
                                  .one()
                                  .defaultIfEmpty(
                                      NotificationContact.newBuilder()
                                          .setUserId(user.toString())
                                          .build());
                            })))
        .onErrorMap(DomainException.class, GrpcExceptionMapper::toStatusRuntimeException)
        .onErrorMap(GrpcExceptionMapper::toGrpcStatus);
  }
}
