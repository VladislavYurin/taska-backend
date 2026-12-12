package ru.taska.tenant;

import java.security.MessageDigest;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.Set;
import java.util.UUID;
import mapper.GrpcExceptionMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.grpc.server.service.GrpcService;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.CredentialKind;
import ru.taska.api.b2b.v1.PreparePrivateDeliveryRequest;
import ru.taska.api.b2b.v1.PreparedPrivateDelivery;
import ru.taska.api.b2b.v1.PrivateDeliveryPurpose;
import ru.taska.api.b2b.v1.ReactorPrivateDeliverySourceServiceGrpc;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.r2dbc.TenantTransactionExecutor;
import ru.taska.security.tenant.RpcContextBridge;
import ru.taska.security.tenant.VerifiedTenantContext;

@GrpcService
public class InvitationPrivateDeliveryRpc
    extends ReactorPrivateDeliverySourceServiceGrpc.PrivateDeliverySourceServiceImplBase {
  private static final Logger LOG = LoggerFactory.getLogger(InvitationPrivateDeliveryRpc.class);
  private final TenantTransactionExecutor transactions;
  private final InvitationTokens tokens;
  private final AdministrativeInviters inviters;

  public InvitationPrivateDeliveryRpc(TenantTransactionExecutor transactions, InvitationTokens tokens,
      AdministrativeInviters inviters) {
    this.inviters = inviters;
    this.transactions = transactions;
    this.tokens = tokens;
  }

  @Override
  public Mono<PreparedPrivateDelivery> prepare(Mono<PreparePrivateDeliveryRequest> request) {
    return RpcContextBridge.inbound(request.flatMap(q -> VerifiedTenantContext.current()
        .flatMap(c -> {
          var claim = RpcContextBridge.details(c).getContext();
          if (c.actorId() != null || c.tenantId() == null
              || !"preparePrivateNotificationDelivery".equals(c.action())
              || !Set.of("notifications:prepare").equals(c.scopes())
              || claim.getCredentialKind() != CredentialKind.CREDENTIAL_KIND_SERVICE
              || !"notification-service".equals(claim.getIssuerService())
              || !"notification-service".equals(claim.getServiceIdentity())
              || !"NOTIFICATION_DELIVERY".equals(claim.getServicePurpose()))
            return Mono.error(TenantRegistryService.fail(DomainStatus.PERMISSION_DENIED,
                "PRIVATE_DELIVERY_AUTHORITY_REQUIRED"));
          if (q.getPurpose() != PrivateDeliveryPurpose.TENANT_INVITATION)
            return Mono.error(TenantRegistryService.fail(DomainStatus.INVALID_ARGUMENT,
                "INVALID_PRIVATE_DELIVERY"));
          TenantRegistryService.uuid(q.getDeliveryId());
          UUID tenant = TenantRegistryService.uuid(c.tenantId());
          UUID invite = TenantRegistryService.uuid(q.getIdentityId());
          UUID event = TenantRegistryService.uuid(q.getEventId());
          UUID ref = TenantRegistryService.uuid(q.getSecretRef());
          var receipt = PreparedPrivateDelivery.newBuilder().setTenantId(tenant.toString())
              .setDeliveryId(q.getDeliveryId()).setIdentityId(q.getIdentityId()).setEventId(q.getEventId())
              .setSecretRef(q.getSecretRef()).setPurpose(q.getPurpose());
          return transactions.execute(db -> db.sql("""
                  SELECT i.email_canonical,i.token_hash,i.expires_at,t.name FROM taska.tenant_invitations i
                  JOIN taska.invitation_private_dispatch d ON d.invitation_id=i.id AND d.tenant_id=i.tenant_id
                  LEFT JOIN taska.tenant_memberships m ON m.tenant_id=i.tenant_id AND m.user_id=i.inviter_id
                  JOIN taska.quota_reservations s ON s.id=i.reservation_id AND s.tenant_id=i.tenant_id
                  JOIN taska.tenants t ON t.id=i.tenant_id
                  WHERE i.tenant_id=:tenant AND i.id=:invite AND i.state='PENDING'
                    AND i.expires_at>clock_timestamp() AND i.secret_ref=:ref
                    AND d.event_id=:event AND d.secret_ref=:ref AND d.delivery_finished_at IS NULL
                    AND (i.administrative_inviter OR
                        (m.status='ACTIVE' AND m.role='TENANT_ADMIN' AND m.version=i.inviter_version))
                    AND NOT taska.account_admission_closed(i.inviter_id)
                    AND s.resource='SEAT' AND s.resource_id=i.id AND s.state='ACTIVE' AND s.expires_at>clock_timestamp()
                    AND t.lifecycle='ACTIVE'
                    AND NOT EXISTS (SELECT 1 FROM taska.tenant_restrictions r WHERE r.tenant_id=i.tenant_id
                        AND r.active AND r.kind IN ('PLATFORM_BLOCK','OWNER_PAUSE'))
                  """).bind("tenant", tenant).bind("invite", invite).bind("ref", ref).bind("event", event)
              .map((row, metadata) -> {
                String token = tokens.token(tenant, invite, ref);
                var hash = row.get("token_hash", byte[].class);
                if (hash == null || !MessageDigest.isEqual(hash, InvitationTokens.hash(token))) {
                  LOG.error("Ключ доставки не соответствует ключу выпуска приглашения");
                  throw TenantRegistryService.fail(
                      DomainStatus.FAILED_PRECONDITION, "INVITATION_KEY_MISMATCH");
                }
                Instant expires = row.get("expires_at", OffsetDateTime.class).toInstant();
                Instant lease = Instant.now().plusSeconds(4);
                return receipt.setActive(true).setEmail(row.get("email_canonical", String.class))
                    .setTenantName(row.get("name", String.class))
                    .setSecret(token).setValidUntil((lease.isBefore(expires) ? lease : expires).toString())
                    .setExpiresAt(expires.toString()).build();
              }).one())
              .transformDeferred(load -> inviters.current(tenant, invite)
                  .filter(Boolean::booleanValue).flatMap(active -> load))
              .defaultIfEmpty(receipt.build());
        }))).onErrorMap(DomainException.class, GrpcExceptionMapper::toStatusRuntimeException)
        .onErrorMap(GrpcExceptionMapper::toGrpcStatus);
  }
}
