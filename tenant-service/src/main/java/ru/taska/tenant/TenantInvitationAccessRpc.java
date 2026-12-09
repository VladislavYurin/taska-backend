package ru.taska.tenant;

import mapper.GrpcExceptionMapper;
import org.springframework.grpc.server.service.GrpcService;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.AcceptTenantInvitationRpcRequest;
import ru.taska.api.b2b.v1.InvitationRegistrationGrant;
import ru.taska.api.b2b.v1.ReactorTenantInvitationAccessServiceGrpc;
import ru.taska.api.b2b.v1.TenantInvitationAcceptance;
import ru.taska.api.b2b.v1.TenantInvitationAccessRequest;
import ru.taska.api.b2b.v1.TenantInvitationPreview;
import ru.taska.exception.DomainException;
import ru.taska.security.tenant.RpcContextBridge;

@GrpcService
public class TenantInvitationAccessRpc
    extends ReactorTenantInvitationAccessServiceGrpc.TenantInvitationAccessServiceImplBase {
  private final TenantInvitationAcceptanceService invitations;

  public TenantInvitationAccessRpc(TenantInvitationAcceptanceService invitations) {
    this.invitations = invitations;
  }

  @Override
  public Mono<TenantInvitationPreview> preview(Mono<TenantInvitationAccessRequest> request) {
    return inbound(request.flatMap(invitations::preview));
  }

  @Override
  public Mono<InvitationRegistrationGrant> beginRegistration(Mono<TenantInvitationAccessRequest> request) {
    return inbound(request.flatMap(invitations::beginRegistration));
  }

  @Override
  public Mono<TenantInvitationAcceptance> accept(Mono<AcceptTenantInvitationRpcRequest> request) {
    return inbound(request.flatMap(invitations::accept));
  }

  private static <T> Mono<T> inbound(Mono<T> operation) {
    return RpcContextBridge.inbound(operation)
        .onErrorMap(DomainException.class, GrpcExceptionMapper::toStatusRuntimeException)
        .onErrorMap(GrpcExceptionMapper::toGrpcStatus);
  }
}
