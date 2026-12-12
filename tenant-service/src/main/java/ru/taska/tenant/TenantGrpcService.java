package ru.taska.tenant;

import ru.taska.api.b2b.v1.Export;
import ru.taska.api.b2b.v1.CreateTenantExportRpcRequest;
import ru.taska.api.b2b.v1.GetTenantExportRpcRequest;
import ru.taska.api.b2b.v1.DownloadTenantExportRpcRequest;
import ru.taska.api.b2b.v1.ExportDownloadChunk;
import mapper.GrpcExceptionMapper;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.CreateTenantDeletionChallengeRpcRequest;
import ru.taska.api.b2b.v1.DeleteTenantRpcRequest;
import ru.taska.api.b2b.v1.ConfirmationChallenge;
import ru.taska.api.b2b.v1.CreateTenantInvitationRpcRequest;
import ru.taska.api.b2b.v1.CreateTenantResponse;
import ru.taska.api.b2b.v1.CreateTenantRpcRequest;
import ru.taska.api.b2b.v1.GetTenantOperationRpcRequest;
import ru.taska.api.b2b.v1.GetTenantRpcRequest;
import ru.taska.api.b2b.v1.Invitation;
import ru.taska.api.b2b.v1.InvitationPage;
import ru.taska.api.b2b.v1.LeaveTenantRpcRequest;
import ru.taska.api.b2b.v1.ListTenantInvitationsRpcRequest;
import ru.taska.api.b2b.v1.ListTenantMembersRpcRequest;
import ru.taska.api.b2b.v1.ListTenantsRpcRequest;
import ru.taska.api.b2b.v1.Membership;
import ru.taska.api.b2b.v1.MembershipPage;
import ru.taska.api.b2b.v1.MutateTenantInvitationRpcRequest;
import ru.taska.api.b2b.v1.Operation;
import ru.taska.api.b2b.v1.ReactorTenantServiceGrpc;
import ru.taska.api.b2b.v1.RemoveTenantMemberRpcRequest;
import ru.taska.api.b2b.v1.SetTenantMemberRoleRpcRequest;
import ru.taska.api.b2b.v1.SetTenantMemberStateRpcRequest;
import ru.taska.api.b2b.v1.Tenant;
import ru.taska.api.b2b.v1.TenantPage;
import ru.taska.security.tenant.RpcContextBridge;

@Service
public final class TenantGrpcService extends ReactorTenantServiceGrpc.TenantServiceImplBase {
  @org.springframework.beans.factory.annotation.Autowired private AdministrativeRequestAudit audit;

  private <T> Mono<T> audited(Mono<T> work) {
    return audit == null ? work : audit.record(work);
  }

  private final TenantRegistryService registry;
  private final TenantMembershipService memberships;
  private final SeatQuotaStore quotas;
  private final TenantMembershipMutationService mutations;
  @org.springframework.beans.factory.annotation.Autowired
  private TenantInvitations invitations;

  public TenantGrpcService(
      TenantRegistryService registry,
      TenantMembershipService memberships,
      SeatQuotaStore quotas,
      TenantMembershipMutationService mutations) {
    this.registry = registry;
    this.memberships = memberships;
    this.quotas = quotas;
    this.mutations = mutations;
  }

  @org.springframework.beans.factory.annotation.Autowired
  private org.springframework.beans.factory.ObjectProvider<TenantOwnershipTransfers>
      ownershipTransfers;

  @Override
  public Mono<Tenant> transferTenantOwnership(
      Mono<ru.taska.api.b2b.v1.TransferTenantOwnershipRpcRequest> request) {
    return RpcContextBridge.inbound(
            audited(
                request.flatMap(
                q -> {
                  var store =
                      ownershipTransfers == null ? null : ownershipTransfers.getIfAvailable();
                  if (store == null)
                    return Mono.error(
                        new ru.taska.exception.DomainException(
                            ru.taska.exception.DomainStatus.UNAVAILABLE, "DEPENDENCY_UNAVAILABLE"));
                  return store.transfer(q);
                })))
        .onErrorMap(
            ru.taska.exception.DomainException.class, GrpcExceptionMapper::toStatusRuntimeException)
        .onErrorMap(GrpcExceptionMapper::toGrpcStatus);
  }

  @Override
  public Mono<ru.taska.api.b2b.v1.QuotaSnapshot> getTenantQuotas(
      Mono<ru.taska.api.b2b.v1.GetTenantQuotasRpcRequest> request) {
    return RpcContextBridge.inbound(audited(request.flatMap(quotas::get)))
        .onErrorMap(
            ru.taska.exception.DomainException.class, GrpcExceptionMapper::toStatusRuntimeException)
        .onErrorMap(GrpcExceptionMapper::toGrpcStatus);
  }

  @Override
  public Mono<CreateTenantResponse> createTenant(Mono<CreateTenantRpcRequest> request) {
    return RpcContextBridge.inbound(audited(request.flatMap(registry::create)))
        .onErrorMap(
            ru.taska.exception.DomainException.class, GrpcExceptionMapper::toStatusRuntimeException)
        .onErrorMap(GrpcExceptionMapper::toGrpcStatus);
  }

  @Override
  public Mono<TenantPage> listTenants(Mono<ListTenantsRpcRequest> request) {
    return RpcContextBridge.inbound(audited(request.flatMap(registry::listTenants)))
        .onErrorMap(
            ru.taska.exception.DomainException.class, GrpcExceptionMapper::toStatusRuntimeException)
        .onErrorMap(GrpcExceptionMapper::toGrpcStatus);
  }

  @Override
  public Mono<TenantPage> listAdministrativeTenants(Mono<ListTenantsRpcRequest> request) {
    return listTenants(request);
  }

  @Override
  public Mono<Operation> getTenantOperation(Mono<GetTenantOperationRpcRequest> request) {
    return RpcContextBridge.inbound(audited(request.flatMap(registry::getOperation)))
        .onErrorMap(
            ru.taska.exception.DomainException.class, GrpcExceptionMapper::toStatusRuntimeException)
        .onErrorMap(GrpcExceptionMapper::toGrpcStatus);
  }

  @Override
  public Mono<Tenant> cancelTenantCreation(
      Mono<ru.taska.api.b2b.v1.CancelTenantCreationRpcRequest> request) {
    return RpcContextBridge.inbound(audited(request.flatMap(registry::cancelCreation)))
        .onErrorMap(
            ru.taska.exception.DomainException.class, GrpcExceptionMapper::toStatusRuntimeException)
        .onErrorMap(GrpcExceptionMapper::toGrpcStatus);
  }

  @Override
  public Mono<Tenant> pauseTenant(Mono<ru.taska.api.b2b.v1.PauseTenantRpcRequest> request) {
    return RpcContextBridge.inbound(audited(request.flatMap(registry::pause)))
        .onErrorMap(
            ru.taska.exception.DomainException.class, GrpcExceptionMapper::toStatusRuntimeException)
        .onErrorMap(GrpcExceptionMapper::toGrpcStatus);
  }

  @Override
  public Mono<Tenant> resumeTenant(Mono<ru.taska.api.b2b.v1.ResumeTenantRpcRequest> request) {
    return RpcContextBridge.inbound(audited(request.flatMap(registry::resume)))
        .onErrorMap(
            ru.taska.exception.DomainException.class, GrpcExceptionMapper::toStatusRuntimeException)
        .onErrorMap(GrpcExceptionMapper::toGrpcStatus);
  }

  @Override
  public Mono<Tenant> renameTenant(Mono<ru.taska.api.b2b.v1.RenameTenantRpcRequest> request) {
    return RpcContextBridge.inbound(audited(request.flatMap(registry::rename)))
        .onErrorMap(
            ru.taska.exception.DomainException.class, GrpcExceptionMapper::toStatusRuntimeException)
        .onErrorMap(GrpcExceptionMapper::toGrpcStatus);
  }

  @Override
  public Mono<Tenant> getTenant(Mono<GetTenantRpcRequest> request) {
    return RpcContextBridge.inbound(audited(request.flatMap(registry::get)))
        .onErrorMap(
            ru.taska.exception.DomainException.class, GrpcExceptionMapper::toStatusRuntimeException)
        .onErrorMap(GrpcExceptionMapper::toGrpcStatus);
  }

  @Override
  public Mono<Invitation> createTenantInvitation(Mono<CreateTenantInvitationRpcRequest> request) {
    return RpcContextBridge.inbound(audited(request.flatMap(invitations::create)))
        .onErrorMap(
            ru.taska.exception.DomainException.class, GrpcExceptionMapper::toStatusRuntimeException)
        .onErrorMap(GrpcExceptionMapper::toGrpcStatus);
  }

  @Override
  public Mono<Invitation> resendTenantInvitation(
      Mono<MutateTenantInvitationRpcRequest> request) {
    return RpcContextBridge.inbound(audited(request.flatMap(invitations::resend)))
        .onErrorMap(ru.taska.exception.DomainException.class, GrpcExceptionMapper::toStatusRuntimeException)
        .onErrorMap(GrpcExceptionMapper::toGrpcStatus);
  }

  @Override
  public Mono<Invitation> revokeTenantInvitation(
      Mono<MutateTenantInvitationRpcRequest> request) {
    return RpcContextBridge.inbound(audited(request.flatMap(invitations::revoke)))
        .onErrorMap(ru.taska.exception.DomainException.class, GrpcExceptionMapper::toStatusRuntimeException)
        .onErrorMap(GrpcExceptionMapper::toGrpcStatus);
  }

  @org.springframework.beans.factory.annotation.Autowired private TenantActivityReader activity;

  @Override
  public Mono<ru.taska.api.b2b.v1.TenantActivityPage> listTenantActivity(
      Mono<ru.taska.api.b2b.v1.ListTenantActivityRpcRequest> request) {
    return RpcContextBridge.inbound(audited(request.flatMap(activity::list)))
        .onErrorMap(ru.taska.exception.DomainException.class,GrpcExceptionMapper::toStatusRuntimeException)
        .onErrorMap(GrpcExceptionMapper::toGrpcStatus);
  }

  @Override
  public Mono<InvitationPage> listTenantInvitations(Mono<ListTenantInvitationsRpcRequest> request) {
    return RpcContextBridge.inbound(audited(request.flatMap(invitations::list)))
        .onErrorMap(
            ru.taska.exception.DomainException.class, GrpcExceptionMapper::toStatusRuntimeException)
        .onErrorMap(GrpcExceptionMapper::toGrpcStatus);
  }

  @Override
  public Mono<MembershipPage> listTenantMembers(Mono<ListTenantMembersRpcRequest> request) {
    return RpcContextBridge.inbound(audited(request.flatMap(memberships::list)))
        .onErrorMap(
            ru.taska.exception.DomainException.class, GrpcExceptionMapper::toStatusRuntimeException)
        .onErrorMap(GrpcExceptionMapper::toGrpcStatus);
  }

  @Override
  public Mono<Membership> setTenantMemberRole(Mono<SetTenantMemberRoleRpcRequest> request) {
    return RpcContextBridge.inbound(audited(request.flatMap(mutations::setRole)))
        .onErrorMap(
            ru.taska.exception.DomainException.class, GrpcExceptionMapper::toStatusRuntimeException)
        .onErrorMap(GrpcExceptionMapper::toGrpcStatus);
  }

  @Override
  public Mono<Membership> setTenantMemberState(Mono<SetTenantMemberStateRpcRequest> request) {
    return RpcContextBridge.inbound(audited(request.flatMap(mutations::setState)))
        .onErrorMap(
            ru.taska.exception.DomainException.class, GrpcExceptionMapper::toStatusRuntimeException)
        .onErrorMap(GrpcExceptionMapper::toGrpcStatus);
  }

  @Override
  public Mono<Operation> removeTenantMember(Mono<RemoveTenantMemberRpcRequest> request) {
    return RpcContextBridge.inbound(audited(request.flatMap(mutations::remove)))
        .onErrorMap(
            ru.taska.exception.DomainException.class, GrpcExceptionMapper::toStatusRuntimeException)
        .onErrorMap(GrpcExceptionMapper::toGrpcStatus);
  }

  @Override
  public Mono<Operation> leaveTenant(Mono<LeaveTenantRpcRequest> request) {
    return RpcContextBridge.inbound(audited(request.flatMap(mutations::leave)))
        .onErrorMap(
            ru.taska.exception.DomainException.class, GrpcExceptionMapper::toStatusRuntimeException)
        .onErrorMap(GrpcExceptionMapper::toGrpcStatus);
  }

  @org.springframework.beans.factory.annotation.Autowired
  private org.springframework.beans.factory.ObjectProvider<TenantDeletions> deletions;

  private <R> Mono<R> deletion(java.util.function.Function<TenantDeletions,Mono<R>> work){
    return RpcContextBridge.inbound(Mono.defer(() -> {
      var service=deletions.getIfAvailable();
      if(service==null)return Mono.error(TenantRegistryService.fail(ru.taska.exception.DomainStatus.UNAVAILABLE,"DEPENDENCY_UNAVAILABLE"));
      return work.apply(service);
    })).onErrorMap(ru.taska.exception.DomainException.class,GrpcExceptionMapper::toStatusRuntimeException)
      .onErrorMap(GrpcExceptionMapper::toGrpcStatus);
  }

  @org.springframework.beans.factory.annotation.Autowired
  private org.springframework.beans.factory.ObjectProvider<TenantExports> exports;

  private <R> Mono<R> export(java.util.function.Function<TenantExports, Mono<R>> work) {
    return RpcContextBridge.inbound(audited(Mono.defer(() -> {
      var service = exports.getIfAvailable();
      if(service==null) return Mono.error(TenantRegistryService.fail(ru.taska.exception.DomainStatus.UNAVAILABLE,"DEPENDENCY_UNAVAILABLE"));
      return work.apply(service);
    }))).onErrorMap(ru.taska.exception.DomainException.class, GrpcExceptionMapper::toStatusRuntimeException)
      .onErrorMap(GrpcExceptionMapper::toGrpcStatus);
  }

  @Override
  public Mono<ConfirmationChallenge> createTenantDeletionChallenge(Mono<CreateTenantDeletionChallengeRpcRequest> request){
    return deletion(service -> request.flatMap(service::start));
  }

  @Override
  public Mono<Operation> deleteTenant(Mono<DeleteTenantRpcRequest> request){
    return deletion(service -> request.flatMap(service::delete));
  }

  @Override
  public Mono<Export> createTenantExport(Mono<CreateTenantExportRpcRequest> q) {
    return export(service -> q.flatMap(service::create));
  }

  @Override
  public Mono<Export> getTenantExport(Mono<GetTenantExportRpcRequest> q) {
    return export(service -> q.flatMap(service::get));
  }

  @Override
  public reactor.core.publisher.Flux<ExportDownloadChunk> downloadTenantExport(Mono<DownloadTenantExportRpcRequest> q) {
    return export(service -> q.flatMap(service::download)).flatMapMany(bytes -> {
      int chunk=262144;
      return reactor.core.publisher.Flux.range(0,(bytes.length+chunk-1)/chunk).map(i -> {
        var result=ExportDownloadChunk.newBuilder().setContentType("application/zip")
            .setData(com.google.protobuf.ByteString.copyFrom(bytes,i*chunk,Math.min(chunk,bytes.length-i*chunk)));
        if(i==0)result.setTotalBytes(bytes.length);
        return result.build();
      });
    });
  }
}
