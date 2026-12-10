package ru.taska.service;

import io.grpc.Status;
import java.util.Map;
import java.util.Set;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.AcceptTenantInvitationRpcRequest;
import ru.taska.api.b2b.v1.CredentialKind;
import ru.taska.api.b2b.v1.ExistingInvitationSession;
import ru.taska.api.b2b.v1.InvitationRegistrationServiceGrpc;
import ru.taska.api.b2b.v1.ReactorInvitationRegistrationServiceGrpc;
import ru.taska.api.b2b.v1.ReactorTenantInvitationAccessServiceGrpc;
import ru.taska.api.b2b.v1.RegisterInvitationAccountRequest;
import ru.taska.api.b2b.v1.TenantInvitationAcceptance;
import ru.taska.api.b2b.v1.TenantInvitationAccessRequest;
import ru.taska.api.b2b.v1.TenantInvitationAccessServiceGrpc;
import ru.taska.api.b2b.v1.TenantInvitationPreview;
import ru.taska.capability.ManagedDomainReads;
import ru.taska.domain.GatewayContext;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.security.tenant.InvitationTokenAddress;
import ru.taska.security.tenant.RpcContextBridge;

@Service
public class TenantInvitationAccessClient {
  private static final String PURPOSE = "INVITATION_ACCEPTANCE";
  private static final Set<String> SCOPE = Set.of("invitation:accept");
  private static final String ROOT = "tenant-service";
  private static final String AUTH = "auth-service";
  private final ObjectProvider<ManagedDomainReads> provider;

  public TenantInvitationAccessClient(ObjectProvider<ManagedDomainReads> provider) {
    this.provider = provider;
  }

  public Mono<TenantInvitationPreview> preview(String token) {
    return Mono.defer(() -> {
      var target = parse(token);
      var rpc = reads();
      return rpc.service(PURPOSE, ROOT, TenantInvitationAccessServiceGrpc.getPreviewMethod().getFullMethodName(),
          "previewTenantInvitation", target.tenant(), SCOPE,
          c -> TenantInvitationAccessRequest.newBuilder().setContext(c).setToken(token).build(),
          (q, auth) -> ReactorTenantInvitationAccessServiceGrpc.newReactorStub(rpc.channel(ROOT))
              .withInterceptors(auth).preview(q));
    }).onErrorMap(TenantInvitationAccessClient::missingRpc, error -> unavailable());
  }

  public Mono<TenantInvitationAcceptance> accept(String token, String operation, GatewayContext context) {
    return Mono.defer(() -> {
      var target = parse(token);
      var verified = context.verified();
      if (verified == null || verified.actorId() == null) return Mono.error(unauthenticated());
      var claim = RpcContextBridge.details(verified).getContext();
      if (!claim.hasSessionId() || !Set.of(CredentialKind.CREDENTIAL_KIND_WEB_GLOBAL,
          CredentialKind.CREDENTIAL_KIND_WEB_TENANT).contains(claim.getCredentialKind())) {
        return Mono.error(unauthenticated());
      }
      var session = ExistingInvitationSession.newBuilder().setUserId(verified.actorId())
          .setSessionId(claim.getSessionId()).setCredentialKind(claim.getCredentialKind())
          .setAccountGeneration(claim.getActorGeneration()).build();
      return accept(target, token, operation, session, null);
    }).onErrorMap(TenantInvitationAccessClient::missingRpc, error -> unavailable());
  }

  public Mono<TenantInvitationAcceptance> register(
      String token, String operation, String displayName, String password) {
    return Mono.defer(() -> {
      var target = parse(token);
      var rpc = reads();
      return rpc.service(PURPOSE, ROOT,
              TenantInvitationAccessServiceGrpc.getBeginRegistrationMethod().getFullMethodName(),
              "beginTenantInvitationRegistration", target.tenant(), SCOPE, true,
              c -> TenantInvitationAccessRequest.newBuilder().setContext(c).setToken(token).build(),
              (q, auth) -> ReactorTenantInvitationAccessServiceGrpc.newReactorStub(rpc.channel(ROOT))
                  .withInterceptors(auth).beginRegistration(q))
          .flatMap(grant -> rpc.service(PURPOSE, AUTH,
              InvitationRegistrationServiceGrpc.getRegisterMethod().getFullMethodName(),
              "registerInvitationAccount", target.tenant(), SCOPE, true,
              c -> RegisterInvitationAccountRequest.newBuilder().setContext(c)
                  .setGrantId(grant.getGrantId()).setDisplayName(displayName).setPassword(password)
                  .setTermsAccepted(true).build(),
              (q, auth) -> ReactorInvitationRegistrationServiceGrpc.newReactorStub(rpc.channel(AUTH))
                  .withInterceptors(auth).register(q)))
          .flatMap(grant -> accept(target, token, operation, null, grant.getGrantId()));
    }).onErrorMap(TenantInvitationAccessClient::missingRpc, error -> unavailable());
  }

  private Mono<TenantInvitationAcceptance> accept(InvitationTokenAddress target, String token,
      String operation, ExistingInvitationSession session, String registration) {
    var rpc = reads();
    return rpc.service(PURPOSE, ROOT, TenantInvitationAccessServiceGrpc.getAcceptMethod().getFullMethodName(),
        "acceptTenantInvitation", target.tenant(), SCOPE, true,
        c -> {
          var request = AcceptTenantInvitationRpcRequest.newBuilder().setContext(c)
              .setToken(token).setIdempotencyKey(operation);
          return (session == null ? request.setRegistrationGrantId(registration)
              : request.setWebSession(session)).build();
        },
        (q, auth) -> ReactorTenantInvitationAccessServiceGrpc.newReactorStub(rpc.channel(ROOT))
            .withInterceptors(auth).accept(q));
  }

  private static InvitationTokenAddress parse(String token) {
    try {
      return InvitationTokenAddress.parse(token);
    } catch (IllegalArgumentException error) {
      throw new DomainException(DomainStatus.INVALID_ARGUMENT, "VALIDATION_FAILED",
          Map.of("code", "VALIDATION_FAILED", "field", "token"));
    }
  }

  private ManagedDomainReads reads() {
    var client = provider.getIfAvailable();
    if (client == null) throw unavailable();
    return client;
  }

  private static boolean missingRpc(Throwable error) {
    return Status.fromThrowable(error).getCode() == Status.Code.UNIMPLEMENTED
        || error instanceof java.util.concurrent.TimeoutException;
  }

  private static RuntimeException unavailable() {
    return Status.UNAVAILABLE.asRuntimeException();
  }

  private static DomainException unauthenticated() {
    return new DomainException(DomainStatus.UNAUTHENTICATED, "AUTHENTICATION_REQUIRED",
        Map.of("code", "AUTHENTICATION_REQUIRED"));
  }
}
