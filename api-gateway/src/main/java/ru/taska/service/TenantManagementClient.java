package ru.taska.service;

import ru.taska.api.b2b.v1.Export;
import ru.taska.api.b2b.v1.ExportRequest;
import ru.taska.api.b2b.v1.CreateTenantExportRpcRequest;
import ru.taska.api.b2b.v1.GetTenantExportRpcRequest;
import ru.taska.api.b2b.v1.DownloadTenantExportRpcRequest;
import ru.taska.api.b2b.v1.ExportDownloadChunk;
import com.google.protobuf.Message;
import io.grpc.Channel;
import io.grpc.ClientInterceptor;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.MetadataUtils;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.BiFunction;
import java.util.function.Function;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.AppendWireEvidenceRefinementRpcRequest;
import ru.taska.api.b2b.v1.AssignUnmatchedWireReceiptRequest;
import ru.taska.api.b2b.v1.AssignUnmatchedWireReceiptRpcRequest;
import ru.taska.api.b2b.v1.ConfirmWireReceiptRequest;
import ru.taska.api.b2b.v1.ConfirmWireReceiptRpcRequest;
import ru.taska.api.b2b.v1.ConfirmationChallenge;
import ru.taska.api.b2b.v1.CreateTenantDeletionChallengeRpcRequest;
import ru.taska.api.b2b.v1.DeleteTenantRequest;
import ru.taska.api.b2b.v1.DeleteTenantRpcRequest;
import ru.taska.api.b2b.v1.DeletionChallengeRequest;
import ru.taska.api.b2b.v1.FinancialEvidenceRefinement;
import ru.taska.api.b2b.v1.FinancialEvidenceRefinementRequest;
import ru.taska.api.b2b.v1.ListUnmatchedWireReceiptsRpcRequest;
import ru.taska.api.b2b.v1.ListWireReceiptsRpcRequest;
import ru.taska.api.b2b.v1.PaymentFact;
import ru.taska.api.b2b.v1.PaymentFactPage;
import ru.taska.api.b2b.v1.ReactorWireReceiptServiceGrpc;
import ru.taska.api.b2b.v1.RecordUnmatchedWireReceiptRequest;
import ru.taska.api.b2b.v1.RecordUnmatchedWireReceiptRpcRequest;
import ru.taska.api.b2b.v1.RecordWireReceiptRequest;
import ru.taska.api.b2b.v1.RecordWireReceiptRpcRequest;
import ru.taska.api.b2b.v1.UnmatchedWireReceipt;
import ru.taska.api.b2b.v1.UnmatchedWireReceiptPage;
import ru.taska.api.b2b.v1.WireReceiptServiceGrpc;
import ru.taska.api.b2b.v1.WireReconciliationResult;
import ru.taska.api.b2b.v1.AccessSession;
import ru.taska.api.b2b.v1.AccountEmailChangeServiceGrpc;
import ru.taska.api.b2b.v1.AdminAccount;
import ru.taska.api.b2b.v1.AdminAccountRequest;
import ru.taska.api.b2b.v1.AdminUserManagementServiceGrpc;
import ru.taska.api.b2b.v1.ChangeGlobalAccountRpcRequest;
import ru.taska.api.b2b.v1.GetGlobalAccountRpcRequest;
import ru.taska.api.b2b.v1.ReactorAdminUserManagementServiceGrpc;
import ru.taska.api.b2b.v1.AuthSessionServiceGrpc;
import ru.taska.api.b2b.v1.BillingProfile;
import ru.taska.api.b2b.v1.AutopayConsentRequest;
import ru.taska.api.b2b.v1.AutopayMandate;
import ru.taska.api.b2b.v1.CancelSubscriptionRenewalRpcRequest;
import ru.taska.api.b2b.v1.ChangePlanRequest;
import ru.taska.api.b2b.v1.ChangeSubscriptionPlanRpcRequest;
import ru.taska.api.b2b.v1.CreateInvoiceRequest;
import ru.taska.api.b2b.v1.CreateInvoiceRpcRequest;
import ru.taska.api.b2b.v1.GetInvoiceRpcRequest;
import ru.taska.api.b2b.v1.Invoice;
import ru.taska.api.b2b.v1.InvoicePage;
import ru.taska.api.b2b.v1.ListInvoicesRpcRequest;
import ru.taska.api.b2b.v1.ListSubscriptionPeriodsRpcRequest;
import ru.taska.api.b2b.v1.PlanChange;
import ru.taska.api.b2b.v1.ResumeSubscriptionRenewalRpcRequest;
import ru.taska.api.b2b.v1.SetAutopayConsentRpcRequest;
import ru.taska.api.b2b.v1.SubscriptionPeriodPage;
import ru.taska.api.b2b.v1.Checkout;
import ru.taska.api.b2b.v1.CheckoutRequest;
import ru.taska.api.b2b.v1.CreateCheckoutRpcRequest;
import ru.taska.api.b2b.v1.GetCheckoutRpcRequest;
import ru.taska.api.b2b.v1.BillingServiceGrpc;
import ru.taska.api.b2b.v1.BuyerDetails;
import ru.taska.api.b2b.v1.GetBillingProfileRpcRequest;
import ru.taska.api.b2b.v1.PutBillingProfileRpcRequest;
import ru.taska.api.b2b.v1.CancelTenantCreationRpcRequest;
import ru.taska.api.b2b.v1.ChangeMemberRoleRequest;
import ru.taska.api.b2b.v1.ChangeMemberStateRequest;
import ru.taska.api.b2b.v1.ConfirmEmailChangeRequest;
import ru.taska.api.b2b.v1.ConfirmedAction;
import ru.taska.api.b2b.v1.CreateInvitationRequest;
import ru.taska.api.b2b.v1.CreateTenantInvitationRpcRequest;
import ru.taska.api.b2b.v1.CreateTenantRequest;
import ru.taska.api.b2b.v1.CreateTenantResponse;
import ru.taska.api.b2b.v1.CreateTenantRpcRequest;
import ru.taska.api.b2b.v1.CreateTenantSessionRpcRequest;
import ru.taska.api.b2b.v1.CredentialKind;
import ru.taska.api.b2b.v1.EmailChangeChallenge;
import ru.taska.api.b2b.v1.Entitlement;
import ru.taska.api.b2b.v1.GetEntitlementRpcRequest;
import ru.taska.api.b2b.v1.GetProjectTaskQuotaRpcRequest;
import ru.taska.api.b2b.v1.GetSubscriptionRpcRequest;
import ru.taska.api.b2b.v1.GetTenantOperationRpcRequest;
import ru.taska.api.b2b.v1.GetTenantQuotasRpcRequest;
import ru.taska.api.b2b.v1.Invitation;
import ru.taska.api.b2b.v1.InvitationPage;
import ru.taska.api.b2b.v1.LeaveTenantRpcRequest;
import ru.taska.api.b2b.v1.ListBillingPlansRpcRequest;
import ru.taska.api.b2b.v1.ListTenantInvitationsRpcRequest;
import ru.taska.api.b2b.v1.LoginResult;
import ru.taska.api.b2b.v1.Membership;
import ru.taska.api.b2b.v1.MfaChallenge;
import ru.taska.api.b2b.v1.MfaVerifyRequest;
import ru.taska.api.b2b.v1.MutationOptions;
import ru.taska.api.b2b.v1.MutateTenantInvitationRpcRequest;
import ru.taska.api.b2b.v1.Operation;
import ru.taska.api.b2b.v1.PageRequest;
import ru.taska.api.b2b.v1.PasswordLoginRequest;
import ru.taska.api.b2b.v1.PlanVersionPage;
import ru.taska.api.b2b.v1.ProjectQuotaReadServiceGrpc;
import ru.taska.api.b2b.v1.QuotaSnapshot;
import ru.taska.api.b2b.v1.QuotaUsage;
import ru.taska.api.b2b.v1.ReactorAccountEmailChangeServiceGrpc;
import ru.taska.api.b2b.v1.ReactorAuthSessionServiceGrpc;
import ru.taska.api.b2b.v1.ReactorBillingServiceGrpc;
import ru.taska.api.b2b.v1.ReactorProjectQuotaReadServiceGrpc;
import ru.taska.api.b2b.v1.ReactorTenantServiceGrpc;
import ru.taska.api.b2b.v1.RefreshSessionRequest;
import ru.taska.api.b2b.v1.RefreshWebSessionRpcRequest;
import ru.taska.api.b2b.v1.RemoveTenantMemberRpcRequest;
import ru.taska.api.b2b.v1.ConfirmRefundRpcRequest;
import ru.taska.api.b2b.v1.DecideRefundRpcRequest;
import ru.taska.api.b2b.v1.Dispute;
import ru.taska.api.b2b.v1.DisputeOutcomeRequest;
import ru.taska.api.b2b.v1.DisputePage;
import ru.taska.api.b2b.v1.ListDisputesRpcRequest;
import ru.taska.api.b2b.v1.RecordDisputeOutcomeRpcRequest;
import ru.taska.api.b2b.v1.GetRefundRpcRequest;
import ru.taska.api.b2b.v1.ListRefundsRpcRequest;
import ru.taska.api.b2b.v1.Refund;
import ru.taska.api.b2b.v1.ReturnUnallocatedReceiptRpcRequest;
import ru.taska.api.b2b.v1.UnallocatedReturnRequest;
import ru.taska.api.b2b.v1.RefundConfirmationRequest;
import ru.taska.api.b2b.v1.RefundDecisionRequest;
import ru.taska.api.b2b.v1.RefundPage;
import ru.taska.api.b2b.v1.RefundRequest;
import ru.taska.api.b2b.v1.RefundSubmissionRequest;
import ru.taska.api.b2b.v1.RequestFullSubscriptionRefundRpcRequest;
import ru.taska.api.b2b.v1.SubmitRefundRpcRequest;
import ru.taska.api.b2b.v1.RequestContext;
import ru.taska.api.b2b.v1.ResendAdminMfaRpcRequest;
import ru.taska.api.b2b.v1.ResendEmailChangeRequest;
import ru.taska.api.b2b.v1.RevokeTenantSessionRpcRequest;
import ru.taska.api.b2b.v1.RevokeWebSessionRpcRequest;
import ru.taska.api.b2b.v1.SetTenantMemberRoleRpcRequest;
import ru.taska.api.b2b.v1.SetTenantMemberStateRpcRequest;
import ru.taska.api.b2b.v1.StartEmailChangeRequest;
import ru.taska.api.b2b.v1.StartWebSessionRpcRequest;
import ru.taska.api.b2b.v1.Subscription;
import ru.taska.api.b2b.v1.Tenant;
import ru.taska.api.b2b.v1.TenantSelectionRequest;
import ru.taska.api.b2b.v1.TenantServiceGrpc;
import ru.taska.api.b2b.v1.VerifyAdminMfaRpcRequest;
import ru.taska.config.props.GrpcClientProperties;
import ru.taska.domain.GatewayContext;
import ru.taska.security.tenant.ManagedRpcTrust;
import ru.taska.security.tenant.ManagedServiceContexts;
import ru.taska.security.tenant.RpcContextBridge;
import ru.taska.security.tenant.RpcContextSecurity;
import ru.taska.security.tenant.TrustedRpcChannels;
import ru.taska.security.tenant.VerifiedTenantContext;

/** Thin signed adapters; the existing owning services retain all mutation and ACL decisions. */
@Service
public class TenantManagementClient implements AutoCloseable {
  private final ObjectProvider<RpcContextSecurity> security;
  private final ObjectProvider<ManagedRpcTrust> trust;
  private final ObjectProvider<TrustedRpcChannels> channels;
  private final GrpcClientProperties properties;
  private final String tenantHost, billingHost;
  private final int tenantPort, billingPort;
  private final Map<String, ManagedChannel> opened = new ConcurrentHashMap<>();

  public TenantManagementClient(
      ObjectProvider<RpcContextSecurity> security,
      ObjectProvider<ManagedRpcTrust> trust,
      ObjectProvider<TrustedRpcChannels> channels,
      GrpcClientProperties properties,
      @Value("${taska.rpc.trust.tenant-host:tenant-service}") String tenantHost,
      @Value("${taska.rpc.trust.tenant-port:9099}") int tenantPort,
      @Value("${taska.rpc.trust.billing-host:billing-service}") String billingHost,
      @Value("${taska.rpc.trust.billing-port:9100}") int billingPort) {
    this.security = security;
    this.trust = trust;
    this.channels = channels;
    this.properties = properties;
    this.tenantHost = tenantHost;
    this.tenantPort = tenantPort;
    this.billingHost = billingHost;
    this.billingPort = billingPort;
  }

  private RpcContextSecurity guard() {
    var result = security.getIfAvailable();
    if (result == null)
      throw Status.UNAVAILABLE.withDescription("Tenant RPC trust unavailable").asRuntimeException();
    return result;
  }

  private Channel channel(String audience) {
    return opened.computeIfAbsent(
        audience,
        name -> {
          var factory = channels.getIfAvailable();
          if (factory == null) throw Status.UNAVAILABLE.asRuntimeException();
          return switch (name) {
            case "tenant-service" -> factory.create(tenantHost, tenantPort, name);
            case "billing-service" -> factory.create(billingHost, billingPort, name);
            case "auth-service" ->
                factory.create(
                    properties.authService().host(), properties.authService().port(), name);
            case "project-service" ->
                factory.create(
                    properties.projectService().host(), properties.projectService().port(), name);
            case "issue-service" ->
                factory.create(
                    properties.issueService().host(), properties.issueService().port(), name);
            default -> throw new IllegalArgumentException("Unsupported RPC audience");
          };
        });
  }

  private static VerifiedTenantContext parent(GatewayContext c) {
    if (c.verified() == null) throw Status.UNAVAILABLE.asRuntimeException();
    return c.verified();
  }

  private static void global(GatewayContext c) {
    var p = parent(c);
    var claims = RpcContextBridge.details(p).getContext();
    if (p.tenantId() != null
        || claims.getCredentialKind() != CredentialKind.CREDENTIAL_KIND_WEB_GLOBAL
        || !claims.hasSessionId()) throw denied("SESSION_REQUIRED");
  }

  private static void tenant(GatewayContext c, UUID tenant, boolean ownGlobal) {
    var p = parent(c);
    if (p.tenantId() == null && ownGlobal) {
      global(c);
      return;
    }
    if (p.tenantId() == null) throw denied("TENANT_REQUIRED");
    if (!tenant.toString().equals(p.tenantId())) throw denied("TENANT_MISMATCH");
  }

  private static Set<String> scopes(GatewayContext c, boolean write, String globalScope) {
    var p = parent(c);
    if (p.tenantId() == null) return Set.of(globalScope);
    if (!write) return Set.of("read");
    return p.scopes().contains("read") ? Set.of("read", "write") : Set.of("write");
  }

  private <Q extends Message, R> Mono<R> call(
      GatewayContext c,
      String audience,
      String action,
      String rpc,
      Set<String> scopes,
      boolean tenantRequired,
      boolean write,
      Function<RequestContext, Q> request,
      BiFunction<Q, ClientInterceptor, Mono<R>> invoke) {
    return Mono.defer(
            () -> {
              var g = guard();
              var p = parent(c);
              if (!p.scopes().containsAll(scopes)) return Mono.error(denied("SCOPE_DENIED"));
              var q = request.apply(g.delegate(p, audience, action, scopes));
              return signed(
                  g, p, q, rpc, new RpcContextSecurity.Policy(tenantRequired, write), invoke);
            })
        .subscribeOn(reactor.core.scheduler.Schedulers.boundedElastic());
  }

  private <Q extends Message, R> Mono<R> signed(
      RpcContextSecurity g,
      VerifiedTenantContext p,
      Q q,
      String rpc,
      RpcContextSecurity.Policy policy,
      BiFunction<Q, ClientInterceptor, Mono<R>> invoke) {
    return g.sign(p, q, rpc, policy)
        .flatMap(
            assertion -> {
              var headers = new Metadata();
              headers.put(
                  Metadata.Key.of("x-taska-context", Metadata.ASCII_STRING_MARSHALLER), assertion);
              return invoke.apply(q, MetadataUtils.newAttachHeadersInterceptor(headers));
            });
  }

  private ReactorTenantServiceGrpc.ReactorTenantServiceStub tenants(ClientInterceptor auth) {
    return ReactorTenantServiceGrpc.newReactorStub(channel("tenant-service"))
        .withDeadlineAfter(10, TimeUnit.SECONDS)
        .withInterceptors(auth);
  }

  private ReactorAuthSessionServiceGrpc.ReactorAuthSessionServiceStub sessions() {
    return ReactorAuthSessionServiceGrpc.newReactorStub(channel("auth-service"))
        .withDeadlineAfter(10, TimeUnit.SECONDS);
  }

  public Mono<AccessSession> createSession(
      UUID tenant, MutationOptions mutation, GatewayContext c) {
    return Mono.defer(
        () -> {
          global(c);
          return call(
                  c,
                  "auth-service",
                  "createTenantSession",
                  AuthSessionServiceGrpc.getCreateTenantSessionMethod().getFullMethodName(),
                  Set.of("tenants:select"),
                  false,
                  true,
                  ctx ->
                      CreateTenantSessionRpcRequest.newBuilder()
                          .setContext(ctx)
                          .setMutation(mutation)
                          .setPayload(
                              TenantSelectionRequest.newBuilder().setTenantId(tenant.toString()))
                          .build(),
                  (q, a) -> sessions().withInterceptors(a).createTenantSession(q))
              .map(
                  r -> {
                    if (!r.hasTenantId() || !r.getTenantId().equals(tenant.toString()))
                      throw Status.UNAVAILABLE.asRuntimeException();
                    return r;
                  });
        });
  }

  public Mono<com.google.protobuf.Empty> revokeSession(
      UUID id, MutationOptions mutation, GatewayContext c) {
    return Mono.defer(
        () -> {
          global(c);
          return call(
              c,
              "auth-service",
              "revokeTenantSession",
              AuthSessionServiceGrpc.getRevokeTenantSessionMethod().getFullMethodName(),
              Set.of("tenants:select"),
              false,
              true,
              ctx ->
                  RevokeTenantSessionRpcRequest.newBuilder()
                      .setContext(ctx)
                      .setMutation(mutation)
                      .setSessionId(id.toString())
                      .build(),
              (q, a) -> sessions().withInterceptors(a).revokeTenantSession(q));
        });
  }

  public Mono<com.google.protobuf.Empty> revokeWebSession(MutationOptions mutation, GatewayContext c) {
    return Mono.defer(
        () -> {
          global(c);
          return call(
              c,
              "auth-service",
              "revokeWebSession",
              AuthSessionServiceGrpc.getRevokeWebSessionMethod().getFullMethodName(),
              Set.of("tenants:select"),
              false,
              true,
              ctx -> RevokeWebSessionRpcRequest.newBuilder()
                  .setContext(ctx).setMutation(mutation).build(),
              (q, a) -> sessions().withInterceptors(a).revokeWebSession(q));
        });
  }

  public Mono<AccessSession> refresh(String token, MutationOptions mutation) {
    return Mono.defer(
            () -> {
              guard();
              return sessions()
                  .refreshWebSession(
                      RefreshWebSessionRpcRequest.newBuilder()
                          .setMutation(mutation)
                          .setPayload(RefreshSessionRequest.newBuilder().setRefreshToken(token))
                          .build());
            })
        .subscribeOn(reactor.core.scheduler.Schedulers.boundedElastic());
  }

  public Mono<LoginResult> startWebSession(String email, String password, MutationOptions mutation) {
    return Mono.defer(() -> {
      guard();
      return sessions().startWebSession(StartWebSessionRpcRequest.newBuilder().setMutation(mutation)
          .setPayload(PasswordLoginRequest.newBuilder().setEmail(email).setPassword(password)).build());
    }).subscribeOn(reactor.core.scheduler.Schedulers.boundedElastic());
  }

  public Mono<AccessSession> verifyAdminMfa(UUID challenge, String code, MutationOptions mutation) {
    return Mono.defer(() -> {
      guard();
      return sessions().verifyAdminMfa(VerifyAdminMfaRpcRequest.newBuilder().setMutation(mutation)
          .setChallengeId(challenge.toString()).setPayload(MfaVerifyRequest.newBuilder().setCode(code)).build());
    }).subscribeOn(reactor.core.scheduler.Schedulers.boundedElastic());
  }

  public Mono<MfaChallenge> resendAdminMfa(UUID challenge, MutationOptions mutation) {
    return Mono.defer(() -> {
      guard();
      return sessions().resendAdminMfa(ResendAdminMfaRpcRequest.newBuilder()
          .setChallengeId(challenge.toString()).setMutation(mutation).build());
    }).subscribeOn(reactor.core.scheduler.Schedulers.boundedElastic());
  }

  public Mono<CreateTenantResponse> createTenant(
      String name, UUID plan, MutationOptions mutation, GatewayContext c) {
    return Mono.defer(
        () -> {
          global(c);
          return call(
              c,
              "tenant-service",
              "createTenant",
              TenantServiceGrpc.getCreateTenantMethod().getFullMethodName(),
              Set.of("tenants:create"),
              false,
              true,
              ctx ->
                  CreateTenantRpcRequest.newBuilder()
                      .setContext(ctx)
                      .setMutation(mutation)
                      .setPayload(
                          CreateTenantRequest.newBuilder()
                              .setName(name)
                              .setPlanVersionId(plan.toString()))
                      .build(),
              (q, a) -> tenants(a).createTenant(q));
        });
  }

  public Mono<Tenant> cancel(
      UUID id, boolean confirmed, MutationOptions mutation, GatewayContext c) {
    return Mono.defer(
        () -> {
          tenant(c, id, true);
          return call(
              c,
              "tenant-service",
              "cancelTenantCreation",
              TenantServiceGrpc.getCancelTenantCreationMethod().getFullMethodName(),
              scopes(c, true, "tenants:create"),
              false,
              true,
              ctx ->
                  CancelTenantCreationRpcRequest.newBuilder()
                      .setContext(ctx)
                      .setTenantId(id.toString())
                      .setMutation(mutation)
                      .setPayload(ConfirmedAction.newBuilder().setConfirmed(confirmed))
                      .build(),
              (q, a) -> tenants(a).cancelTenantCreation(q));
        });
  }

  public Mono<Operation> operation(UUID id, UUID operation, GatewayContext c) {
    return Mono.defer(
        () -> {
          tenant(c, id, true);
          return call(
              c,
              "tenant-service",
              "getTenantOperation",
              TenantServiceGrpc.getGetTenantOperationMethod().getFullMethodName(),
              scopes(c, false, "tenants:select"),
              false,
              false,
              ctx ->
                  GetTenantOperationRpcRequest.newBuilder()
                      .setContext(ctx)
                      .setTenantId(id.toString())
                      .setOperationId(operation.toString())
                      .build(),
              (q, a) -> tenants(a).getTenantOperation(q));
        });
  }

  public Mono<ru.taska.api.b2b.v1.TenantActivityPage> activity(
      UUID id, PageRequest page, UUID actor, java.util.List<String> kinds, GatewayContext c) {
    return Mono.defer(() -> {
      tenant(c,id,false);
      return call(c,"tenant-service","listTenantActivity",
          TenantServiceGrpc.getListTenantActivityMethod().getFullMethodName(),
          Set.of("read"),true,false,
          ctx -> {
            var q=ru.taska.api.b2b.v1.ListTenantActivityRpcRequest.newBuilder()
                .setContext(ctx).setTenantId(id.toString()).setPage(page).addAllKinds(kinds);
            if(actor!=null)q.setActorUserId(actor.toString());
            return q.build();
          },
          (q,auth)->tenants(auth).listTenantActivity(q));
    });
  }

  public Mono<InvitationPage> invitations(
      UUID id, PageRequest page, Set<Invitation.StateValue> states, GatewayContext c) {
    return Mono.defer(() -> {
      tenant(c, id, false);
      return call(c, "tenant-service", "listTenantInvitations",
          TenantServiceGrpc.getListTenantInvitationsMethod().getFullMethodName(),
          Set.of("read"), true, false,
          ctx -> {
            var request = ListTenantInvitationsRpcRequest.newBuilder().setContext(ctx)
                .setTenantId(id.toString()).setPage(page);
            if (states.size() == 1) {
              request.setState(states.iterator().next());
            } else if (!states.isEmpty()) {
              // Старый tenant-service отклонит фильтр, вместо выдачи всех приглашений.
              request.setState(Invitation.StateValue.STATE_UNSPECIFIED).addAllStates(states);
            }
            return request.build();
          },
          (q, auth) -> tenants(auth).listTenantInvitations(q));
    });
  }

  public Mono<Invitation> createInvitation(
      UUID id, CreateInvitationRequest body, MutationOptions mutation, GatewayContext c) {
    return Mono.defer(() -> {
      tenant(c, id, false);
      return call(c, "tenant-service", "createTenantInvitation",
          TenantServiceGrpc.getCreateTenantInvitationMethod().getFullMethodName(),
          scopes(c, true, ""), true, true,
          ctx -> CreateTenantInvitationRpcRequest.newBuilder().setContext(ctx)
              .setTenantId(id.toString()).setPayload(body).setMutation(mutation).build(),
          (q, auth) -> tenants(auth).createTenantInvitation(q));
    });
  }

  public Mono<Invitation> resendInvitation(
      UUID id, UUID invitation, MutationOptions mutation, GatewayContext context) {
    return mutateInvitation(id, invitation, mutation, context, "resendTenantInvitation",
        TenantServiceGrpc.getResendTenantInvitationMethod().getFullMethodName(),
        (request, auth) -> tenants(auth).resendTenantInvitation(request));
  }

  public Mono<Invitation> revokeInvitation(
      UUID id, UUID invitation, MutationOptions mutation, GatewayContext context) {
    return mutateInvitation(id, invitation, mutation, context, "revokeTenantInvitation",
        TenantServiceGrpc.getRevokeTenantInvitationMethod().getFullMethodName(),
        (request, auth) -> tenants(auth).revokeTenantInvitation(request));
  }

  private Mono<Invitation> mutateInvitation(UUID id, UUID invitation, MutationOptions mutation,
      GatewayContext context, String action, String rpc,
      BiFunction<MutateTenantInvitationRpcRequest, ClientInterceptor, Mono<Invitation>> invoke) {
    return Mono.defer(() -> {
      tenant(context, id, false);
      return call(context, "tenant-service", action, rpc, scopes(context, true, ""), true, true,
          claims -> MutateTenantInvitationRpcRequest.newBuilder().setContext(claims)
              .setTenantId(id.toString()).setInvitationId(invitation.toString()).setMutation(mutation)
              .build(), invoke);
    });
  }

  public Mono<Membership> role(
      UUID id,
      UUID user,
      ChangeMemberRoleRequest.RoleValue role,
      MutationOptions mutation,
      GatewayContext c) {
    return Mono.defer(
        () -> {
          tenant(c, id, false);
          return call(
              c,
              "tenant-service",
              "setTenantMemberRole",
              TenantServiceGrpc.getSetTenantMemberRoleMethod().getFullMethodName(),
              scopes(c, true, ""),
              true,
              true,
              ctx ->
                  SetTenantMemberRoleRpcRequest.newBuilder()
                      .setContext(ctx)
                      .setTenantId(id.toString())
                      .setUserId(user.toString())
                      .setMutation(mutation)
                      .setPayload(ChangeMemberRoleRequest.newBuilder().setRole(role))
                      .build(),
              (q, a) -> tenants(a).setTenantMemberRole(q));
        });
  }

  public Mono<Membership> state(
      UUID id,
      UUID user,
      ChangeMemberStateRequest.StateValue state,
      MutationOptions mutation,
      GatewayContext c) {
    return Mono.defer(
        () -> {
          tenant(c, id, false);
          return call(
              c,
              "tenant-service",
              "setTenantMemberState",
              TenantServiceGrpc.getSetTenantMemberStateMethod().getFullMethodName(),
              scopes(c, true, ""),
              true,
              true,
              ctx ->
                  SetTenantMemberStateRpcRequest.newBuilder()
                      .setContext(ctx)
                      .setTenantId(id.toString())
                      .setUserId(user.toString())
                      .setMutation(mutation)
                      .setPayload(ChangeMemberStateRequest.newBuilder().setState(state))
                      .build(),
              (q, a) -> tenants(a).setTenantMemberState(q));
        });
  }

  public Mono<Operation> remove(UUID id, UUID user, MutationOptions mutation, GatewayContext c) {
    return Mono.defer(
        () -> {
          tenant(c, id, false);
          return call(
              c,
              "tenant-service",
              "removeTenantMember",
              TenantServiceGrpc.getRemoveTenantMemberMethod().getFullMethodName(),
              scopes(c, true, ""),
              true,
              true,
              ctx ->
                  RemoveTenantMemberRpcRequest.newBuilder()
                      .setContext(ctx)
                      .setTenantId(id.toString())
                      .setUserId(user.toString())
                      .setMutation(mutation)
                      .build(),
              (q, a) -> tenants(a).removeTenantMember(q));
        });
  }

  public Mono<Operation> leave(
      UUID id, boolean confirmed, MutationOptions mutation, GatewayContext c) {
    return Mono.defer(
        () -> {
          tenant(c, id, false);
          return call(
              c,
              "tenant-service",
              "leaveTenant",
              TenantServiceGrpc.getLeaveTenantMethod().getFullMethodName(),
              scopes(c, true, ""),
              true,
              true,
              ctx ->
                  LeaveTenantRpcRequest.newBuilder()
                      .setContext(ctx)
                      .setTenantId(id.toString())
                      .setMutation(mutation)
                      .setPayload(ConfirmedAction.newBuilder().setConfirmed(confirmed))
                      .build(),
              (q, a) -> tenants(a).leaveTenant(q));
        });
  }

  public Mono<QuotaSnapshot> quotas(UUID id, GatewayContext c) {
    return Mono.defer(
        () -> {
          tenant(c, id, false);
          return call(
              c,
              "tenant-service",
              "getTenantQuotas",
              TenantServiceGrpc.getGetTenantQuotasMethod().getFullMethodName(),
              Set.of("read"),
              true,
              false,
              ctx ->
                  GetTenantQuotasRpcRequest.newBuilder()
                      .setContext(ctx)
                      .setTenantId(id.toString())
                      .build(),
              (q, a) -> tenants(a).getTenantQuotas(q));
        });
  }

  public Mono<QuotaUsage> projectQuota(UUID id, UUID project, GatewayContext c) {
    return Mono.defer(
        () -> {
          tenant(c, id, false);
          return call(
              c,
              "issue-service",
              "getProjectTaskQuota",
              ProjectQuotaReadServiceGrpc.getGetProjectTaskQuotaMethod().getFullMethodName(),
              Set.of("read"),
              true,
              false,
              ctx ->
                  GetProjectTaskQuotaRpcRequest.newBuilder()
                      .setContext(ctx)
                      .setTenantId(id.toString())
                      .setProjectId(project.toString())
                      .build(),
              (q, a) ->
                  ReactorProjectQuotaReadServiceGrpc.newReactorStub(channel("issue-service"))
                      .withDeadlineAfter(10, TimeUnit.SECONDS)
                      .withInterceptors(a)
                      .getProjectTaskQuota(q));
        });
  }

  public Mono<Refund> returnUnallocatedReceipt(UnallocatedReturnRequest payload,
      MutationOptions key, GatewayContext c) {
    return Mono.defer(() -> {
      global(c);
      return call(c, "billing-service", "returnUnallocatedReceipt",
          WireReceiptServiceGrpc.getReturnUnallocatedReceiptMethod().getFullMethodName(),
          Set.of("tenants:select"), false, true,
          ctx -> ReturnUnallocatedReceiptRpcRequest.newBuilder().setContext(ctx)
              .setPayload(payload).setMutation(key).build(),
          (q, auth) -> ReactorWireReceiptServiceGrpc.newReactorStub(channel("billing-service"))
             .withDeadlineAfter(15, TimeUnit.SECONDS).withInterceptors(auth).returnUnallocatedReceipt(q));
    });
  }

  public Mono<PaymentFactPage> listWireReceipts(PageRequest pageRequest, GatewayContext c) {
    return Mono.defer(() -> {
      global(c);
      return call(c, "billing-service", "listWireReceipts",
          WireReceiptServiceGrpc.getListWireReceiptsMethod().getFullMethodName(),
          Set.of("tenants:select"), false, false,
          ctx -> ListWireReceiptsRpcRequest.newBuilder().setContext(ctx).setPage(pageRequest).build(),
          (q, auth) -> ReactorWireReceiptServiceGrpc.newReactorStub(channel("billing-service"))
             .withDeadlineAfter(15, TimeUnit.SECONDS).withInterceptors(auth).listWireReceipts(q));
    });
  }

  public Mono<UnmatchedWireReceiptPage> listUnmatchedWireReceipts(PageRequest pageRequest, GatewayContext c) {
    return Mono.defer(() -> {
      global(c);
      return call(c, "billing-service", "listUnmatchedWireReceipts",
          WireReceiptServiceGrpc.getListUnmatchedWireReceiptsMethod().getFullMethodName(),
          Set.of("tenants:select"), false, false,
          ctx -> ListUnmatchedWireReceiptsRpcRequest.newBuilder().setContext(ctx).setPage(pageRequest).build(),
          (q, auth) -> ReactorWireReceiptServiceGrpc.newReactorStub(channel("billing-service"))
             .withDeadlineAfter(15, TimeUnit.SECONDS).withInterceptors(auth).listUnmatchedWireReceipts(q));
    });
  }

  public Mono<UnmatchedWireReceipt> recordUnmatchedWireReceipt(RecordUnmatchedWireReceiptRequest payload, MutationOptions key, GatewayContext c) {
    return Mono.defer(() -> {
      global(c);
      return call(c, "billing-service", "recordUnmatchedWireReceipt",
          WireReceiptServiceGrpc.getRecordUnmatchedWireReceiptMethod().getFullMethodName(),
          Set.of("tenants:select"), false, true,
          ctx -> RecordUnmatchedWireReceiptRpcRequest.newBuilder().setContext(ctx).setPayload(payload).setMutation(key).build(),
          (q, auth) -> ReactorWireReceiptServiceGrpc.newReactorStub(channel("billing-service"))
             .withDeadlineAfter(15, TimeUnit.SECONDS).withInterceptors(auth).recordUnmatchedWireReceipt(q));
    });
  }

  public Mono<PaymentFact> assignUnmatchedWireReceipt(UUID receipt, AssignUnmatchedWireReceiptRequest payload, MutationOptions key, GatewayContext c) {
    return Mono.defer(() -> {
      global(c);
      return call(c, "billing-service", "assignUnmatchedWireReceipt",
          WireReceiptServiceGrpc.getAssignUnmatchedWireReceiptMethod().getFullMethodName(),
          Set.of("tenants:select"), false, true,
          ctx -> AssignUnmatchedWireReceiptRpcRequest.newBuilder().setContext(ctx).setReceiptId(receipt.toString()).setPayload(payload).setMutation(key).build(),
          (q, auth) -> ReactorWireReceiptServiceGrpc.newReactorStub(channel("billing-service"))
             .withDeadlineAfter(15, TimeUnit.SECONDS).withInterceptors(auth).assignUnmatchedWireReceipt(q));
    });
  }

  public Mono<PaymentFact> recordWireReceipt(RecordWireReceiptRequest payload, MutationOptions key, GatewayContext c) {
    return Mono.defer(() -> {
      global(c);
      return call(c, "billing-service", "recordWireReceipt",
          WireReceiptServiceGrpc.getRecordWireReceiptMethod().getFullMethodName(),
          Set.of("tenants:select"), false, true,
          ctx -> RecordWireReceiptRpcRequest.newBuilder().setContext(ctx).setPayload(payload).setMutation(key).build(),
          (q, auth) -> ReactorWireReceiptServiceGrpc.newReactorStub(channel("billing-service"))
             .withDeadlineAfter(15, TimeUnit.SECONDS).withInterceptors(auth).recordWireReceipt(q));
    });
  }

  public Mono<WireReconciliationResult> confirmWireReceipt(UUID payment, ConfirmWireReceiptRequest payload, MutationOptions key, GatewayContext c) {
    return Mono.defer(() -> {
      global(c);
      return call(c, "billing-service", "confirmWireReceipt",
          WireReceiptServiceGrpc.getConfirmWireReceiptMethod().getFullMethodName(),
          Set.of("tenants:select"), false, true,
          ctx -> ConfirmWireReceiptRpcRequest.newBuilder().setContext(ctx).setPaymentId(payment.toString()).setPayload(payload).setMutation(key).build(),
          (q, auth) -> ReactorWireReceiptServiceGrpc.newReactorStub(channel("billing-service"))
             .withDeadlineAfter(15, TimeUnit.SECONDS).withInterceptors(auth).confirmWireReceipt(q));
    });
  }

  public Mono<FinancialEvidenceRefinement> appendWireEvidenceRefinement(UUID payment, FinancialEvidenceRefinementRequest payload, MutationOptions key, GatewayContext c) {
    return Mono.defer(() -> {
      global(c);
      return call(c, "billing-service", "appendWireEvidenceRefinement",
          WireReceiptServiceGrpc.getAppendWireEvidenceRefinementMethod().getFullMethodName(),
          Set.of("tenants:select"), false, true,
          ctx -> AppendWireEvidenceRefinementRpcRequest.newBuilder().setContext(ctx).setPaymentId(payment.toString()).setPayload(payload).setMutation(key).build(),
          (q, auth) -> ReactorWireReceiptServiceGrpc.newReactorStub(channel("billing-service"))
             .withDeadlineAfter(15, TimeUnit.SECONDS).withInterceptors(auth).appendWireEvidenceRefinement(q));
    });
  }

  public Mono<DisputePage> listDisputes(UUID id, UUID invoiceId, PageRequest page, GatewayContext c) {
    return Mono.defer(()->{
      tenant(c,id,false);
      return call(c,"billing-service","listDisputes",BillingServiceGrpc.getListDisputesMethod().getFullMethodName(),
          Set.of("read"),true,false,ctx->{
            var builder=ListDisputesRpcRequest.newBuilder().setContext(ctx).setTenantId(id.toString());
            if(invoiceId!=null) builder.setInvoiceId(invoiceId.toString()); builder.setPage(page);
            return builder.build();
          },(q,auth)->ReactorBillingServiceGrpc.newReactorStub(channel("billing-service"))
                .withDeadlineAfter(15,TimeUnit.SECONDS).withInterceptors(auth).listDisputes(q));
    });
  }

  public Mono<Dispute> recordDisputeOutcome(UUID id, UUID disputeId, DisputeOutcomeRequest payload, MutationOptions mutation, GatewayContext c) {
    return Mono.defer(()->{
      tenant(c,id,false);
      return call(c,"billing-service","recordDisputeOutcome",BillingServiceGrpc.getRecordDisputeOutcomeMethod().getFullMethodName(),
          scopes(c,true,""),true,true,ctx->{
            var builder=RecordDisputeOutcomeRpcRequest.newBuilder().setContext(ctx).setTenantId(id.toString());
            builder.setDisputeId(disputeId.toString()); builder.setMutation(mutation).setPayload(payload);
            return builder.build();
          },(q,auth)->ReactorBillingServiceGrpc.newReactorStub(channel("billing-service"))
                .withDeadlineAfter(15,TimeUnit.SECONDS).withInterceptors(auth).recordDisputeOutcome(q));
    });
  }

  public Mono<RefundPage> listRefunds(UUID id, UUID invoiceId, PageRequest page, GatewayContext c) {
    return Mono.defer(()->{
      tenant(c,id,false);
      return call(c,"billing-service","listRefunds",BillingServiceGrpc.getListRefundsMethod().getFullMethodName(),
          Set.of("read"),true,false,ctx->{
            var builder=ListRefundsRpcRequest.newBuilder().setContext(ctx).setTenantId(id.toString());
            if(invoiceId!=null) builder.setInvoiceId(invoiceId.toString()); builder.setPage(page);
            return builder.build();
          },(q,auth)->ReactorBillingServiceGrpc.newReactorStub(channel("billing-service"))
                .withDeadlineAfter(15,TimeUnit.SECONDS).withInterceptors(auth).listRefunds(q));
    });
  }

  public Mono<Refund> getRefund(UUID id, UUID refundId, GatewayContext c) {
    return Mono.defer(()->{
      tenant(c,id,false);
      return call(c,"billing-service","getRefund",BillingServiceGrpc.getGetRefundMethod().getFullMethodName(),
          Set.of("read"),true,false,ctx->{
            var builder=GetRefundRpcRequest.newBuilder().setContext(ctx).setTenantId(id.toString());
            builder.setRefundId(refundId.toString());
            return builder.build();
          },(q,auth)->ReactorBillingServiceGrpc.newReactorStub(channel("billing-service"))
                .withDeadlineAfter(15,TimeUnit.SECONDS).withInterceptors(auth).getRefund(q));
    });
  }

  public Mono<Refund> requestFullSubscriptionRefund(UUID id, RefundRequest payload, MutationOptions mutation, GatewayContext c) {
    return Mono.defer(()->{
      tenant(c,id,false);
      return call(c,"billing-service","requestFullSubscriptionRefund",BillingServiceGrpc.getRequestFullSubscriptionRefundMethod().getFullMethodName(),
          scopes(c,true,""),true,true,ctx->{
            var builder=RequestFullSubscriptionRefundRpcRequest.newBuilder().setContext(ctx).setTenantId(id.toString());
             builder.setMutation(mutation).setPayload(payload);
            return builder.build();
          },(q,auth)->ReactorBillingServiceGrpc.newReactorStub(channel("billing-service"))
                .withDeadlineAfter(15,TimeUnit.SECONDS).withInterceptors(auth).requestFullSubscriptionRefund(q));
    });
  }

  public Mono<Refund> decideRefund(UUID id, UUID refundId, RefundDecisionRequest payload, MutationOptions mutation, GatewayContext c) {
    return Mono.defer(()->{
      tenant(c,id,false);
      return call(c,"billing-service","decideRefund",BillingServiceGrpc.getDecideRefundMethod().getFullMethodName(),
          scopes(c,true,""),true,true,ctx->{
            var builder=DecideRefundRpcRequest.newBuilder().setContext(ctx).setTenantId(id.toString());
            builder.setRefundId(refundId.toString()); builder.setMutation(mutation).setPayload(payload);
            return builder.build();
          },(q,auth)->ReactorBillingServiceGrpc.newReactorStub(channel("billing-service"))
                .withDeadlineAfter(15,TimeUnit.SECONDS).withInterceptors(auth).decideRefund(q));
    });
  }

  public Mono<Refund> submitRefund(UUID id, UUID refundId, RefundSubmissionRequest payload, MutationOptions mutation, GatewayContext c) {
    return Mono.defer(()->{
      tenant(c,id,false);
      return call(c,"billing-service","submitRefund",BillingServiceGrpc.getSubmitRefundMethod().getFullMethodName(),
          scopes(c,true,""),true,true,ctx->{
            var builder=SubmitRefundRpcRequest.newBuilder().setContext(ctx).setTenantId(id.toString());
            builder.setRefundId(refundId.toString()); builder.setMutation(mutation).setPayload(payload);
            return builder.build();
          },(q,auth)->ReactorBillingServiceGrpc.newReactorStub(channel("billing-service"))
                .withDeadlineAfter(15,TimeUnit.SECONDS).withInterceptors(auth).submitRefund(q));
    });
  }

  public Mono<Refund> confirmRefund(UUID id, UUID refundId, RefundConfirmationRequest payload, MutationOptions mutation, GatewayContext c) {
    return Mono.defer(()->{
      tenant(c,id,false);
      return call(c,"billing-service","confirmRefund",BillingServiceGrpc.getConfirmRefundMethod().getFullMethodName(),
          scopes(c,true,""),true,true,ctx->{
            var builder=ConfirmRefundRpcRequest.newBuilder().setContext(ctx).setTenantId(id.toString());
            builder.setRefundId(refundId.toString()); builder.setMutation(mutation).setPayload(payload);
            return builder.build();
          },(q,auth)->ReactorBillingServiceGrpc.newReactorStub(channel("billing-service"))
                .withDeadlineAfter(15,TimeUnit.SECONDS).withInterceptors(auth).confirmRefund(q));
    });
  }

  public Mono<byte[]> invoiceDocument(UUID id, UUID invoice, GatewayContext c) {
    return Mono.defer(() -> {
      tenant(c, id, false);
      return call(c, "billing-service", "downloadInvoiceDocument",
          BillingServiceGrpc.getDownloadInvoiceDocumentMethod().getFullMethodName(),
          Set.of("read"), true, false,
          ctx -> ru.taska.api.b2b.v1.DownloadInvoiceDocumentRpcRequest.newBuilder()
              .setTenantId(id.toString()).setInvoiceId(invoice.toString()).setContext(ctx).build(),
          (q, auth) -> ReactorBillingServiceGrpc.newReactorStub(channel("billing-service"))
              .withDeadlineAfter(15, TimeUnit.SECONDS).withInterceptors(auth)
              .downloadInvoiceDocument(q).reduce(new InvoiceStream(), InvoiceStream::append)
              .map(InvoiceStream::finish));
    });
  }

  public Mono<SubscriptionPeriodPage> listSubscriptionPeriods(
      UUID id, PageRequest page, GatewayContext c) {
    return Mono.defer(
        () -> {
          tenant(c, id, false);
          return call(
              c,
              "billing-service",
              "listSubscriptionPeriods",
              BillingServiceGrpc.getListSubscriptionPeriodsMethod().getFullMethodName(),
              Set.of("read"),
              true,
              false,
              ctx ->
                  ListSubscriptionPeriodsRpcRequest.newBuilder()
                      .setContext(ctx)
                      .setTenantId(id.toString())
                      .setPage(page)
                      .build(),
              (q, auth) ->
                  ReactorBillingServiceGrpc.newReactorStub(channel("billing-service"))
                      .withDeadlineAfter(15, TimeUnit.SECONDS)
                      .withInterceptors(auth)
                      .listSubscriptionPeriods(q));
        });
  }

  public Mono<PlanChange> changeSubscriptionPlan(
      UUID id, ChangePlanRequest payload, MutationOptions mutation, GatewayContext c) {
    return Mono.defer(
        () -> {
          tenant(c, id, false);
          return call(
              c,
              "billing-service",
              "changeSubscriptionPlan",
              BillingServiceGrpc.getChangeSubscriptionPlanMethod().getFullMethodName(),
              scopes(c, true, ""),
              true,
              true,
              ctx ->
                  ChangeSubscriptionPlanRpcRequest.newBuilder()
                      .setContext(ctx)
                      .setTenantId(id.toString())
                      .setPayload(payload)
                      .setMutation(mutation)
                      .build(),
              (q, auth) ->
                  ReactorBillingServiceGrpc.newReactorStub(channel("billing-service"))
                      .withDeadlineAfter(15, TimeUnit.SECONDS)
                      .withInterceptors(auth)
                      .changeSubscriptionPlan(q));
        });
  }

  public Mono<Subscription> cancelSubscriptionRenewal(
      UUID id, ConfirmedAction payload, MutationOptions mutation, GatewayContext c) {
    return Mono.defer(
        () -> {
          tenant(c, id, false);
          return call(
              c,
              "billing-service",
              "cancelSubscriptionRenewal",
              BillingServiceGrpc.getCancelSubscriptionRenewalMethod().getFullMethodName(),
              scopes(c, true, ""),
              true,
              true,
              ctx ->
                  CancelSubscriptionRenewalRpcRequest.newBuilder()
                      .setContext(ctx)
                      .setTenantId(id.toString())
                      .setPayload(payload)
                      .setMutation(mutation)
                      .build(),
              (q, auth) ->
                  ReactorBillingServiceGrpc.newReactorStub(channel("billing-service"))
                      .withDeadlineAfter(15, TimeUnit.SECONDS)
                      .withInterceptors(auth)
                      .cancelSubscriptionRenewal(q));
        });
  }

  public Mono<Subscription> resumeSubscriptionRenewal(
      UUID id, MutationOptions mutation, GatewayContext c) {
    return Mono.defer(
        () -> {
          tenant(c, id, false);
          return call(
              c,
              "billing-service",
              "resumeSubscriptionRenewal",
              BillingServiceGrpc.getResumeSubscriptionRenewalMethod().getFullMethodName(),
              scopes(c, true, ""),
              true,
              true,
              ctx ->
                  ResumeSubscriptionRenewalRpcRequest.newBuilder()
                      .setContext(ctx)
                      .setTenantId(id.toString())
                      .setMutation(mutation)
                      .build(),
              (q, auth) ->
                  ReactorBillingServiceGrpc.newReactorStub(channel("billing-service"))
                      .withDeadlineAfter(15, TimeUnit.SECONDS)
                      .withInterceptors(auth)
                      .resumeSubscriptionRenewal(q));
        });
  }

  public Mono<ru.taska.api.b2b.v1.AutopayOptions> getAutopayOptions(UUID id, GatewayContext c) {
    return Mono.defer(() -> {
      tenant(c, id, false);
      return call(c, "billing-service", "getAutopayOptions", BillingServiceGrpc.getGetAutopayOptionsMethod().getFullMethodName(),
          scopes(c, false, ""), true, false,
          ctx -> ru.taska.api.b2b.v1.GetAutopayOptionsRpcRequest.newBuilder().setContext(ctx).setTenantId(id.toString()).build(),
          (q, auth) -> ReactorBillingServiceGrpc.newReactorStub(channel("billing-service"))
              .withDeadlineAfter(15, TimeUnit.SECONDS).withInterceptors(auth).getAutopayOptions(q));
    });
  }

  public Mono<ru.taska.api.b2b.v1.PaymentMethodSetup> createPaymentMethodSetup(UUID id,MutationOptions mutation, GatewayContext c) {
    return Mono.defer(() -> {
      tenant(c, id, false);
      return call(c, "billing-service", "createPaymentMethodSetup", BillingServiceGrpc.getCreatePaymentMethodSetupMethod().getFullMethodName(),
          scopes(c, true, ""), true, true,
          ctx -> ru.taska.api.b2b.v1.CreatePaymentMethodSetupRpcRequest.newBuilder().setContext(ctx).setTenantId(id.toString()).setMutation(mutation).build(),
          (q, auth) -> ReactorBillingServiceGrpc.newReactorStub(channel("billing-service"))
              .withDeadlineAfter(15, TimeUnit.SECONDS).withInterceptors(auth).createPaymentMethodSetup(q));
    });
  }

  public Mono<ru.taska.api.b2b.v1.AutopayPaymentMethod> confirmPaymentMethodSetup(UUID id,UUID setupId, GatewayContext c) {
    return Mono.defer(() -> {
      tenant(c, id, false);
      return call(c, "billing-service", "confirmPaymentMethodSetup", BillingServiceGrpc.getConfirmPaymentMethodSetupMethod().getFullMethodName(),
          scopes(c, true, ""), true, true,
          ctx -> ru.taska.api.b2b.v1.ConfirmPaymentMethodSetupRpcRequest.newBuilder().setContext(ctx).setTenantId(id.toString()).setSetupId(setupId.toString()).build(),
          (q, auth) -> ReactorBillingServiceGrpc.newReactorStub(channel("billing-service"))
              .withDeadlineAfter(15, TimeUnit.SECONDS).withInterceptors(auth).confirmPaymentMethodSetup(q));
    });
  }

  public Mono<ru.taska.api.b2b.v1.PaymentMethodRevocation> revokePaymentMethod(UUID id,UUID methodId, GatewayContext c) {
    return Mono.defer(() -> {
      tenant(c, id, false);
      return call(c, "billing-service", "revokePaymentMethod", BillingServiceGrpc.getRevokePaymentMethodMethod().getFullMethodName(),
          scopes(c, true, ""), true, true,
          ctx -> ru.taska.api.b2b.v1.RevokePaymentMethodRpcRequest.newBuilder().setContext(ctx).setTenantId(id.toString()).setPaymentMethodId(methodId.toString()).build(),
          (q, auth) -> ReactorBillingServiceGrpc.newReactorStub(channel("billing-service"))
              .withDeadlineAfter(15, TimeUnit.SECONDS).withInterceptors(auth).revokePaymentMethod(q));
    });
  }

  public Mono<AutopayMandate> setAutopayConsent(
      UUID id, AutopayConsentRequest payload, MutationOptions mutation, GatewayContext c) {
    return Mono.defer(
        () -> {
          tenant(c, id, false);
          return call(
              c,
              "billing-service",
              "setAutopayConsent",
              BillingServiceGrpc.getSetAutopayConsentMethod().getFullMethodName(),
              scopes(c, true, ""),
              true,
              true,
              ctx ->
                  SetAutopayConsentRpcRequest.newBuilder()
                      .setContext(ctx)
                      .setTenantId(id.toString())
                      .setPayload(payload)
                      .setMutation(mutation)
                      .build(),
              (q, auth) ->
                  ReactorBillingServiceGrpc.newReactorStub(channel("billing-service"))
                      .withDeadlineAfter(15, TimeUnit.SECONDS)
                      .withInterceptors(auth)
                      .setAutopayConsent(q));
        });
  }

  public Mono<InvoicePage> listInvoices(UUID id, PageRequest page, GatewayContext c) {
    return Mono.defer(
        () -> {
          tenant(c, id, false);
          return call(
              c,
              "billing-service",
              "listInvoices",
              BillingServiceGrpc.getListInvoicesMethod().getFullMethodName(),
              Set.of("read"),
              true,
              false,
              ctx ->
                  ListInvoicesRpcRequest.newBuilder()
                      .setContext(ctx)
                      .setTenantId(id.toString())
                      .setPage(page)
                      .build(),
              (q, auth) ->
                  ReactorBillingServiceGrpc.newReactorStub(channel("billing-service"))
                      .withDeadlineAfter(15, TimeUnit.SECONDS)
                      .withInterceptors(auth)
                      .listInvoices(q));
        });
  }

  public Mono<Invoice> createInvoice(
      UUID id, CreateInvoiceRequest payload, MutationOptions mutation, GatewayContext c) {
    return Mono.defer(
        () -> {
          tenant(c, id, false);
          return call(
              c,
              "billing-service",
              "createInvoice",
              BillingServiceGrpc.getCreateInvoiceMethod().getFullMethodName(),
              scopes(c, true, ""),
              true,
              true,
              ctx ->
                  CreateInvoiceRpcRequest.newBuilder()
                      .setContext(ctx)
                      .setTenantId(id.toString())
                      .setPayload(payload)
                      .setMutation(mutation)
                      .build(),
              (q, auth) ->
                  ReactorBillingServiceGrpc.newReactorStub(channel("billing-service"))
                      .withDeadlineAfter(15, TimeUnit.SECONDS)
                      .withInterceptors(auth)
                      .createInvoice(q));
        });
  }

  public Mono<Invoice> getInvoice(UUID id, UUID invoiceId, GatewayContext c) {
    return Mono.defer(
        () -> {
          tenant(c, id, false);
          return call(
              c,
              "billing-service",
              "getInvoice",
              BillingServiceGrpc.getGetInvoiceMethod().getFullMethodName(),
              Set.of("read"),
              true,
              false,
              ctx ->
                  GetInvoiceRpcRequest.newBuilder()
                      .setContext(ctx)
                      .setTenantId(id.toString())
                      .setInvoiceId(invoiceId.toString())
                      .build(),
              (q, auth) ->
                  ReactorBillingServiceGrpc.newReactorStub(channel("billing-service"))
                      .withDeadlineAfter(15, TimeUnit.SECONDS)
                      .withInterceptors(auth)
                      .getInvoice(q));
        });
  }

  public Mono<Checkout> createCheckout(
      UUID id,
      UUID invoiceId,
      CheckoutRequest payload,
      MutationOptions mutation,
      GatewayContext c) {
    return Mono.defer(
        () -> {
          tenant(c, id, false);
          return call(
              c,
              "billing-service",
              "createCheckout",
              BillingServiceGrpc.getCreateCheckoutMethod().getFullMethodName(),
              scopes(c, true, ""),
              true,
              true,
              ctx ->
                  CreateCheckoutRpcRequest.newBuilder()
                      .setContext(ctx)
                      .setTenantId(id.toString())
                      .setInvoiceId(invoiceId.toString())
                      .setPayload(payload)
                      .setMutation(mutation)
                      .build(),
              (q, auth) ->
                  ReactorBillingServiceGrpc.newReactorStub(channel("billing-service"))
                      .withDeadlineAfter(15, TimeUnit.SECONDS)
                      .withInterceptors(auth)
                      .createCheckout(q));
        });
  }

  public Mono<Checkout> getCheckout(UUID id, UUID checkoutId, GatewayContext c) {
    return Mono.defer(
        () -> {
          tenant(c, id, false);
          return call(
              c,
              "billing-service",
              "getCheckout",
              BillingServiceGrpc.getGetCheckoutMethod().getFullMethodName(),
              Set.of("read"),
              true,
              false,
              ctx ->
                  GetCheckoutRpcRequest.newBuilder()
                      .setContext(ctx)
                      .setTenantId(id.toString())
                      .setCheckoutId(checkoutId.toString())
                      .build(),
              (q, auth) ->
                  ReactorBillingServiceGrpc.newReactorStub(channel("billing-service"))
                      .withDeadlineAfter(15, TimeUnit.SECONDS)
                      .withInterceptors(auth)
                      .getCheckout(q));
        });
  }

  public Mono<BillingProfile> billingProfile(UUID id, GatewayContext c) {
    return Mono.defer(
        () -> {
          tenant(c, id, false);
          return call(
              c,
              "billing-service",
              "getBillingProfile",
              BillingServiceGrpc.getGetBillingProfileMethod().getFullMethodName(),
              Set.of("read"),
              true,
              false,
              ctx ->
                  GetBillingProfileRpcRequest.newBuilder()
                      .setContext(ctx)
                      .setTenantId(id.toString())
                      .build(),
              (q, auth) ->
                  ReactorBillingServiceGrpc.newReactorStub(channel("billing-service"))
                      .withDeadlineAfter(10, TimeUnit.SECONDS)
                      .withInterceptors(auth)
                      .getBillingProfile(q));
        });
  }

  public Mono<BillingProfile> putBillingProfile(UUID id, BuyerDetails buyer, MutationOptions mutation, GatewayContext c) {
    return Mono.defer(
        () -> {
          tenant(c, id, false);
          return call(
              c,
              "billing-service",
              "putBillingProfile",
              BillingServiceGrpc.getPutBillingProfileMethod().getFullMethodName(),
              scopes(c, true, ""),
              true,
              true,
              ctx ->
                  PutBillingProfileRpcRequest.newBuilder()
                      .setContext(ctx)
                      .setTenantId(id.toString())
                      .setBuyer(buyer)
                      .setMutation(mutation)
                      .build(),
              (q, auth) ->
                  ReactorBillingServiceGrpc.newReactorStub(channel("billing-service"))
                      .withDeadlineAfter(10, TimeUnit.SECONDS)
                      .withInterceptors(auth)
                      .putBillingProfile(q));
        });
  }

  public Mono<Subscription> subscription(UUID id, GatewayContext c) {
    return Mono.defer(
        () -> {
          tenant(c, id, false);
          return call(
              c,
              "billing-service",
              "getSubscription",
              BillingServiceGrpc.getGetSubscriptionMethod().getFullMethodName(),
              Set.of("read"),
              true,
              false,
              ctx ->
                  GetSubscriptionRpcRequest.newBuilder()
                      .setContext(ctx)
                      .setTenantId(id.toString())
                      .build(),
              (q, auth) ->
                  ReactorBillingServiceGrpc.newReactorStub(channel("billing-service"))
                      .withDeadlineAfter(10, TimeUnit.SECONDS)
                      .withInterceptors(auth)
                      .getSubscription(q));
        });
  }

  public Mono<Entitlement> entitlement(UUID id, GatewayContext c) {
    return Mono.defer(
        () -> {
          tenant(c, id, false);
          return call(
              c,
              "billing-service",
              "getEntitlement",
              BillingServiceGrpc.getGetEntitlementMethod().getFullMethodName(),
              Set.of("read"),
              true,
              false,
              ctx ->
                  GetEntitlementRpcRequest.newBuilder()
                      .setContext(ctx)
                      .setTenantId(id.toString())
                      .build(),
              (q, a) ->
                  ReactorBillingServiceGrpc.newReactorStub(channel("billing-service"))
                      .withDeadlineAfter(10, TimeUnit.SECONDS)
                      .withInterceptors(a)
                      .getEntitlement(q));
        });
  }

  public Mono<PlanVersionPage> plans(String cursor, int limit) {
    return Mono.defer(
            () -> {
              if (limit < 1
                  || limit > 100
                  || (cursor != null && (cursor.isEmpty() || cursor.length() > 2048)))
                return Mono.error(
                    new ru.taska.exception.DomainException(
                        ru.taska.exception.DomainStatus.INVALID_ARGUMENT,
                        "VALIDATION_FAILED",
                        Map.of("code", "VALIDATION_FAILED")));
              var g = guard();
              var managed = trust.getIfAvailable();
              if (managed == null) return Mono.error(Status.UNAVAILABLE.asRuntimeException());
              var rpc = BillingServiceGrpc.getListBillingPlansMethod().getFullMethodName();
              var policy = new RpcContextSecurity.Policy(false, false);
              var page = PageRequest.newBuilder().setLimit(limit);
              if (cursor != null) page.setCursor(cursor);
              return new ManagedServiceContexts("api-gateway", managed, g)
                  .authorize(
                      "billing",
                      "billing-service",
                      rpc,
                      "listBillingPlans",
                      null,
                      Set.of("read"),
                      policy)
                  .flatMap(
                      p ->
                          signed(
                              g,
                              p,
                              ListBillingPlansRpcRequest.newBuilder()
                                  .setContext(RpcContextBridge.details(p))
                                  .setPage(page)
                                  .build(),
                              rpc,
                              policy,
                              (q, a) ->
                                  ReactorBillingServiceGrpc.newReactorStub(
                                          channel("billing-service"))
                                      .withDeadlineAfter(10, TimeUnit.SECONDS)
                                      .withInterceptors(a)
                                      .listBillingPlans(q)));
            })
        .subscribeOn(reactor.core.scheduler.Schedulers.boundedElastic());
  }

  private static StatusRuntimeException denied(String code) {
    return Status.PERMISSION_DENIED
        .withDescription(code)
        .asRuntimeException(mapper.GrpcErrorDetails.encode(Map.of("code", code)));
  }

  @Override
  public void close() {
    opened.values().forEach(ManagedChannel::shutdownNow);
  }

  private void ownAccount(GatewayContext c) {
    var q = RpcContextBridge.details(parent(c)).getContext();
    if (!q.hasSessionId()
        || !Set.of(
                CredentialKind.CREDENTIAL_KIND_WEB_GLOBAL,
                CredentialKind.CREDENTIAL_KIND_WEB_TENANT)
            .contains(q.getCredentialKind())) throw denied("SESSION_REQUIRED");
  }

  private static Set<String> accountManagementScope(GatewayContext c) {
    var p = parent(c);
    if (p.tenantId() != null) throw denied("SCOPE_DENIED");
    var claims = RpcContextBridge.details(p).getContext();
    return switch (claims.getCredentialKind()) {
      case CREDENTIAL_KIND_WEB_GLOBAL -> Set.of("account:write");
      case CREDENTIAL_KIND_ADMIN_PAT, CREDENTIAL_KIND_ADMIN_OAUTH -> Set.of("accounts:manage");
      default -> throw denied("SCOPE_DENIED");
    };
  }

  public Mono<AdminAccount> getGlobalAccount(UUID user, GatewayContext c) {
    return Mono.defer(() -> call(c, "auth-service", "getGlobalAccount",
        AdminUserManagementServiceGrpc.getGetGlobalAccountMethod().getFullMethodName(),
        accountManagementScope(c), false, false,
        ctx -> GetGlobalAccountRpcRequest.newBuilder().setContext(ctx).setUserId(user.toString()).build(),
        (q, auth) -> ReactorAdminUserManagementServiceGrpc.newReactorStub(channel("auth-service"))
            .withDeadlineAfter(10, TimeUnit.SECONDS).withInterceptors(auth).getGlobalAccount(q)));
  }

  public Mono<AdminAccount> changeGlobalAccount(UUID user, AdminAccountRequest payload,
      MutationOptions mutation, GatewayContext c) {
    return Mono.defer(() -> call(c, "auth-service", "changeGlobalAccount",
        AdminUserManagementServiceGrpc.getChangeGlobalAccountMethod().getFullMethodName(),
        accountManagementScope(c), false, true,
        ctx -> ChangeGlobalAccountRpcRequest.newBuilder().setContext(ctx).setUserId(user.toString())
            .setPayload(payload).setMutation(mutation).build(),
        (q, auth) -> ReactorAdminUserManagementServiceGrpc.newReactorStub(channel("auth-service"))
            .withDeadlineAfter(10, TimeUnit.SECONDS).withInterceptors(auth).changeGlobalAccount(q)));
  }

  public Mono<ru.taska.api.b2b.v1.Operation> adminDeleteAccount(
      UUID user,
      ru.taska.api.b2b.v1.AdminDeleteAccountRequest payload,
      MutationOptions mutation,
      GatewayContext c) {
    return Mono.defer(
        () ->
            call(
                c,
                "auth-service",
                "adminDeleteAccount",
                AdminUserManagementServiceGrpc.getAdminDeleteAccountMethod().getFullMethodName(),
                accountManagementScope(c),
                false,
                true,
                ctx ->
                    ru.taska.api.b2b.v1.AdminDeleteAccountRpcRequest.newBuilder()
                        .setContext(ctx)
                        .setUserId(user.toString())
                        .setPayload(payload)
                        .setMutation(mutation)
                        .build(),
                (q, auth) ->
                    ReactorAdminUserManagementServiceGrpc.newReactorStub(channel("auth-service"))
                        .withDeadlineAfter(10, TimeUnit.SECONDS)
                        .withInterceptors(auth)
                        .adminDeleteAccount(q)));
  }

  public Mono<EmailChangeChallenge> startEmailChange(
      String email, String password, String ip, MutationOptions mutation, GatewayContext c) {
    return Mono.defer(
        () -> {
          ownAccount(c);
          return call(
              c,
              "auth-service",
              "requestAccountEmailChange",
              AccountEmailChangeServiceGrpc.getStartMethod().getFullMethodName(),
              scopes(c, true, "account:write"),
              false,
              true,
              ctx ->
                  StartEmailChangeRequest.newBuilder()
                      .setContext(ctx)
                      .setNewEmail(email)
                      .setCurrentPassword(password)
                      .setClientAddress(ip)
                      .setMutation(mutation)
                      .build(),
              (q, auth) ->
                  ReactorAccountEmailChangeServiceGrpc.newReactorStub(channel("auth-service"))
                      .withDeadlineAfter(10, TimeUnit.SECONDS)
                      .withInterceptors(auth)
                      .start(q));
        });
  }

  public Mono<Void> confirmEmailChange(
      String id, String code, MutationOptions mutation, GatewayContext c) {
    return Mono.defer(
            () -> {
              ownAccount(c);
              return call(
                  c,
                  "auth-service",
                  "confirmAccountEmailChange",
                  AccountEmailChangeServiceGrpc.getConfirmMethod().getFullMethodName(),
                  scopes(c, true, "account:write"),
                  false,
                  true,
                  ctx ->
                      ConfirmEmailChangeRequest.newBuilder()
                          .setContext(ctx)
                          .setChallengeId(id)
                          .setCode(code)
                          .setMutation(mutation)
                          .build(),
                  (q, auth) ->
                      ReactorAccountEmailChangeServiceGrpc.newReactorStub(channel("auth-service"))
                          .withDeadlineAfter(10, TimeUnit.SECONDS)
                          .withInterceptors(auth)
                          .confirm(q));
            })
        .then();
  }

  public Mono<EmailChangeChallenge> resendEmailChange(
      String id, MutationOptions mutation, GatewayContext c) {
    return Mono.defer(
        () -> {
          ownAccount(c);
          return call(
              c,
              "auth-service",
              "resendAccountEmailChange",
              AccountEmailChangeServiceGrpc.getResendMethod().getFullMethodName(),
              scopes(c, true, "account:write"),
              false,
              true,
              ctx ->
                  ResendEmailChangeRequest.newBuilder()
                      .setContext(ctx)
                      .setChallengeId(id)
                      .setMutation(mutation)
                      .build(),
              (q, auth) ->
                  ReactorAccountEmailChangeServiceGrpc.newReactorStub(channel("auth-service"))
                      .withDeadlineAfter(10, TimeUnit.SECONDS)
                      .withInterceptors(auth)
                      .resend(q));
        });
  }

  public Mono<ConfirmationChallenge> createTenantDeletionChallenge(UUID id,DeletionChallengeRequest body,MutationOptions mutation,GatewayContext c){
    tenant(c,id,false);
    return call(c,"tenant-service","createTenantDeletionChallenge",
        TenantServiceGrpc.getCreateTenantDeletionChallengeMethod().getFullMethodName(),
        scopes(c,true,""),true,true,ctx -> CreateTenantDeletionChallengeRpcRequest.newBuilder().setContext(ctx)
           .setTenantId(id.toString()).setPayload(body).setMutation(mutation).build(),
        (q,auth) -> tenants(auth).createTenantDeletionChallenge(q));
  }

  public Mono<Operation> deleteTenant(UUID id,DeleteTenantRequest body,MutationOptions mutation,GatewayContext c){
    tenant(c,id,false);
    return call(c,"tenant-service","deleteTenant",
        TenantServiceGrpc.getDeleteTenantMethod().getFullMethodName(),
        scopes(c,true,""),true,true,ctx -> DeleteTenantRpcRequest.newBuilder().setContext(ctx)
           .setTenantId(id.toString()).setPayload(body).setMutation(mutation).build(),
        (q,auth) -> tenants(auth).deleteTenant(q));
  }

  public Mono<Export> createExport(UUID tenantId, ExportRequest payload, MutationOptions mutation, GatewayContext c) {
    tenant(c,tenantId,false);
    return call(c,"tenant-service","createTenantExport",
        TenantServiceGrpc.getCreateTenantExportMethod().getFullMethodName(),scopes(c,true,""),true,true,
        ctx -> CreateTenantExportRpcRequest.newBuilder().setContext(ctx).setTenantId(tenantId.toString())
           .setPayload(payload).setMutation(mutation).build(), (q,auth) -> tenants(auth).createTenantExport(q));
  }

  public Mono<Export> getExport(UUID tenantId, UUID id, GatewayContext c) {
    tenant(c,tenantId,false);
    return call(c,"tenant-service","getTenantExport",
        TenantServiceGrpc.getGetTenantExportMethod().getFullMethodName(),scopes(c,false,""),true,false,
        ctx -> GetTenantExportRpcRequest.newBuilder().setContext(ctx).setTenantId(tenantId.toString())
           .setExportId(id.toString()).build(), (q,auth) -> tenants(auth).getTenantExport(q));
  }

  public reactor.core.publisher.Flux<ExportDownloadChunk> downloadExport(UUID tenantId, UUID id, GatewayContext c) {
    return reactor.core.publisher.Flux.defer(() -> {
      tenant(c,tenantId,false);
      var g=guard();
      var p=parent(c);
      if(!p.scopes().contains("read")) throw denied("SCOPE_DENIED");
      var q=DownloadTenantExportRpcRequest.newBuilder()
          .setContext(g.delegate(p,"tenant-service","downloadTenantExport",Set.of("read")))
          .setTenantId(tenantId.toString()).setExportId(id.toString()).build();
      return g.sign(p,q,TenantServiceGrpc.getDownloadTenantExportMethod().getFullMethodName(),
          new RpcContextSecurity.Policy(true,false)).flatMapMany(assertion -> {
            var headers=new Metadata();
            headers.put(Metadata.Key.of("x-taska-context",Metadata.ASCII_STRING_MARSHALLER),assertion);
            return tenants(MetadataUtils.newAttachHeadersInterceptor(headers))
                .withDeadlineAfter(90,TimeUnit.SECONDS).downloadTenantExport(q);
          });
    }).subscribeOn(reactor.core.scheduler.Schedulers.boundedElastic());
  }
}
