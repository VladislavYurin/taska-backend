package ru.taska.controller;

import ru.taska.api.b2b.v1.ExportRequest;
import com.google.protobuf.Message;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.DeleteTenantRequest;
import ru.taska.api.b2b.v1.DeletionChallengeRequest;
import ru.taska.api.b2b.v1.ChangeMemberRoleRequest;
import ru.taska.api.b2b.v1.ChangeMemberStateRequest;
import ru.taska.api.b2b.v1.CreateInvitationRequest;
import ru.taska.api.b2b.v1.Invitation;
import ru.taska.api.b2b.v1.ProjectGrant;
import ru.taska.domain.EndpointSecurity;
import ru.taska.domain.GatewayContext;
import ru.taska.filter.GatewayRequestExecutor;
import ru.taska.service.TenantManagementClient;
import ru.taska.service.TenantRestViews;

/** Публичные операции компаний, участников, приглашений, подписок и веб-сессий. */
@RestController
public class TenantManagementController {
  private final GatewayRequestExecutor executor;
  private final TenantManagementClient client;

  public TenantManagementController(
      GatewayRequestExecutor executor, TenantManagementClient client) {
    this.executor = executor;
    this.client = client;
  }

  private Mono<ResponseEntity<Object>> response(
      ServerWebExchange e,
      int status,
      EndpointSecurity security,
      Function<GatewayContext, Mono<? extends Message>> call) {
    e.getResponse().getHeaders().setCacheControl("private, no-store");
    return executor
        .execute(e, security, c -> call.apply(c).map(TenantRestViews::rest))
        .map(body -> ResponseEntity.status(status).body(body));
  }

  @PostMapping("/api/v1/auth/tenant-sessions")
  public Mono<ResponseEntity<Object>> createSession(ServerWebExchange e) {
    return response(
        e,
        201,
        EndpointSecurity.PROTECTED,
        c -> {
          var mutation = TenantRestInput.mutation(e, false);
          return TenantRestInput.body(e, Set.of("tenantId"))
              .flatMap(
                  b ->
                      client.createSession(
                          TenantRestInput.uuid(TenantRestInput.text(b, "tenantId", 36), "tenantId"),
                          mutation,
                          c));
        });
  }

  @DeleteMapping("/api/v1/auth/tenant-sessions/{sessionId}")
  public Mono<ResponseEntity<Void>> revokeSession(
      @PathVariable UUID sessionId, ServerWebExchange e) {
    e.getResponse().getHeaders().setCacheControl("private, no-store");
    return executor
        .execute(
            e,
            EndpointSecurity.PROTECTED,
            c -> client.revokeSession(sessionId, TenantRestInput.mutation(e, false), c))
        .thenReturn(ResponseEntity.noContent().build());
  }

  @DeleteMapping("/api/v1/auth/web-sessions/current")
  public Mono<ResponseEntity<Void>> revokeWebSession(ServerWebExchange e) {
    e.getResponse().getHeaders().setCacheControl("private, no-store");
    return executor
        .execute(
            e,
            EndpointSecurity.PROTECTED,
            c -> client.revokeWebSession(TenantRestInput.mutation(e, false), c))
        .thenReturn(ResponseEntity.noContent().build());
  }

  @PostMapping("/api/v1/auth/web-sessions/refresh")
  public Mono<ResponseEntity<Object>> refresh(ServerWebExchange e) {
    return response(
        e,
        200,
        EndpointSecurity.PUBLIC,
        c -> {
          var mutation = TenantRestInput.mutation(e, false);
          return TenantRestInput.body(e, Set.of("refreshToken"))
              .flatMap(b -> client.refresh(TenantRestInput.text(b, "refreshToken", 512), mutation));
        });
  }

  @PostMapping("/api/v1/auth/web-sessions")
  public Mono<ResponseEntity<Object>> startWebSession(ServerWebExchange e) {
    return response(e, 200, EndpointSecurity.PUBLIC, c -> {
      var mutation = TenantRestInput.mutation(e, false);
      return TenantRestInput.body(e, Set.of("email", "password")).flatMap(body ->
          client.startWebSession(TenantRestInput.text(body, "email", 320),
              TenantRestInput.text(body, "password", 128), mutation));
    });
  }

  @PostMapping("/api/v1/auth/mfa/challenges/{challengeId}/verify")
  public Mono<ResponseEntity<Object>> verifyAdminMfa(@PathVariable UUID challengeId, ServerWebExchange e) {
    return response(e, 200, EndpointSecurity.PUBLIC, c -> {
      var mutation = TenantRestInput.mutation(e, false);
      return TenantRestInput.body(e, Set.of("code")).flatMap(body ->
          client.verifyAdminMfa(challengeId, TenantRestInput.text(body, "code", 8), mutation));
    });
  }

  @PostMapping("/api/v1/auth/mfa/challenges/{challengeId}/resend")
  public Mono<ResponseEntity<Object>> resendAdminMfa(@PathVariable UUID challengeId, ServerWebExchange e) {
    return response(e, 200, EndpointSecurity.PUBLIC,
        c -> client.resendAdminMfa(challengeId, TenantRestInput.mutation(e, false)));
  }

  @PostMapping("/api/v1/tenants")
  public Mono<ResponseEntity<Object>> createTenant(ServerWebExchange e) {
    return response(
        e,
        202,
        EndpointSecurity.PROTECTED,
        c -> {
          var mutation = TenantRestInput.mutation(e, false);
          return TenantRestInput.body(e, Set.of("name", "planVersionId"))
              .flatMap(
                  b ->
                      client.createTenant(
                          TenantRestInput.text(b, "name", 240),
                          TenantRestInput.uuid(
                              TenantRestInput.text(b, "planVersionId", 36), "planVersionId"),
                          mutation,
                          c));
        });
  }

  @PostMapping("/api/v1/tenants/{tenantId}/cancel-creation")
  public Mono<ResponseEntity<Object>> cancel(@PathVariable UUID tenantId, ServerWebExchange e) {
    return response(
        e,
        200,
        EndpointSecurity.PROTECTED,
        c -> {
          var mutation = TenantRestInput.mutation(e, true);
          return TenantRestInput.body(e, Set.of("confirmed"))
              .flatMap(b -> client.cancel(tenantId, TenantRestInput.confirmed(b), mutation, c));
        });
  }

  @GetMapping("/api/v1/tenants/{tenantId}/invitations")
  public Mono<ResponseEntity<Object>> invitations(
      @PathVariable UUID tenantId,
      @RequestParam(required = false) String cursor,
      @RequestParam(required = false, defaultValue = "50") int limit,
      ServerWebExchange e) {
    return response(e, 200, EndpointSecurity.PROTECTED,
        c -> {
          var values = e.getRequest().getQueryParams().getOrDefault("state", List.of());
          var states = EnumSet.noneOf(Invitation.StateValue.class);
          for (String value : values) {
            if (value == null) throw TenantRestInput.invalid("state");
            var state = switch (value) {
              case "PENDING" -> Invitation.StateValue.STATE_PENDING;
              case "EXPIRED" -> Invitation.StateValue.STATE_EXPIRED;
              default -> throw TenantRestInput.invalid("state");
            };
            if (!states.add(state)) throw TenantRestInput.invalid("state");
          }
          return client.invitations(tenantId, TenantRestInput.page(cursor, limit), states, c);
        });
  }

  @PostMapping("/api/v1/tenants/{tenantId}/invitations")
  public Mono<ResponseEntity<Object>> createInvitation(@PathVariable UUID tenantId, ServerWebExchange e) {
    return response(e, 201, EndpointSecurity.PROTECTED, c -> {
      var mutation = TenantRestInput.mutation(e, false);
      return TenantRestInput.body(e, Set.of("email", "role", "projectGrants")).flatMap(b -> {
        var role = switch (TenantRestInput.text(b, "role", 32)) {
          case "MEMBER" -> CreateInvitationRequest.RoleValue.ROLE_MEMBER;
          case "TENANT_ADMIN" -> CreateInvitationRequest.RoleValue.ROLE_TENANT_ADMIN;
          default -> throw TenantRestInput.invalid("role");
        };
        var array = b.get("projectGrants");
        if (!array.isArray() || array.size() > 100) throw TenantRestInput.invalid("projectGrants");
        var grants = new ArrayList<ProjectGrant>();
        for (var item : array) {
          if (!item.isObject() || item.size() != 2) throw TenantRestInput.invalid("projectGrants");
          UUID project = TenantRestInput.uuid(TenantRestInput.text(item, "projectId", 36), "projectId");
          var projectRole = switch (TenantRestInput.text(item, "role", 32)) {
            case "ADMIN" -> ProjectGrant.RoleValue.ROLE_ADMIN;
            case "MEMBER" -> ProjectGrant.RoleValue.ROLE_MEMBER;
            case "VIEWER" -> ProjectGrant.RoleValue.ROLE_VIEWER;
            default -> throw TenantRestInput.invalid("projectGrants.role");
          };
          grants.add(ProjectGrant.newBuilder().setProjectId(project.toString()).setRole(projectRole).build());
        }
        var body = CreateInvitationRequest.newBuilder().setEmail(TenantRestInput.text(b, "email", 254))
            .setRole(role).addAllProjectGrants(grants).build();
        return client.createInvitation(tenantId, body, mutation, c);
      });
    });
  }

  @PostMapping("/api/v1/tenants/{tenantId}/invitations/{invitationId}/resend")
  public Mono<ResponseEntity<Object>> resendInvitation(
      @PathVariable UUID tenantId, @PathVariable UUID invitationId, ServerWebExchange exchange) {
    return response(exchange, 200, EndpointSecurity.PROTECTED,
        context -> client.resendInvitation(tenantId, invitationId,
            TenantRestInput.mutation(exchange, false), context));
  }

  @DeleteMapping("/api/v1/tenants/{tenantId}/invitations/{invitationId}")
  public Mono<ResponseEntity<Void>> revokeInvitation(
      @PathVariable UUID tenantId, @PathVariable UUID invitationId, ServerWebExchange exchange) {
    exchange.getResponse().getHeaders().setCacheControl("private, no-store");
    return executor.execute(exchange, EndpointSecurity.PROTECTED,
            context -> client.revokeInvitation(tenantId, invitationId,
                TenantRestInput.mutation(exchange, true), context))
        .thenReturn(ResponseEntity.noContent().build());
  }

  @PatchMapping("/api/v1/tenants/{tenantId}/members/{userId}/role")
  public Mono<ResponseEntity<Object>> role(
      @PathVariable UUID tenantId, @PathVariable UUID userId, ServerWebExchange e) {
    return response(
        e,
        200,
        EndpointSecurity.PROTECTED,
        c -> {
          var mutation = TenantRestInput.mutation(e, true);
          return TenantRestInput.body(e, Set.of("role"))
              .flatMap(
                  b -> {
                    var role =
                        switch (TenantRestInput.text(b, "role", 32)) {
                          case "MEMBER" -> ChangeMemberRoleRequest.RoleValue.ROLE_MEMBER;
                          case "TENANT_ADMIN" ->
                              ChangeMemberRoleRequest.RoleValue.ROLE_TENANT_ADMIN;
                          default -> throw TenantRestInput.invalid("role");
                        };
                    return client.role(tenantId, userId, role, mutation, c);
                  });
        });
  }

  @PatchMapping("/api/v1/tenants/{tenantId}/members/{userId}/state")
  public Mono<ResponseEntity<Object>> state(
      @PathVariable UUID tenantId, @PathVariable UUID userId, ServerWebExchange e) {
    return response(
        e,
        200,
        EndpointSecurity.PROTECTED,
        c -> {
          var mutation = TenantRestInput.mutation(e, true);
          return TenantRestInput.body(e, Set.of("state"))
              .flatMap(
                  b -> {
                    var state =
                        switch (TenantRestInput.text(b, "state", 32)) {
                          case "ACTIVE" -> ChangeMemberStateRequest.StateValue.STATE_ACTIVE;
                          case "SUSPENDED" -> ChangeMemberStateRequest.StateValue.STATE_SUSPENDED;
                          default -> throw TenantRestInput.invalid("state");
                        };
                    return client.state(tenantId, userId, state, mutation, c);
                  });
        });
  }

  @DeleteMapping("/api/v1/tenants/{tenantId}/members/{userId}")
  public Mono<ResponseEntity<Object>> remove(
      @PathVariable UUID tenantId, @PathVariable UUID userId, ServerWebExchange e) {
    return response(
        e,
        202,
        EndpointSecurity.PROTECTED,
        c -> client.remove(tenantId, userId, TenantRestInput.mutation(e, true), c));
  }

  @PostMapping("/api/v1/tenants/{tenantId}/leave")
  public Mono<ResponseEntity<Object>> leave(@PathVariable UUID tenantId, ServerWebExchange e) {
    return response(
        e,
        202,
        EndpointSecurity.PROTECTED,
        c -> {
          var mutation = TenantRestInput.mutation(e, false);
          return TenantRestInput.body(e, Set.of("confirmed"))
              .flatMap(b -> client.leave(tenantId, TenantRestInput.confirmed(b), mutation, c));
        });
  }

  @GetMapping("/api/v1/tenants/{tenantId}/quotas")
  public Mono<ResponseEntity<Object>> quotas(@PathVariable UUID tenantId, ServerWebExchange e) {
    return response(e, 200, EndpointSecurity.PROTECTED, c -> client.quotas(tenantId, c));
  }

  @GetMapping("/api/v1/tenants/{tenantId}/projects/{projectId}/task-quota")
  public Mono<ResponseEntity<Object>> projectQuota(
      @PathVariable UUID tenantId, @PathVariable UUID projectId, ServerWebExchange e) {
    return response(
        e, 200, EndpointSecurity.PROTECTED, c -> client.projectQuota(tenantId, projectId, c));
  }

  private static final String REFUNDS="/api/v1/tenants/{tenantId}/billing/refunds";
  private static final String ADMIN_REFUND="/api/v1/admin/tenants/{tenantId}/refunds/{refundId}";

  @GetMapping("/api/v1/tenants/{tenantId}/billing/disputes")
  public Mono<ResponseEntity<Object>> listDisputes(@PathVariable UUID tenantId,
      @RequestParam(required=false) UUID invoiceId,@RequestParam(required=false) String cursor,
      @RequestParam(defaultValue="50") int limit,ServerWebExchange e) {
    return response(e,200,EndpointSecurity.PROTECTED,
        c -> client.listDisputes(tenantId,invoiceId,TenantRestInput.page(cursor,limit),c));
  }

  @PostMapping("/api/v1/admin/tenants/{tenantId}/disputes/{disputeId}/outcome")
  public Mono<ResponseEntity<Object>> recordDisputeOutcome(@PathVariable UUID tenantId,
      @PathVariable UUID disputeId, ServerWebExchange e) {
    return response(e,200,EndpointSecurity.PROTECTED,c -> {
      var mutation=TenantRestInput.mutation(e,true);
      return TenantRestInput.body(e,Set.of("outcome","externalReference","evidenceReference"),
              Set.of("confirmed","confirmedMoneyFactId"))
          .flatMap(b -> client.recordDisputeOutcome(tenantId,disputeId,RefundInput.outcome(b),mutation,c));
    });
  }

  @GetMapping(REFUNDS)
  public Mono<ResponseEntity<Object>> listRefunds(@PathVariable UUID tenantId,
      @RequestParam(required=false) UUID invoiceId,@RequestParam(required=false) String cursor,
      @RequestParam(defaultValue="50") int limit,ServerWebExchange e) {
    return response(e,200,EndpointSecurity.PROTECTED,
        c -> client.listRefunds(tenantId,invoiceId,TenantRestInput.page(cursor,limit),c));
  }

  @GetMapping(REFUNDS+"/{refundId}")
  public Mono<ResponseEntity<Object>> getRefund(@PathVariable UUID tenantId,@PathVariable UUID refundId,
      ServerWebExchange e) {
    return response(e,200,EndpointSecurity.PROTECTED,c -> client.getRefund(tenantId,refundId,c));
  }

  @PostMapping(REFUNDS)
  public Mono<ResponseEntity<Object>> requestFullSubscriptionRefund(@PathVariable UUID tenantId,ServerWebExchange e) {
    return response(e,201,EndpointSecurity.PROTECTED,c->{
      var mutation=TenantRestInput.mutation(e,false);
      return TenantRestInput.body(e, Set.of("reason","reasonCode"),Set.of("invoiceId","paymentId","confirmed"))
          .flatMap(b->client.requestFullSubscriptionRefund(tenantId,RefundInput.request(b),mutation,c));
    });
  }

  @PostMapping(ADMIN_REFUND+"/decision")
  public Mono<ResponseEntity<Object>> decideRefund(@PathVariable UUID tenantId,@PathVariable UUID refundId,ServerWebExchange e) {
    return response(e,200,EndpointSecurity.PROTECTED,c->{
      var mutation=TenantRestInput.mutation(e,true);
      return TenantRestInput.body(e,Set.of("decision","reason"),Set.of("reasonCode","confirmed","evidenceReference"))
          .flatMap(b->client.decideRefund(tenantId,refundId,RefundInput.decision(b),mutation,c));
    });
  }

  @PostMapping(ADMIN_REFUND+"/submit")
  public Mono<ResponseEntity<Object>> submitRefund(@PathVariable UUID tenantId,@PathVariable UUID refundId,ServerWebExchange e) {
    return response(e,200,EndpointSecurity.PROTECTED,c->{
      var mutation=TenantRestInput.mutation(e,true);
      return TenantRestInput.body(e, Set.of("externalReference","evidenceReference"),Set.of("confirmed"))
          .flatMap(b->client.submitRefund(tenantId,refundId,RefundInput.submit(b),mutation,c));
    });
  }

  @PostMapping(ADMIN_REFUND+"/confirm")
  public Mono<ResponseEntity<Object>> confirmRefund(@PathVariable UUID tenantId,@PathVariable UUID refundId,ServerWebExchange e) {
    return response(e,200,EndpointSecurity.PROTECTED,c->{
      var mutation=TenantRestInput.mutation(e,true);
      return TenantRestInput.body(e,Set.of("externalReference","confirmedAt","evidenceReference"),Set.of("confirmed"))
          .flatMap(b->client.confirmRefund(tenantId,refundId,RefundInput.confirm(b),mutation,c));
    });
  }

  @GetMapping("/api/v1/tenants/{tenantId}/billing/invoices/{invoiceId}/document")
  public Mono<ResponseEntity<byte[]>> downloadInvoiceDocument(
      @PathVariable UUID tenantId, @PathVariable UUID invoiceId, ServerWebExchange e) {
    e.getResponse().getHeaders().setCacheControl("private, no-store");
    return executor.execute(e, EndpointSecurity.PROTECTED,
            c -> client.invoiceDocument(tenantId, invoiceId, c))
        .map(pdf -> ResponseEntity.ok()
            .contentType(org.springframework.http.MediaType.APPLICATION_PDF)
            .header("Content-Disposition", "attachment; filename=invoice-" + invoiceId + ".pdf")
            .header("X-Content-Type-Options", "nosniff")
            .contentLength(pdf.length).body(pdf));
  }

  @GetMapping("/api/v1/tenants/{tenantId}/billing/periods")
  public Mono<ResponseEntity<Object>> listSubscriptionPeriods(
      @PathVariable UUID tenantId,
      @RequestParam(required = false) String cursor,
      @RequestParam(defaultValue = "50") int limit,
      ServerWebExchange e) {
    return response(
        e,
        200,
        EndpointSecurity.PROTECTED,
        c -> client.listSubscriptionPeriods(tenantId, TenantRestInput.page(cursor, limit), c));
  }

  @PostMapping("/api/v1/tenants/{tenantId}/billing/plan-changes")
  public Mono<ResponseEntity<Object>> changeSubscriptionPlan(
      @PathVariable UUID tenantId, ServerWebExchange e) {
    return response(
        e,
        200,
        EndpointSecurity.PROTECTED,
        c -> {
          var mutation = TenantRestInput.mutation(e, true);
          return TenantRestInput.body(
                  e, Set.of("planVersionId", "confirmed"), Set.of("currency", "paymentMethod"))
              .map(BillingOwnerInput::plan)
              .flatMap(payload -> client.changeSubscriptionPlan(tenantId, payload, mutation, c));
        });
  }

  @PutMapping("/api/v1/tenants/{tenantId}/billing/renewal-cancellation")
  public Mono<ResponseEntity<Object>> cancelSubscriptionRenewal(
      @PathVariable UUID tenantId, ServerWebExchange e) {
    return response(
        e,
        200,
        EndpointSecurity.PROTECTED,
        c -> {
          var mutation = TenantRestInput.mutation(e, true);
          return TenantRestInput.body(e, Set.of("confirmed"))
              .map(
                  b ->
                      ru.taska.api.b2b.v1.ConfirmedAction.newBuilder()
                          .setConfirmed(TenantRestInput.confirmed(b))
                          .build())
              .flatMap(payload -> client.cancelSubscriptionRenewal(tenantId, payload, mutation, c));
        });
  }

  @DeleteMapping("/api/v1/tenants/{tenantId}/billing/renewal-cancellation")
  public Mono<ResponseEntity<Object>> resumeSubscriptionRenewal(
      @PathVariable UUID tenantId, ServerWebExchange e) {
    return response(
        e,
        200,
        EndpointSecurity.PROTECTED,
        c -> {
          var mutation = TenantRestInput.mutation(e, true);
          return client.resumeSubscriptionRenewal(tenantId, mutation, c);
        });
  }

  @GetMapping("/api/v1/tenants/{tenantId}/billing/autopay/options")
  public Mono<ResponseEntity<Object>> getAutopayOptions(@PathVariable UUID tenantId, ServerWebExchange e) {
    return response(e, 200, EndpointSecurity.PROTECTED, c -> client.getAutopayOptions(tenantId, c));
  }

  @PostMapping("/api/v1/tenants/{tenantId}/billing/payment-methods/setups")
  public Mono<ResponseEntity<Object>> createPaymentMethodSetup(@PathVariable UUID tenantId, ServerWebExchange e) {
    return response(e, 200, EndpointSecurity.PROTECTED, c -> {
      var mutation = TenantRestInput.mutation(e, false);
      return TenantRestInput.body(e, Set.of()).flatMap(body -> client.createPaymentMethodSetup(tenantId, mutation, c));
    });
  }

  @PostMapping("/api/v1/tenants/{tenantId}/billing/payment-methods/setups/{setupId}/confirm")
  public Mono<ResponseEntity<Object>> confirmPaymentMethodSetup(@PathVariable UUID tenantId, @PathVariable UUID setupId, ServerWebExchange e) {
    return response(e, 200, EndpointSecurity.PROTECTED, c -> TenantRestInput.body(e, Set.of())
        .flatMap(body -> client.confirmPaymentMethodSetup(tenantId, setupId, c)));
  }

  @DeleteMapping("/api/v1/tenants/{tenantId}/billing/payment-methods/{methodId}")
  public Mono<ResponseEntity<Object>> revokePaymentMethod(@PathVariable UUID tenantId, @PathVariable UUID methodId, ServerWebExchange e) {
    return response(e, 200, EndpointSecurity.PROTECTED, c -> client.revokePaymentMethod(tenantId, methodId, c));
  }

  @PutMapping("/api/v1/tenants/{tenantId}/billing/autopay")
  public Mono<ResponseEntity<Object>> setAutopayConsent(
      @PathVariable UUID tenantId, ServerWebExchange e) {
    return response(
        e,
        200,
        EndpointSecurity.PROTECTED,
        c -> {
          var mutation = TenantRestInput.mutation(e, true);
          return TenantRestInput.body(
                  e, Set.of("consent", "confirmed"), Set.of("paymentMethodId", "termsVersion"))
              .map(BillingOwnerInput::consent)
              .flatMap(payload -> client.setAutopayConsent(tenantId, payload, mutation, c));
        });
  }

  @GetMapping("/api/v1/tenants/{tenantId}/billing/invoices")
  public Mono<ResponseEntity<Object>> listInvoices(
      @PathVariable UUID tenantId,
      @RequestParam(required = false) String cursor,
      @RequestParam(defaultValue = "50") int limit,
      ServerWebExchange e) {
    return response(
        e,
        200,
        EndpointSecurity.PROTECTED,
        c -> client.listInvoices(tenantId, TenantRestInput.page(cursor, limit), c));
  }

  @PostMapping("/api/v1/tenants/{tenantId}/billing/invoices")
  public Mono<ResponseEntity<Object>> createInvoice(
      @PathVariable UUID tenantId, ServerWebExchange e) {
    return response(
        e,
        201,
        EndpointSecurity.PROTECTED,
        c -> {
          var mutation = TenantRestInput.mutation(e, false);
          return TenantRestInput.body(
                  e,
                  Set.of("purpose", "planVersionId", "currency", "paymentMethod"),
                  Set.of("buyer", "billingProfileVersion"))
              .map(BillingOwnerInput::invoice)
              .flatMap(payload -> client.createInvoice(tenantId, payload, mutation, c));
        });
  }

  @GetMapping("/api/v1/tenants/{tenantId}/billing/invoices/{invoiceId}")
  public Mono<ResponseEntity<Object>> getInvoice(
      @PathVariable UUID tenantId, @PathVariable UUID invoiceId, ServerWebExchange e) {
    return response(
        e, 200, EndpointSecurity.PROTECTED, c -> client.getInvoice(tenantId, invoiceId, c));
  }

  @PostMapping("/api/v1/tenants/{tenantId}/billing/invoices/{invoiceId}/checkout")
  public Mono<ResponseEntity<Object>> createCheckout(
      @PathVariable UUID tenantId, @PathVariable UUID invoiceId, ServerWebExchange e) {
    return response(
        e,
        201,
        EndpointSecurity.PROTECTED,
        c -> {
          var mutation = TenantRestInput.mutation(e, false);
          return TenantRestInput.body(e, Set.of("returnTarget", "confirmed"))
              .map(BillingOwnerInput::checkout)
              .flatMap(payload -> client.createCheckout(tenantId, invoiceId, payload, mutation, c));
        });
  }

  @GetMapping("/api/v1/tenants/{tenantId}/billing/checkout/{checkoutId}")
  public Mono<ResponseEntity<Object>> getCheckout(
      @PathVariable UUID tenantId, @PathVariable UUID checkoutId, ServerWebExchange e) {
    return response(
        e, 200, EndpointSecurity.PROTECTED, c -> client.getCheckout(tenantId, checkoutId, c));
  }

  @GetMapping("/api/v1/tenants/{tenantId}/billing/profile")
  public Mono<ResponseEntity<Object>> billingProfile(@PathVariable UUID tenantId, ServerWebExchange e) {
    return response(e, 200, EndpointSecurity.PROTECTED, c -> client.billingProfile(tenantId, c));
  }

  @PutMapping("/api/v1/tenants/{tenantId}/billing/profile")
  public Mono<ResponseEntity<Object>> putBillingProfile(@PathVariable UUID tenantId, ServerWebExchange e) {
    return response(e, 200, EndpointSecurity.PROTECTED, c -> {
      var mutation = TenantRestInput.mutation(e, true);
      return TenantRestInput.body(e, Set.of("buyer"))
          .flatMap(b -> client.putBillingProfile(tenantId, TenantRestInput.buyer(b), mutation, c));
    });
  }

  @GetMapping("/api/v1/tenants/{tenantId}/billing/subscription")
  public Mono<ResponseEntity<Object>> subscription(
      @PathVariable UUID tenantId, ServerWebExchange e) {
    return response(e, 200, EndpointSecurity.PROTECTED, c -> client.subscription(tenantId, c));
  }

  @GetMapping("/api/v1/tenants/{tenantId}/billing/entitlement")
  public Mono<ResponseEntity<Object>> entitlement(
      @PathVariable UUID tenantId, ServerWebExchange e) {
    return response(e, 200, EndpointSecurity.PROTECTED, c -> client.entitlement(tenantId, c));
  }

  @GetMapping("/api/v1/billing/plans")
  public Mono<ResponseEntity<Object>> plans(
      @RequestParam(required = false) String cursor,
      @RequestParam(required = false, defaultValue = "50") int limit,
      ServerWebExchange e) {
    return response(e, 200, EndpointSecurity.PUBLIC, c -> client.plans(cursor, limit));
  }

  @PostMapping("/api/v1/tenants/{tenantId}/deletion-challenges")
  public Mono<ResponseEntity<Object>> createTenantDeletionChallenge(@PathVariable UUID tenantId,ServerWebExchange e) {
    return response(e,201,EndpointSecurity.PROTECTED,c -> {
       var mutation=TenantRestInput.mutation(e,false);
       return TenantRestInput.body(e,Set.of("channel")).flatMap(b -> {
         var channel=switch(TenantRestInput.text(b,"channel",16)){
           case "EMAIL" -> DeletionChallengeRequest.ChannelValue.CHANNEL_EMAIL;
           case "TELEGRAM" -> DeletionChallengeRequest.ChannelValue.CHANNEL_TELEGRAM;
           default -> throw TenantRestInput.invalid("channel");
         };
         return client.createTenantDeletionChallenge(tenantId,DeletionChallengeRequest.newBuilder()
             .setChannel(channel).build(),mutation,c);
       });
    });
  }

  @PostMapping("/api/v1/tenants/{tenantId}/deletion")
  public Mono<ResponseEntity<Object>> deleteTenant(@PathVariable UUID tenantId,ServerWebExchange e) {
    return response(e,202,EndpointSecurity.PROTECTED,c -> {
       var mutation=TenantRestInput.mutation(e,true);
       return TenantRestInput.body(e,Set.of("challengeId","code","confirmed","confirmedName")).flatMap(b -> {
         if (!TenantRestInput.confirmed(b)) throw TenantRestInput.invalid("confirmed");
         var code=TenantRestInput.text(b,"code",8);
         if(!code.matches("[0-9]{8}"))throw TenantRestInput.invalid("code");
         var payload=DeleteTenantRequest.newBuilder().setConfirmed(true).setCode(code)
             .setConfirmedName(TenantRestInput.text(b,"confirmedName",120))
             .setChallengeId(TenantRestInput.uuid(TenantRestInput.text(b,"challengeId",36),"challengeId").toString())
             .build();
         return client.deleteTenant(tenantId,payload,mutation,c);
       });
    });
  }

  @PostMapping("/api/v1/tenants/{tenantId}/exports")
  public Mono<ResponseEntity<Object>> createTenantExport(@PathVariable UUID tenantId, ServerWebExchange e) {
    return response(e, 202, EndpointSecurity.PROTECTED, c -> {
      var mutation = TenantRestInput.mutation(e, false);
      return TenantRestInput.body(e, Set.of("format","includeAttachments")).flatMap(b -> {
        if (!"JSON_ZIP".equals(TenantRestInput.text(b,"format",16))) throw TenantRestInput.invalid("format");
        if (!b.path("includeAttachments").isBoolean()) throw TenantRestInput.invalid("includeAttachments");
        var payload=ExportRequest.newBuilder().setFormat(ExportRequest.FormatValue.FORMAT_JSON_ZIP)
            .setIncludeAttachments(b.get("includeAttachments").asBoolean()).build();
        return client.createExport(tenantId, payload, mutation, c);
      });
    });
  }

  @GetMapping("/api/v1/tenants/{tenantId}/exports/{exportId}")
  public Mono<ResponseEntity<Object>> getTenantExport(@PathVariable UUID tenantId,
      @PathVariable UUID exportId, ServerWebExchange e) {
    return response(e,200,EndpointSecurity.PROTECTED,c -> client.getExport(tenantId,exportId,c));
  }

  @GetMapping("/api/v1/tenants/{tenantId}/exports/{exportId}/content")
  public Mono<Void> downloadTenantExport(@PathVariable UUID tenantId,
      @PathVariable UUID exportId, ServerWebExchange e) {
    var response=e.getResponse();
    response.getHeaders().setCacheControl("private, no-store");
    return executor.execute(e, EndpointSecurity.PROTECTED, c -> response.writeWith(
        client.downloadExport(tenantId,exportId,c).doOnNext(chunk -> {
          if(chunk.hasTotalBytes()) {
            var headers=response.getHeaders();
            headers.setContentType(org.springframework.http.MediaType.parseMediaType("application/zip"));
            headers.setContentLength(chunk.getTotalBytes());
            headers.set("Content-Disposition","attachment; filename=\"export-"+exportId+".zip\"");
          }
        }).map(chunk -> response.bufferFactory().wrap(chunk.getData().asReadOnlyByteBuffer()))));
  }
}
