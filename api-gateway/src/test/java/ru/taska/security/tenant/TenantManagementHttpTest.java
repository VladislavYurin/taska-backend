package ru.taska.security.tenant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import io.grpc.Status;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.AutopayConsentRequest;
import ru.taska.api.b2b.v1.AutopayMandate;
import ru.taska.api.b2b.v1.BillingAddress;
import ru.taska.api.b2b.v1.BillingOption;
import ru.taska.api.b2b.v1.BillingProfile;
import ru.taska.api.b2b.v1.BuyerDetails;
import ru.taska.api.b2b.v1.ChangeMemberRoleRequest;
import ru.taska.api.b2b.v1.ChangePlanRequest;
import ru.taska.api.b2b.v1.Checkout;
import ru.taska.api.b2b.v1.CheckoutRequest;
import ru.taska.api.b2b.v1.CreateInvitationRequest;
import ru.taska.api.b2b.v1.CreateInvoiceRequest;
import ru.taska.api.b2b.v1.CredentialKind;
import ru.taska.api.b2b.v1.Dispute;
import ru.taska.api.b2b.v1.DisputeOutcomeRequest;
import ru.taska.api.b2b.v1.DisputePage;
import ru.taska.api.b2b.v1.Invitation;
import ru.taska.api.b2b.v1.InvitationPage;
import ru.taska.api.b2b.v1.Invoice;
import ru.taska.api.b2b.v1.InvoicePage;
import ru.taska.api.b2b.v1.Membership;
import ru.taska.api.b2b.v1.Money;
import ru.taska.api.b2b.v1.MutationOptions;
import ru.taska.api.b2b.v1.Operation;
import ru.taska.api.b2b.v1.PlanChange;
import ru.taska.api.b2b.v1.PlanTermsNotice;
import ru.taska.api.b2b.v1.PlanVersion;
import ru.taska.api.b2b.v1.ProjectGrant;
import ru.taska.api.b2b.v1.Refund;
import ru.taska.api.b2b.v1.RefundRequest;
import ru.taska.api.b2b.v1.RequestContext;
import ru.taska.api.b2b.v1.Subscription;
import ru.taska.api.b2b.v1.SubscriptionPeriodPage;
import ru.taska.api.b2b.v1.TrustedTenantContext;
import ru.taska.api.b2b.v1.WireInstructions;
import ru.taska.controller.TenantController;
import ru.taska.controller.TenantManagementController;
import ru.taska.controller.TenantOperationController;
import ru.taska.domain.ActionChannel;
import ru.taska.domain.GatewayContext;
import ru.taska.error.GatewayErrorHandler;
import ru.taska.error.RestErrorMapper;
import ru.taska.filter.GatewayContextFactory;
import ru.taska.filter.GatewayRequestExecutor;
import ru.taska.filter.RequestIdProvider;
import ru.taska.service.ProjectDeletionClient;
import ru.taska.service.TenantManagementClient;
import ru.taska.service.TenantRegistryClient;
import ru.taska.service.TenantRestViews;

class TenantManagementHttpTest {
  UUID tenant = UUID.randomUUID(), user = UUID.randomUUID(), operation = UUID.randomUUID();
  TenantManagementClient client;
  ProjectDeletionClient projects;
  GatewayContextFactory contexts;
  GatewayContext context;
  WebTestClient http;

  @Test
  void checkoutAcceptsOnlyAnExplicitIntentAndUsesTheBoundTenant() {
    var invoice = UUID.randomUUID();
    var key = UUID.randomUUID();
    var id = UUID.randomUUID();
    String base = "/api/v1/tenants/" + tenant + "/billing/";
    String route = base + "invoices/" + invoice + "/checkout";
    for (var body :
        java.util.List.of(
            Map.of("returnTarget", "BILLING", "confirmed", true, "amount", 1),
            Map.of("returnTarget", "https://disallowed.invalid", "confirmed", true),
            Map.of("returnTarget", "CREATION", "confirmed", false))) {
      http.post()
          .uri(route)
          .header("Idempotency-Key", key.toString())
          .contentType(MediaType.APPLICATION_JSON)
          .bodyValue(body)
          .exchange()
          .expectStatus()
          .isBadRequest();
    }
    verifyNoInteractions(client);
    var attempt =
        Checkout.newBuilder()
            .setInvoiceId(invoice.toString())
            .setId(id.toString())
            .setState(Checkout.StateValue.STATE_PENDING)
            .setRedirectUrl("https://fake.invalid/checkout/test")
            .build();
    when(client.createCheckout(
            eq(tenant),
            eq(invoice),
            argThat(
                p ->
                    p.getConfirmed()
                        && p.getReturnTarget()
                            == CheckoutRequest.ReturnTargetValue.RETURN_TARGET_BILLING),
            argThat(m -> m.getIdempotencyKey().equals(key.toString())),
            any()))
        .thenReturn(Mono.just(attempt));
    http.post()
        .uri(route)
        .header("Idempotency-Key", key.toString())
        .contentType(MediaType.APPLICATION_JSON)
        .bodyValue(Map.of("returnTarget", "BILLING", "confirmed", true))
        .exchange()
        .expectStatus()
        .isCreated()
        .expectHeader()
        .valueEquals("Cache-Control", "private, no-store")
        .expectBody()
        .jsonPath("$.redirectUrl")
        .isEqualTo(attempt.getRedirectUrl())
        .jsonPath("$.state")
        .isEqualTo("PENDING")
        .jsonPath("$.providerPaymentId")
        .doesNotExist();
    when(client.getCheckout(eq(tenant), eq(id), any()))
        .thenReturn(
            Mono.just(
                attempt.toBuilder()
                    .clearRedirectUrl()
                    .setState(Checkout.StateValue.STATE_UNKNOWN)
                    .build()));
    http.get()
        .uri(base + "checkout/" + id)
        .exchange()
        .expectStatus()
        .isOk()
        .expectBody()
        .jsonPath("$.state")
        .isEqualTo("UNKNOWN")
        .jsonPath("$.redirectUrl")
        .doesNotExist();
  }

  @Test
  void invoicesUseServerAmountsOwnedProfileAndOriginalMutationKey() {
    String base = "/api/v1/tenants/" + tenant + "/billing/";
    var id = UUID.randomUUID();
    var key = UUID.randomUUID().toString();
    var plan = UUID.randomUUID().toString();
    var payload = new java.util.HashMap<String, Object>();
    payload.put("purpose", "PLAN_CHANGE");
    payload.put("currency", "EUR");
    payload.put("paymentMethod", "WIRE");
    payload.put("planVersionId", plan);
    payload.put("billingProfileVersion", "4");
    var illegal = new java.util.HashMap<>(payload);
    illegal.put("total", 1);
    http.post()
        .uri(base + "invoices")
        .header("Idempotency-Key", key)
        .contentType(MediaType.APPLICATION_JSON)
        .bodyValue(illegal)
        .exchange()
        .expectStatus()
        .isBadRequest();
    http.get().uri(base + "invoices?limit=101").exchange().expectStatus().isBadRequest();
    verifyNoInteractions(client);
    var request =
        CreateInvoiceRequest.newBuilder()
            .setBillingProfileVersion("4")
            .setPlanVersionId(plan)
            .setPurpose(CreateInvoiceRequest.PurposeValue.PURPOSE_PLAN_CHANGE)
            .setCurrency(CreateInvoiceRequest.CurrencyValue.CURRENCY_EUR)
            .setPaymentMethod(CreateInvoiceRequest.PaymentMethodValue.PAYMENT_METHOD_WIRE)
            .build();
    var invoice =
        Invoice.newBuilder()
            .setId(id.toString())
            .setTenantId(tenant.toString())
            .setPurposeValue(3)
            .setStateValue(2)
            .setPaymentMethodValue(2)
            .setWireInstructions(WireInstructions.newBuilder().setReference("fixture"))
            .build();
    var mutation = MutationOptions.newBuilder().setIdempotencyKey(key).build();
    when(client.createInvoice(eq(tenant), eq(request), eq(mutation), any()))
        .thenReturn(Mono.just(invoice));
    for (int n = 0; n < 2; n++)
      http.post()
          .uri(base + "invoices")
          .header("Idempotency-Key", key)
          .contentType(MediaType.APPLICATION_JSON)
          .bodyValue(payload)
          .exchange()
          .expectStatus()
          .isCreated()
          .expectHeader()
          .valueEquals("Cache-Control", "private, no-store")
          .expectBody()
          .jsonPath("$.id")
          .isEqualTo(id.toString())
          .jsonPath("$.wireInstructions.reference")
          .isEqualTo("fixture");
    verify(client, times(2)).createInvoice(eq(tenant), eq(request), eq(mutation), any());
    when(client.listInvoices(eq(tenant), any(), any()))
        .thenReturn(Mono.just(InvoicePage.newBuilder().addItems(invoice).build()));
    http.get()
        .uri(base + "invoices")
        .exchange()
        .expectStatus()
        .isOk()
        .expectBody()
        .jsonPath("$.items[0].purpose")
        .isEqualTo("PLAN_CHANGE");
    when(client.getInvoice(eq(tenant), eq(id), any()))
        .thenReturn(Mono.error(Status.PERMISSION_DENIED.asRuntimeException()));
    http.get().uri(base + "invoices/" + id).exchange().expectStatus().isForbidden();
  }

  @Test
  void subscriptionCommandsPreserveParentVersionAndRejectUntrustedConsent() {
    String base = "/api/v1/tenants/" + tenant + "/billing/";
    String key = UUID.randomUUID().toString(), plan = UUID.randomUUID().toString();
    var mutation =
        MutationOptions.newBuilder().setIdempotencyKey(key).setExpectedVersion("9").build();
    var off = Map.of("consent", false, "confirmed", true);
    http.put()
        .uri(base + "autopay")
        .header("Idempotency-Key", key)
        .contentType(MediaType.APPLICATION_JSON)
        .bodyValue(off)
        .exchange()
        .expectStatus()
        .isEqualTo(428);
    http.put()
        .uri(base + "autopay")
        .header("Idempotency-Key", key)
        .header("If-Match", "\"9\"")
        .contentType(MediaType.APPLICATION_JSON)
        .bodyValue(Map.of("consent", true, "confirmed", true))
        .exchange()
        .expectStatus()
        .isBadRequest();
    http.put()
        .uri(base + "autopay")
        .header("Idempotency-Key", key)
        .header("If-Match", "\"9\"")
        .contentType(MediaType.APPLICATION_JSON)
        .bodyValue(Map.of("consent", false, "confirmed", true, "paymentMethodId", plan))
        .exchange()
        .expectStatus()
        .isBadRequest();
    verifyNoInteractions(client);
    var mandate = AutopayMandate.newBuilder().setStateValue(1).setVersion("2").build();
    when(client.setAutopayConsent(
            eq(tenant),
            eq(AutopayConsentRequest.newBuilder().setConfirmed(true).build()),
            eq(mutation),
            any()))
        .thenReturn(Mono.just(mandate));
    http.put()
        .uri(base + "autopay")
        .header("Idempotency-Key", key)
        .header("If-Match", "\"9\"")
        .contentType(MediaType.APPLICATION_JSON)
        .bodyValue(off)
        .exchange()
        .expectStatus()
        .isOk()
        .expectBody()
        .jsonPath("$.state")
        .isEqualTo("DISABLED")
        .jsonPath("$.version")
        .isEqualTo("2");
    var subscription = Subscription.newBuilder().setVersion("10").setAutopayStateValue(1).build();
    when(client.changeSubscriptionPlan(
            eq(tenant),
            eq(ChangePlanRequest.newBuilder().setPlanVersionId(plan).setConfirmed(true).build()),
            eq(mutation),
            any()))
        .thenReturn(
            Mono.just(
                PlanChange.newBuilder().setEffectValue(1).setSubscription(subscription).build()));
    http.post()
        .uri(base + "plan-changes")
        .header("Idempotency-Key", key)
        .header("If-Match", "\"9\"")
        .contentType(MediaType.APPLICATION_JSON)
        .bodyValue(Map.of("planVersionId", plan, "confirmed", true))
        .exchange()
        .expectStatus()
        .isOk()
        .expectBody()
        .jsonPath("$.effect")
        .isEqualTo("IMMEDIATE");
    when(client.cancelSubscriptionRenewal(eq(tenant), any(), eq(mutation), any()))
        .thenReturn(Mono.just(subscription));
    http.put()
        .uri(base + "renewal-cancellation")
        .header("Idempotency-Key", key)
        .header("If-Match", "\"9\"")
        .contentType(MediaType.APPLICATION_JSON)
        .bodyValue(Map.of("confirmed", true))
        .exchange()
        .expectStatus()
        .isOk();
    when(client.resumeSubscriptionRenewal(eq(tenant), eq(mutation), any()))
        .thenReturn(Mono.just(subscription));
    http.delete()
        .uri(base + "renewal-cancellation")
        .header("Idempotency-Key", key)
        .header("If-Match", "\"9\"")
        .exchange()
        .expectStatus()
        .isOk();
    when(client.listSubscriptionPeriods(eq(tenant), any(), any()))
        .thenReturn(Mono.just(SubscriptionPeriodPage.getDefaultInstance()));
    http.get()
        .uri(base + "periods")
        .exchange()
        .expectStatus()
        .isOk()
        .expectBody()
        .jsonPath("$.items")
        .isEmpty();
  }

  @Test
  void invoicePdfIsAttachedAndNeverCached() {
    UUID invoice = UUID.randomUUID();
    var path = "/api/v1/tenants/" + tenant + "/billing/invoices/" + invoice + "/document";
    var pdf="%PDF-1.6 test only".getBytes(java.nio.charset.StandardCharsets.US_ASCII);
    when(client.invoiceDocument(eq(tenant),eq(invoice),any())).thenReturn(Mono.just(pdf))
        .thenReturn(Mono.error(Status.PERMISSION_DENIED.asRuntimeException()));
    http.get().uri(path).exchange().expectStatus().isOk()
        .expectHeader().valueEquals("Cache-Control", "private, no-store")
        .expectHeader().valueEquals("Content-Disposition","attachment; filename=invoice-"+invoice+".pdf")
        .expectHeader().contentType(MediaType.APPLICATION_PDF)
        .expectBody(byte[].class).isEqualTo(pdf);
    http.get().uri(path).exchange().expectStatus().isForbidden();
  }

  @Test
  void billingProfileIsVersionedStrictAndNeverCached() {
    var path = "/api/v1/tenants/" + tenant + "/billing/profile";
    var key = UUID.randomUUID().toString();
    var empty = BillingProfile.newBuilder().setTenantId(tenant.toString()).setVersion("0").build();
    when(client.billingProfile(eq(tenant), any())).thenReturn(Mono.just(empty));
    http.get().uri(path).exchange().expectStatus().isOk()
        .expectHeader().valueEquals("Cache-Control", "private, no-store")
        .expectBody().jsonPath("$.buyer").doesNotExist().jsonPath("$.version").isEqualTo("0")
        .jsonPath("$.configuredOptions").isEmpty();
    var buyer = BuyerDetails.newBuilder().setKind(BuyerDetails.KindValue.KIND_CONSUMER)
        .setName("Buyer").setEmail("buyer@example.test").setAddress(BillingAddress.newBuilder()
            .setCountry("ES").setPostalCode("28001").setCity("Madrid").setLine1("Example")).build();
    var body = Map.of("buyer",TenantRestViews.rest(buyer));
    var updated = empty.toBuilder().setVersion("1").setBuyer(buyer).addConfiguredOptions(
        BillingOption.newBuilder().setCurrencyValue(1).setPaymentMethodValue(2)).build();
    var mutation = MutationOptions.newBuilder().setExpectedVersion("0").setIdempotencyKey(key).build();
    when(client.putBillingProfile(eq(tenant), eq(buyer), eq(mutation), any())).thenReturn(Mono.just(updated));
    http.put().uri(path).header("Idempotency-Key",key).header("If-Match","\"0\"")
        .contentType(MediaType.APPLICATION_JSON).bodyValue(body).exchange().expectStatus().isOk()
        .expectHeader().valueEquals("Cache-Control","private, no-store").expectBody()
        .jsonPath("$.buyer.kind").isEqualTo("CONSUMER").jsonPath("$.buyer.taxId").doesNotExist()
        .jsonPath("$.configuredOptions[0].currency").isEqualTo("EUR")
        .jsonPath("$.configuredOptions[0].paymentMethod").isEqualTo("WIRE");
    http.put().uri(path).header("Idempotency-Key",key).contentType(MediaType.APPLICATION_JSON)
        .bodyValue(body).exchange().expectStatus().isEqualTo(428);
    http.put().uri(path).header("Idempotency-Key",key).header("If-Match","\"0\"")
        .contentType(MediaType.APPLICATION_JSON)
        .bodyValue(Map.of("buyer",Map.of("cardNumber","forbidden"))).exchange().expectStatus().isBadRequest();
    verify(client,times(1)).putBillingProfile(any(),any(),any(),any());
  }

  @Test
  void disputeRequiresTerminalEvidenceAndFactOnlyOnLoss() {
    var path="/api/v1/tenants/"+tenant+"/billing/disputes";
    var dispute=UUID.randomUUID();
    var invoice=UUID.randomUUID();
    var key=UUID.randomUUID().toString();
    var fact=UUID.randomUUID().toString();
    var amount=Money.newBuilder().setAmountMinor("1200").setCurrencyValue(1).setExponent(2);
    var open=Dispute.newBuilder().setId(dispute.toString()).setTenantId(tenant.toString())
        .setInvoiceId(invoice.toString()).setPaymentId(UUID.randomUUID().toString()).setAmount(amount)
        .setChargebackAmount(amount).setAffectsCurrentCoverage(true).setStateValue(5).setVersion("2")
        .setExternalReference("psp-dispute").setEvidenceReference("psp-event")
        .setHasActivePaidCoverage(true).build();
    when(client.listDisputes(eq(tenant),eq(invoice),any(),any()))
        .thenReturn(Mono.just(DisputePage.newBuilder().addItems(open).build()));
    http.get().uri(path+"?invoiceId="+invoice).exchange().expectStatus().isOk()
        .expectHeader().valueEquals("Cache-Control","private, no-store").expectBody()
        .jsonPath("$.items[0].state").isEqualTo("NEEDS_REVIEW")
        .jsonPath("$.items[0].affectsCurrentCoverage").isEqualTo(true)
        .jsonPath("$.items[0].externalReference").isEqualTo("psp-dispute")
        .jsonPath("$.items[0].evidenceReference").isEqualTo("psp-event")
        .jsonPath("$.items[0].hasActivePaidCoverage").isEqualTo(true);
    path="/api/v1/admin/tenants/"+tenant+"/disputes/"+dispute+"/outcome";
    var fields=new java.util.HashMap<String,Object>();
    fields.put("confirmed",true);
    fields.put("externalReference","psp-dispute");
    fields.put("evidenceReference","psp-event");
    for(var invalid:java.util.List.of("CLOSED","PARTIAL_MANUAL_REVIEW","LOST_PARTIAL_COVERAGE_REVOKED")) {
      fields.put("outcome",invalid);
      http.post().uri(path).header("Idempotency-Key",key).header("If-Match","\"2\"")
          .contentType(MediaType.APPLICATION_JSON).bodyValue(fields).exchange().expectStatus().isBadRequest();
    }
    fields.put("confirmedMoneyFactId",fact);
    var body=DisputeOutcomeRequest.newBuilder().setConfirmed(true).setConfirmedMoneyFactId(fact)
        .setExternalReference("psp-dispute").setEvidenceReference("psp-event").setOutcomeValue(4).build();
    var lost=open.toBuilder().setAffectsCurrentCoverage(false).setStateValue(3).setVersion("3")
        .setConfirmedMoneyFactId(fact).setFinalOutcome(body.getOutcome()).build();
    when(client.recordDisputeOutcome(eq(tenant),eq(dispute),eq(body),any(),any())).thenReturn(Mono.just(lost));
    http.post().uri(path).header("Idempotency-Key",key).header("If-Match","\"2\"")
        .contentType(MediaType.APPLICATION_JSON).bodyValue(fields).exchange().expectStatus().isOk()
        .expectBody().jsonPath("$.finalOutcome").isEqualTo("LOST_PARTIAL_COVERAGE_REVOKED")
        .jsonPath("$.confirmedMoneyFactId").isEqualTo(fact);
    fields.put("outcome","WON");
    http.post().uri(path).header("Idempotency-Key",key).header("If-Match","\"2\"")
        .contentType(MediaType.APPLICATION_JSON).bodyValue(fields).exchange().expectStatus().isBadRequest();
    verify(client,times(1)).recordDisputeOutcome(any(),any(),any(),any(),any());
  }

  @Test
  void ownerRequestsFullRefundByInvoiceWithoutChoosingAmountOrProvider() {
    var path="/api/v1/tenants/"+tenant+"/billing/refunds";
    var invoice=UUID.randomUUID().toString();
    var key=UUID.randomUUID().toString();
    var payload=RefundRequest.newBuilder().setInvoiceId(invoice).setReason("Owned outage")
        .setReasonCodeValue(2).setConfirmed(true).build();
    var receipt=Refund.newBuilder().setTenantId(tenant.toString()).setId(UUID.randomUUID().toString())
        .setInvoiceId(invoice).setPaymentId(UUID.randomUUID().toString()).setRequestedBy(user.toString())
        .setReasonCodeValue(2).setReason(payload.getReason()).setSourceMethodValue(2).setKindValue(1).setStateValue(1)
        .setFeeBearerValue(1).setAwaitingEvidence(true).setAmount(Money.newBuilder()
            .setAmountMinor("2000").setCurrencyValue(1).setExponent(2)).setVersion("1").build();
    when(client.requestFullSubscriptionRefund(eq(tenant),eq(payload),any(),any())).thenReturn(Mono.just(receipt));
    var fields=new java.util.HashMap<String,Object>();
    fields.put("reasonCode","SERVICE_FAILURE");
    fields.put("reason",payload.getReason());
    fields.put("invoiceId",invoice);
    http.post().uri(path).header("Idempotency-Key",key).contentType(MediaType.APPLICATION_JSON)
        .bodyValue(fields).exchange().expectStatus().value(status -> assertThat(status).isEqualTo(422))
        .expectBody().jsonPath("$.code").isEqualTo("CONFIRMATION_REQUIRED");
    fields.put("confirmed",true);
    http.post().uri(path).header("Idempotency-Key",key).contentType(MediaType.APPLICATION_JSON)
        .bodyValue(fields).exchange().expectStatus().isCreated()
        .expectHeader().valueEquals("Cache-Control","private, no-store").expectBody()
        .jsonPath("$.invoiceId").isEqualTo(invoice).jsonPath("$.state").isEqualTo("REQUESTED")
        .jsonPath("$.amount.amountMinor").isEqualTo("2000").jsonPath("$.feeBearer").isEqualTo("TASKA")
        .jsonPath("$.sourceMethod").isEqualTo("WIRE").jsonPath("$.evidenceReference").doesNotExist()
        .jsonPath("$.sendDueAt").doesNotExist();
    for(var field:java.util.List.of("amount","paymentId","sourceMethod")){
      fields.put(field,"forbidden");
      http.post().uri(path).header("Idempotency-Key",key).contentType(MediaType.APPLICATION_JSON)
          .bodyValue(fields).exchange().expectStatus().isBadRequest();
      fields.remove(field);
    }
    verify(client,times(1)).requestFullSubscriptionRefund(any(),any(),any(),any());
  }

  String operations() {
    return "/api/v1/tenants/" + tenant + "/operations/" + operation;
  }

  Operation result(String type) {
    return Operation.newBuilder()
        .setId(operation.toString())
        .setType(type)
        .setState(Operation.StateValue.STATE_SUCCEEDED)
        .setTenantId(tenant.toString())
        .build();
  }

  GatewayContext context(boolean global) {
    return context(
        global
            ? CredentialKind.CREDENTIAL_KIND_WEB_GLOBAL
            : CredentialKind.CREDENTIAL_KIND_WEB_TENANT);
  }

  GatewayContext context(CredentialKind kind) {
    boolean global = kind == CredentialKind.CREDENTIAL_KIND_WEB_GLOBAL;
    var claims =
        TrustedTenantContext.newBuilder()
            .setActorUserId(user.toString())
            .setCredentialKind(kind)
            .setSessionId(UUID.randomUUID().toString())
            .addScopes(global ? "tenants:select" : "read");
    if (!global) claims.setTenantId(tenant.toString());
    return new GatewayContext(
        UUID.randomUUID().toString(),
        "api-gateway",
        null,
        ActionChannel.UI,
        new VerifiedTenantContext(
            user.toString(),
            global ? null : tenant.toString(),
            UUID.randomUUID().toString(),
            "gatewayRequest",
            Set.copyOf(claims.getScopesList()),
            RequestContext.newBuilder().setContext(claims).build().toByteArray()));
  }

  @BeforeEach
  void setup() {
    client = mock(TenantManagementClient.class);
    projects = mock(ProjectDeletionClient.class);
    contexts = mock(GatewayContextFactory.class);
    context = context(false);
    when(contexts.buildContext(anyString(), any(), any())).thenAnswer(i -> Mono.just(context));
    var executor = new GatewayRequestExecutor(new RequestIdProvider(), contexts);
    var errors =
        new GatewayErrorHandler(
            tools.jackson.databind.json.JsonMapper.builder().build(), new RestErrorMapper());
    org.springframework.test.util.ReflectionTestUtils.setField(errors, "trustedEnabled", true);
    http =
        WebTestClient.bindToController(
                new TenantManagementController(executor, client),
                new TenantController(executor, mock(TenantRegistryClient.class)),
                new TenantOperationController(executor, contexts, client, projects))
            .webFilter(
                (exchange, chain) ->
                    chain
                        .filter(exchange)
                        .onErrorResume(error -> errors.handleError(exchange, error, "trace")))
            .build();
  }

  @Test
  void invitationFilterAcceptsMultipleStatesAndRejectsInvalidValues() {
    var path = "/api/v1/tenants/" + tenant + "/invitations";
    for (var query : new String[] {"?state=", "?state=REVOKED", "?state=PENDING&state=PENDING", "?state=PENDING&state="}) {
      http.get().uri(path + query).exchange().expectStatus().isBadRequest()
          .expectBody().jsonPath("$.violations[0].field").isEqualTo("state");
    }
    verifyNoInteractions(client);
    var invitation = Invitation.newBuilder().setState(Invitation.StateValue.STATE_PENDING)
        .setRole(Invitation.RoleValue.ROLE_MEMBER).setResendAvailableAt("2026-12-10T10:01:00Z");
    when(client.invitations(eq(tenant), any(), eq(Set.of(Invitation.StateValue.STATE_PENDING)), eq(context)))
        .thenReturn(Mono.just(InvitationPage.newBuilder().addItems(invitation).build()));
    http.get().uri(path + "?state=PENDING").exchange().expectStatus().isOk()
        .expectBody().jsonPath("$.items[0].resendAvailableAt").isEqualTo("2026-12-10T10:01:00Z");

    var both = Set.of(Invitation.StateValue.STATE_PENDING, Invitation.StateValue.STATE_EXPIRED);
    when(client.invitations(eq(tenant), any(), eq(both), eq(context)))
        .thenReturn(Mono.just(InvitationPage.getDefaultInstance()));
    http.get().uri(path + "?state=PENDING&state=EXPIRED").exchange().expectStatus().isOk();
    http.get().uri(path + "?state=EXPIRED&state=PENDING").exchange().expectStatus().isOk();
  }

  @Test
  void invitationRestrictionsExposeAllCurrentReasons() {
    var problem = new ru.taska.exception.DomainException(
        ru.taska.exception.DomainStatus.PERMISSION_DENIED, "Invitation restricted",
        Map.of("code", "READ_ONLY", "reason", "OWNER_PAUSE", "reasons", "OWNER_PAUSE,PLATFORM_BLOCK"));
    when(client.resendInvitation(eq(tenant), any(), any(), eq(context)))
        .thenReturn(Mono.error(mapper.GrpcExceptionMapper.toStatusRuntimeException(problem)));
    http.post().uri("/api/v1/tenants/" + tenant + "/invitations/" + UUID.randomUUID() + "/resend")
        .header("Idempotency-Key", UUID.randomUUID().toString()).exchange().expectStatus().isForbidden()
        .expectBody().jsonPath("$.reasons[0]").isEqualTo("OWNER_PAUSE")
        .jsonPath("$.reasons[1]").isEqualTo("PLATFORM_BLOCK");
  }

  @Test
  void invitationWithMissingFieldsReturnsEmailViolationBeforeDispatch() {
    http.post().uri("/api/v1/tenants/" + tenant + "/invitations")
        .header("Idempotency-Key", UUID.randomUUID().toString()).contentType(MediaType.APPLICATION_JSON)
        .bodyValue(Map.of("role", "MEMBER"))
        .exchange().expectStatus().isBadRequest()
        .expectBody().jsonPath("$.violations[0].field").isEqualTo("email")
        .jsonPath("$.violations[0].code").isEqualTo("REQUIRED");
    verifyNoInteractions(client);
  }

  @Test
  void tenantInvitationRouteChecksBodyAndPreservesCurrentAuthorityProblem() {
    var project = UUID.randomUUID();
    var key = UUID.randomUUID().toString();
    var path = "/api/v1/tenants/" + tenant + "/invitations";
    var problem = new ru.taska.exception.DomainException(
        ru.taska.exception.DomainStatus.PERMISSION_DENIED, "Требуется администратор",
        Map.of("code", "SCOPE_DENIED", "reason", "INVITATION_ADMIN_REQUIRED"));
    when(client.createInvitation(eq(tenant), any(CreateInvitationRequest.class),
        any(MutationOptions.class), eq(context))).thenReturn(Mono.error(problem));

    http.post().uri(path).header("Idempotency-Key", key).contentType(MediaType.APPLICATION_JSON)
        .bodyValue(Map.of("email", "  NEW@harness.invalid  ", "role", "MEMBER",
            "projectGrants", java.util.List.of(Map.of("projectId", project.toString(), "role", "VIEWER"))))
        .exchange().expectStatus().isForbidden()
        .expectBody().jsonPath("$.reasons[0]").isEqualTo("INVITATION_ADMIN_REQUIRED");
    verify(client).createInvitation(tenant, CreateInvitationRequest.newBuilder()
            .setEmail("  NEW@harness.invalid  ").setRole(CreateInvitationRequest.RoleValue.ROLE_MEMBER)
            .addProjectGrants(ProjectGrant.newBuilder().setProjectId(project.toString())
                .setRole(ProjectGrant.RoleValue.ROLE_VIEWER)).build(),
        MutationOptions.newBuilder().setIdempotencyKey(key).build(), context);
  }

  @Test
  void subscriptionShowsCurrentAndAnnouncedTermsSeparatelyFromVoluntarySchedule() {
    UUID current = UUID.randomUUID(), next = UUID.randomUUID();
    var plan =
        PlanVersion.newBuilder()
            .setId(current.toString())
            .setCode("FREE")
            .setVersion("1")
            .setName("Free")
            .setKind(PlanVersion.KindValue.KIND_FREE)
            .setPeriod(PlanVersion.PeriodValue.PERIOD_NONE)
            .setState(PlanVersion.StateValue.STATE_PUBLISHED)
            .setPrice(
                Money.newBuilder()
                    .setCurrency(Money.CurrencyValue.CURRENCY_EUR)
                    .setAmountMinor("0")
                    .setExponent(2))
            .build();
    var result =
        Subscription.newBuilder()
            .setTenantId(tenant.toString())
            .setPlanVersionId(current.toString())
            .setVersion("1")
            .setAutopayState(Subscription.AutopayStateValue.AUTOPAY_STATE_DISABLED)
            .setCurrentTerms(plan)
            .setScheduledPlanVersionId(UUID.randomUUID().toString())
            .setScheduledEffectiveAt("2027-03-01T00:00:00Z")
            .setAnnouncedTerms(
                PlanTermsNotice.newBuilder()
                    .setSource(PlanTermsNotice.SourceValue.SOURCE_CATALOG_NOTICE)
                    .setId(UUID.randomUUID().toString())
                    .setPlan(plan.toBuilder().setId(next.toString()).setVersion("2"))
                    .setState(PlanTermsNotice.StateValue.STATE_NOTICE_CREATED)
                    .setWarningSeconds(2592000)
                    .setInboxCreatedAt("2026-12-07T00:00:00Z")
                    .setEffectiveAt("2027-01-06T00:00:00Z"))
            .build();
    when(client.subscription(eq(tenant), any())).thenReturn(Mono.just(result));
    http.get()
        .uri("/api/v1/tenants/" + tenant + "/billing/subscription")
        .exchange()
        .expectStatus()
        .isOk()
        .expectHeader()
        .valueEquals("Cache-Control", "private, no-store")
        .expectBody()
        .jsonPath("$.currentTerms.id")
        .isEqualTo(current.toString())
        .jsonPath("$.announcedTerms.plan.id")
        .isEqualTo(next.toString())
        .jsonPath("$.announcedTerms.source")
        .isEqualTo("CATALOG_NOTICE")
        .jsonPath("$.announcedTerms.effectiveAt")
        .isEqualTo("2027-01-06T00:00:00Z")
        .jsonPath("$.scheduledEffectiveAt")
        .isEqualTo("2027-03-01T00:00:00Z");
  }

  @Test
  void subscriptionPreservesOwnerDenial() {
    when(client.subscription(eq(tenant), any()))
        .thenReturn(
            Mono.error(
                Status.PERMISSION_DENIED.withDescription("OWNER_REQUIRED").asRuntimeException()));
    http.get()
        .uri("/api/v1/tenants/" + tenant + "/billing/subscription")
        .exchange()
        .expectStatus()
        .isForbidden();
    verifyNoInteractions(projects);
  }

  @Test
  void tenantIntegrationsKeepProjectOperationRouting() {
    for (var kind :
        new CredentialKind[] {
          CredentialKind.CREDENTIAL_KIND_USER_PAT, CredentialKind.CREDENTIAL_KIND_USER_OAUTH
        }) {
      context = context(kind);
      when(projects.get(tenant, operation, context))
          .thenReturn(Mono.just(result("PROJECT_DELETE")));
      http.get()
          .uri(operations())
          .exchange()
          .expectStatus()
          .isOk()
          .expectBody()
          .jsonPath("$.type")
          .isEqualTo("PROJECT_DELETE");
      verify(projects).get(tenant, operation, context);
    }
    verifyNoInteractions(client);
  }

  @Test
  void ownerLookupOnlyFallsBackOnNotFound() {
    when(client.operation(eq(tenant), eq(operation), any()))
        .thenReturn(Mono.just(result("TENANT_CREATE")));
    http.get()
        .uri(operations())
        .exchange()
        .expectStatus()
        .isOk()
        .expectBody()
        .jsonPath("$.type")
        .isEqualTo("TENANT_CREATE");
    verifyNoInteractions(projects);
    when(client.operation(eq(tenant), eq(operation), any()))
        .thenReturn(Mono.error(Status.UNAVAILABLE.asRuntimeException()));
    http.get().uri(operations()).exchange().expectStatus().isEqualTo(503);
    verifyNoInteractions(projects);
    when(client.operation(eq(tenant), eq(operation), any()))
        .thenReturn(Mono.error(Status.PERMISSION_DENIED.asRuntimeException()));
    http.get().uri(operations()).exchange().expectStatus().isForbidden();
    verifyNoInteractions(projects);
    when(client.operation(eq(tenant), eq(operation), any()))
        .thenReturn(Mono.error(Status.NOT_FOUND.asRuntimeException()));
    when(projects.get(eq(tenant), eq(operation), any()))
        .thenReturn(Mono.just(result("PROJECT_DELETE")));
    http.get()
        .uri(operations())
        .exchange()
        .expectStatus()
        .isOk()
        .expectBody()
        .jsonPath("$.type")
        .isEqualTo("PROJECT_DELETE");
    verify(projects).get(eq(tenant), eq(operation), same(context));
  }

  @Test
  void globalFallbackRequiresFreshPrimaryAdminBinding() {
    context = context(true);
    when(client.operation(any(), any(), any()))
        .thenReturn(Mono.error(Status.NOT_FOUND.asRuntimeException()));
    when(contexts.projectOperationContext(any(), eq(tenant), anyString()))
        .thenReturn(Mono.error(Status.PERMISSION_DENIED.asRuntimeException()));
    http.get().uri(operations()).exchange().expectStatus().isNotFound();
    verifyNoInteractions(projects);
    var admin = context(false);
    when(contexts.projectOperationContext(any(), eq(tenant), anyString()))
        .thenReturn(Mono.just(admin));
    when(projects.get(any(), any(), same(admin))).thenReturn(Mono.just(result("PROJECT_DELETE")));
    http.get().uri(operations()).exchange().expectStatus().isOk();
    verify(projects).get(tenant, operation, admin);
  }

  @Test
  void leaveUsesOriginalKeyWithoutIfMatchAndRejectsUnknownOrDuplicateFields() {
    String path = "/api/v1/tenants/" + tenant + "/leave", key = UUID.randomUUID().toString();
    when(client.leave(eq(tenant), eq(true), any(), any()))
        .thenAnswer(
            i -> {
              MutationOptions mutation = i.getArgument(2);
              assertThat(mutation.getIdempotencyKey()).isEqualTo(key);
              assertThat(mutation.hasExpectedVersion()).isFalse();
              return Mono.just(result("leaveTenant"));
            });
    http.post()
        .uri(path)
        .header("Idempotency-Key", key)
        .contentType(MediaType.APPLICATION_JSON)
        .bodyValue(Map.of("confirmed", true))
        .exchange()
        .expectStatus()
        .isAccepted();
    for (String invalid :
        new String[] {
          "{\"confirmed\":true,\"actorId\":\"injected\"}",
          "{\"confirmed\":true,\"confirmed\":false}",
          "{\"confirmed\":\"true\"}"
        })
      http.post()
          .uri(path)
          .header("Idempotency-Key", key)
          .contentType(MediaType.APPLICATION_JSON)
          .bodyValue(invalid)
          .exchange()
          .expectStatus()
          .isBadRequest();
    verify(client, times(1)).leave(any(), anyBoolean(), any(), any());
  }

  @Test
  void memberCommandRequiresVersionAndCarriesUnquotedVersion() {
    String path = "/api/v1/tenants/" + tenant + "/members/" + user + "/role",
        key = UUID.randomUUID().toString();
    http.patch()
        .uri(path)
        .header("Idempotency-Key", key)
        .contentType(MediaType.APPLICATION_JSON)
        .bodyValue(Map.of("role", "TENANT_ADMIN"))
        .exchange()
        .expectStatus()
        .isEqualTo(428);
    verifyNoInteractions(client);
    when(client.role(
            eq(tenant),
            eq(user),
            eq(ChangeMemberRoleRequest.RoleValue.ROLE_TENANT_ADMIN),
            any(),
            any()))
        .thenAnswer(
            i -> {
              MutationOptions mutation = i.getArgument(3);
              assertThat(mutation.getExpectedVersion()).isEqualTo("12");
              assertThat(mutation.getIdempotencyKey()).isEqualTo(key);
              return Mono.just(
                  Membership.newBuilder()
                      .setRole(Membership.RoleValue.ROLE_TENANT_ADMIN)
                      .setState(Membership.StateValue.STATE_ACTIVE)
                      .build());
            });
    http.patch()
        .uri(path)
        .header("Idempotency-Key", key)
        .header("If-Match", "\"12\"")
        .contentType(MediaType.APPLICATION_JSON)
        .bodyValue(Map.of("role", "TENANT_ADMIN"))
        .exchange()
        .expectStatus()
        .isOk()
        .expectBody()
        .jsonPath("$.role")
        .isEqualTo("TENANT_ADMIN")
        .jsonPath("$.email").isEqualTo("")
        .jsonPath("$.displayName").isEqualTo("");
  }
}
