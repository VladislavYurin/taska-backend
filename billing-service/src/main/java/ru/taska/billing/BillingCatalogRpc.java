package ru.taska.billing;

import mapper.GrpcExceptionMapper;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.CreatePlanVersionRpcRequest;
import ru.taska.api.b2b.v1.GetSubscriptionRpcRequest;
import ru.taska.api.b2b.v1.ListBillingPlansRpcRequest;
import ru.taska.api.b2b.v1.ListSubscriptionPeriodsRpcRequest;
import ru.taska.api.b2b.v1.PlanVersion;
import ru.taska.api.b2b.v1.PlanVersionPage;
import ru.taska.api.b2b.v1.PublishPlanVersionRpcRequest;
import ru.taska.api.b2b.v1.ReactorBillingServiceGrpc;
import ru.taska.api.b2b.v1.ResolvePublishedPlanRpcRequest;
import ru.taska.api.b2b.v1.Subscription;
import ru.taska.api.b2b.v1.SubscriptionPeriodPage;
import ru.taska.exception.DomainException;
import ru.taska.security.tenant.RpcContextBridge;

@Service
public final class BillingCatalogRpc extends ReactorBillingServiceGrpc.BillingServiceImplBase {
  private final BillingCatalog catalog;
  private final HostedCheckouts hosted;
  private SavedPaymentMethods savedMethods;

  @org.springframework.beans.factory.annotation.Autowired
  void savedMethods(SavedPaymentMethods methods) { this.savedMethods = methods; }

  @Override
  public Mono<ru.taska.api.b2b.v1.AutopayOptions> getAutopayOptions(
      Mono<ru.taska.api.b2b.v1.GetAutopayOptionsRpcRequest> request) {
    return inbound(request.flatMap(q -> methods().options(AutopayStore.uuid(q.getTenantId()))));
  }

  @Override
  public Mono<ru.taska.api.b2b.v1.PaymentMethodSetup> createPaymentMethodSetup(
      Mono<ru.taska.api.b2b.v1.CreatePaymentMethodSetupRpcRequest> request) {
    return inbound(request.flatMap(q -> methods().start(AutopayStore.uuid(q.getTenantId()), q.getMutation().getIdempotencyKey())));
  }

  @Override
  public Mono<ru.taska.api.b2b.v1.AutopayPaymentMethod> confirmPaymentMethodSetup(
      Mono<ru.taska.api.b2b.v1.ConfirmPaymentMethodSetupRpcRequest> request) {
    return inbound(request.flatMap(q -> methods().confirm(AutopayStore.uuid(q.getTenantId()), AutopayStore.uuid(q.getSetupId()))));
  }

  @Override
  public Mono<ru.taska.api.b2b.v1.PaymentMethodRevocation> revokePaymentMethod(
      Mono<ru.taska.api.b2b.v1.RevokePaymentMethodRpcRequest> request) {
    return inbound(request.flatMap(q -> methods().revoke(AutopayStore.uuid(q.getTenantId()), AutopayStore.uuid(q.getPaymentMethodId()))));
  }

  private SavedPaymentMethods methods() {
    if (savedMethods == null) throw CatalogErrors.fail(ru.taska.exception.DomainStatus.UNAVAILABLE, "AUTOPAY_POLICY_NOT_CONFIGURED");
    return savedMethods;
  }

  private final SubscriptionStore subscriptions;
  private final InvoiceStore invoices;
  private final SubscriptionPlanChanges changes;
  private final AutopayStore autopay;
  private final BillingProfiles profiles;
  private final SubscriptionRefunds refunds;
  private final PaymentDisputes disputes;

  @Override
  public reactor.core.publisher.Flux<ru.taska.api.b2b.v1.DownloadChunk> downloadInvoiceDocument(
      Mono<ru.taska.api.b2b.v1.DownloadInvoiceDocumentRpcRequest> request) {
    return inbound(request.flatMap(q -> invoices.documents.download(q))).flatMapMany(InvoiceDocuments::chunks);
  }

  public BillingCatalogRpc(
      BillingCatalog catalog, SubscriptionStore subscriptions, InvoiceStore invoices) {
    this(catalog, subscriptions, invoices, null);
  }

  public BillingCatalogRpc(
      BillingCatalog catalog,
      SubscriptionStore subscriptions,
      InvoiceStore invoices,
      SubscriptionPlanChanges changes) {
    this(catalog, subscriptions, invoices, changes, null);
  }

  public BillingCatalogRpc(
      BillingCatalog catalog,
      SubscriptionStore subscriptions,
      InvoiceStore invoices,
      SubscriptionPlanChanges changes,
      AutopayStore autopay) {
    this(catalog, subscriptions, invoices, changes, autopay, null, null, null);
  }

  public BillingCatalogRpc(
      BillingCatalog catalog,
      SubscriptionStore subscriptions,
      InvoiceStore invoices,
      SubscriptionPlanChanges changes,
      AutopayStore autopay,
      BillingProfiles profiles,
      SubscriptionRefunds refunds, PaymentDisputes disputes) {
    this(catalog, subscriptions, invoices, changes, autopay, profiles, refunds, disputes, null);
  }

  @org.springframework.beans.factory.annotation.Autowired
  public BillingCatalogRpc(
      BillingCatalog catalog,
      SubscriptionStore subscriptions,
      InvoiceStore invoices,
      SubscriptionPlanChanges changes,
      AutopayStore autopay,
      BillingProfiles profiles,
      SubscriptionRefunds refunds,
      PaymentDisputes disputes,
      HostedCheckouts hosted) {
    this.hosted = hosted;
    this.disputes = disputes;
    this.refunds = refunds;
    this.profiles = profiles;
    this.autopay = autopay;
    this.catalog = catalog;
    this.subscriptions = subscriptions;
    this.invoices = invoices;
    this.changes = changes;
  }

  @Override
  public Mono<ru.taska.api.b2b.v1.DisputePage> listDisputes(
      Mono<ru.taska.api.b2b.v1.ListDisputesRpcRequest> request) {
    return inbound(request.flatMap(disputes::list));
  }

  @Override
  public Mono<ru.taska.api.b2b.v1.Dispute> recordDisputeOutcome(
      Mono<ru.taska.api.b2b.v1.RecordDisputeOutcomeRpcRequest> request) {
    return inbound(request.flatMap(disputes::record));
  }

  @Override
  public Mono<ru.taska.api.b2b.v1.RefundPage> listRefunds(
      Mono<ru.taska.api.b2b.v1.ListRefundsRpcRequest> request) {
    return inbound(request.flatMap(refunds::listRefunds));
  }

  @Override
  public Mono<ru.taska.api.b2b.v1.Refund> getRefund(
      Mono<ru.taska.api.b2b.v1.GetRefundRpcRequest> request) {
    return inbound(request.flatMap(refunds::getRefund));
  }

  @Override
  public Mono<ru.taska.api.b2b.v1.Refund> requestFullSubscriptionRefund(
      Mono<ru.taska.api.b2b.v1.RequestFullSubscriptionRefundRpcRequest> request) {
    return inbound(request.flatMap(refunds::requestFullSubscriptionRefund));
  }

  @Override
  public Mono<ru.taska.api.b2b.v1.Refund> decideRefund(
      Mono<ru.taska.api.b2b.v1.DecideRefundRpcRequest> request) {
    return inbound(request.flatMap(refunds::decideRefund));
  }

  @Override
  public Mono<ru.taska.api.b2b.v1.Refund> submitRefund(
      Mono<ru.taska.api.b2b.v1.SubmitRefundRpcRequest> request) {
    return inbound(request.flatMap(refunds::submitRefund));
  }

  @Override
  public Mono<ru.taska.api.b2b.v1.Refund> confirmRefund(
      Mono<ru.taska.api.b2b.v1.ConfirmRefundRpcRequest> request) {
    return inbound(request.flatMap(refunds::confirmRefund));
  }

  @Override
  public Mono<ru.taska.api.b2b.v1.AutopayMandate> setAutopayConsent(
      Mono<ru.taska.api.b2b.v1.SetAutopayConsentRpcRequest> request) {
    return inbound(
        request.flatMap(
            q ->
                autopay == null
                    ? Mono.error(
                        CatalogErrors.fail(
                            ru.taska.exception.DomainStatus.UNAVAILABLE,
                            "AUTOPAY_POLICY_NOT_CONFIGURED"))
                    : autopay.consent(q)));
  }

  private SubscriptionPlanChanges changes() {
    if (changes == null)
      throw new ru.taska.exception.DomainException(
          ru.taska.exception.DomainStatus.UNAVAILABLE, "PLAN_POLICY_NOT_CONFIGURED");
    return changes;
  }

  @Override
  public Mono<ru.taska.api.b2b.v1.PlanChange> changeSubscriptionPlan(
      Mono<ru.taska.api.b2b.v1.ChangeSubscriptionPlanRpcRequest> r) {
    return inbound(r.flatMap(q -> changes().change(q)));
  }

  @Override
  public Mono<Subscription> cancelSubscriptionRenewal(
      Mono<ru.taska.api.b2b.v1.CancelSubscriptionRenewalRpcRequest> r) {
    return inbound(r.flatMap(q -> changes().cancel(q)));
  }

  @Override
  public Mono<Subscription> resumeSubscriptionRenewal(
      Mono<ru.taska.api.b2b.v1.ResumeSubscriptionRenewalRpcRequest> r) {
    return inbound(r.flatMap(q -> changes().resume(q)));
  }

  private static <T> Mono<T> inbound(Mono<T> work) {
    return RpcContextBridge.inbound(work)
        .onErrorMap(DomainException.class, GrpcExceptionMapper::toStatusRuntimeException)
        .onErrorMap(GrpcExceptionMapper::toGrpcStatus);
  }

  @Override
  public Mono<ru.taska.api.b2b.v1.Entitlement> getEntitlement(
      Mono<ru.taska.api.b2b.v1.GetEntitlementRpcRequest> request) {
    return inbound(request.flatMap(subscriptions.entitlements()::get));
  }

  @Override
  public Mono<ru.taska.api.b2b.v1.BillingProfile> getBillingProfile(
      Mono<ru.taska.api.b2b.v1.GetBillingProfileRpcRequest> request) {
    return inbound(request.flatMap(profiles::get));
  }

  @Override
  public Mono<ru.taska.api.b2b.v1.BillingProfile> putBillingProfile(
      Mono<ru.taska.api.b2b.v1.PutBillingProfileRpcRequest> request) {
    return inbound(request.flatMap(profiles::put));
  }

  @Override
  public Mono<ru.taska.api.b2b.v1.Invoice> createInvoice(
      Mono<ru.taska.api.b2b.v1.CreateInvoiceRpcRequest> request) {
    return inbound(request.flatMap(invoices::create));
  }

  @Override
  public Mono<ru.taska.api.b2b.v1.Checkout> createCheckout(
      Mono<ru.taska.api.b2b.v1.CreateCheckoutRpcRequest> request) {
    return inbound(request.flatMap(hosted::create));
  }

  @Override
  public Mono<ru.taska.api.b2b.v1.Checkout> getCheckout(
      Mono<ru.taska.api.b2b.v1.GetCheckoutRpcRequest> request) {
    return inbound(request.flatMap(hosted::get));
  }

  @Override
  public Mono<ru.taska.api.b2b.v1.Invoice> getInvoice(
      Mono<ru.taska.api.b2b.v1.GetInvoiceRpcRequest> request) {
    return inbound(request.flatMap(invoices::get));
  }

  @Override
  public Mono<ru.taska.api.b2b.v1.InvoicePage> listInvoices(
      Mono<ru.taska.api.b2b.v1.ListInvoicesRpcRequest> request) {
    return inbound(request.flatMap(invoices::list));
  }

  @Override
  public Mono<Subscription> getSubscription(Mono<GetSubscriptionRpcRequest> request) {
    return inbound(request.flatMap(subscriptions::get));
  }

  @Override
  public Mono<SubscriptionPeriodPage> listSubscriptionPeriods(
      Mono<ListSubscriptionPeriodsRpcRequest> request) {
    return inbound(request.flatMap(subscriptions::periods));
  }

  @Override
  public Mono<PlanVersion> resolvePublishedPlan(Mono<ResolvePublishedPlanRpcRequest> request) {
    return inbound(request.flatMap(catalog::resolve));
  }

  @Override
  public Mono<PlanVersion> readReferencedPlanVersion(Mono<ResolvePublishedPlanRpcRequest> request) {
    return inbound(request.flatMap(catalog::referenced));
  }

  @Override
  public Mono<PlanVersionPage> listBillingPlans(Mono<ListBillingPlansRpcRequest> request) {
    return inbound(request.flatMap(catalog::list));
  }

  @Override
  public Mono<PlanVersion> createPlanVersion(Mono<CreatePlanVersionRpcRequest> request) {
    return inbound(request.flatMap(catalog::create));
  }

  @Override
  public Mono<PlanVersion> publishPlanVersion(Mono<PublishPlanVersionRpcRequest> request) {
    return inbound(request.flatMap(catalog::publish));
  }
}
