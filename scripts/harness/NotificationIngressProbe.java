import com.google.protobuf.Message;
import io.grpc.*;
import io.grpc.stub.MetadataUtils;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.TimeUnit;
import ru.taska.api.b2b.v1.*;
import ru.taska.api.common.v1.Header;
import ru.taska.api.notification.v1.*;
import ru.taska.security.tenant.*;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** Owned local mTLS/JWS source admission. No parameters, contacts or event bodies are printed. */
public final class NotificationIngressProbe implements AutoCloseable {
  private final JsonNode input;
  private final String issuer;
  private final ManagedChannel authChannel, target;
  private final RpcContextSecurity security;
  private final ManagedServiceContexts contexts;

  NotificationIngressProbe(Path path) throws Exception {
    input = JsonMapper.builder().build().readTree(Files.readAllBytes(path));
    issuer = value("issuer");
    Path material = Path.of(value("material")), identity = material.resolve(issuer);
    var channels =
        new FileMtlsRpcChannels(
            identity.resolve("ca.crt"),
            identity.resolve("tls.crt"),
            identity.resolve("tls.key"),
            "test");
    authChannel = channels.create("localhost", input.path("authPort").asInt(), "auth-service");
    String audience =
        Set.of("contact", "recoveryOutbox", "classicValidate").contains(value("mode"))
            ? "auth-service"
            : "notification-service";
    target =
        channels.create(
            "localhost",
            input.path("targetPort").asInt(),
            input.hasNonNull("targetService") ? value("targetService") : audience);
    var auth = new RpcControlClient(authChannel);
    var trust =
        new ManagedRpcTrust(
            material.resolve("public/trust.json"),
            identity.resolve("active.signing.json"),
            issuer,
            "test",
            Clock.systemUTC());
    security =
        new RpcContextSecurity(
            issuer,
            Clock.systemUTC(),
            trust,
            (i, j, t) -> auth.consume(issuer, i, j, t),
            (c, r, p) ->
                trust.allowed(c, r, p)
                    ? auth.allowed(c, r, p)
                    : reactor.core.publisher.Mono.just(false),
            (i, k, f) -> auth.currentKey(issuer, i, k, f));
    contexts = new ManagedServiceContexts(issuer, trust, security);
  }

  private String value(String key) {
    return input.path(key).asString();
  }

  private Metadata headers(
      VerifiedTenantContext context,
      Message request,
      String rpc,
      RpcContextSecurity.Policy policy) {
    String signed = security.sign(context, request, rpc, policy).block(Duration.ofSeconds(15));
    var headers = new Metadata();
    headers.put(Metadata.Key.of("x-taska-context", Metadata.ASCII_STRING_MARSHALLER), signed);
    return headers;
  }

  private VerifiedTenantContext context(
      String audience, String rpc, String action, boolean tenant, String scope, String purpose) {
    return contexts
        .authorize(
            purpose,
            audience,
            rpc,
            action,
            tenant ? UUID.fromString(value("tenant")) : null,
            input.hasNonNull("scopes")
                ? input
                    .path("scopes")
                    .valueStream()
                    .map(JsonNode::asString)
                    .collect(java.util.stream.Collectors.toSet())
                : Set.of(scope),
            new RpcContextSecurity.Policy(tenant, false))
        .block(Duration.ofSeconds(15));
  }

  private Object execute() {
    String mode = value("mode"),
        purpose = input.hasNonNull("purpose") ? value("purpose") : "NOTIFICATION_INGEST";
    if (mode.equals("classicValidate")) {
      var result =
          ru.taska.api.auth.v1.AuthServiceGrpc.newBlockingStub(target)
              .withDeadlineAfter(25, TimeUnit.SECONDS)
              .validateAccessToken(
                  ru.taska.api.auth.v1.ValidateAccessTokenRequest.newBuilder()
                      .setHeader(
                          Header.newBuilder()
                              .setRequestId(UUID.randomUUID().toString())
                              .setNodeId("api-gateway"))
                      .setBody(
                          ru.taska.api.auth.v1.ValidateAccessTokenRequestBody.newBuilder()
                              .setAccessToken(value("token")))
                      .build());
      if (!result.getUserContext().getUserId().equals(value("user")))
        throw new IllegalStateException("Incorrect own token subject");
      return Map.of("validated", true);
    }
    if (mode.equals("termsRun") || mode.equals("termsRunTenant")) {
      boolean tenant = mode.equals("termsRunTenant");
      String rpc =
          tenant
              ? PlanTermsServiceGrpc.getRunTenantMethod().getFullMethodName()
              : PlanTermsServiceGrpc.getRunMethod().getFullMethodName();
      var c =
          context(
              "billing-service",
              rpc,
              tenant ? "runTenantPlanTerms" : "runPlanTerms",
              tenant,
              "billing:terms",
              purpose);
      var stub =
          PlanTermsServiceGrpc.newBlockingStub(target).withDeadlineAfter(30, TimeUnit.SECONDS);
      if (tenant) {
        var q =
            RunTenantPlanTermsRequest.newBuilder()
                .setContext(RpcContextBridge.details(c))
                .setTenantId(value("tenant"))
                .build();
        return Map.of(
            "processed",
            stub.withInterceptors(
                    MetadataUtils.newAttachHeadersInterceptor(
                        headers(c, q, rpc, new RpcContextSecurity.Policy(true, true))))
                .runTenant(q)
                .getProcessed());
      }
      var q = RunPlanTermsRequest.newBuilder().setContext(RpcContextBridge.details(c)).build();
      return Map.of(
          "processed",
          stub.withInterceptors(
                  MetadataUtils.newAttachHeadersInterceptor(
                      headers(c, q, rpc, new RpcContextSecurity.Policy(false, true))))
              .run(q)
              .getProcessed());
    }
    if (mode.equals("termsOwner")) {
      String rpc = PlanTermsOwnerServiceGrpc.getGetOwnerMethod().getFullMethodName();
      var c =
          context("tenant-service", rpc, "getPlanTermsOwner", true, "notifications:owner", purpose);
      var q =
          PlanTermsOwnerRequest.newBuilder()
              .setContext(RpcContextBridge.details(c))
              .setTenantId(value("tenant"))
              .build();
      var owner =
          PlanTermsOwnerServiceGrpc.newBlockingStub(target)
              .withDeadlineAfter(10, TimeUnit.SECONDS)
              .withInterceptors(
                  MetadataUtils.newAttachHeadersInterceptor(
                      headers(c, q, rpc, new RpcContextSecurity.Policy(true, false))))
              .getOwner(q);
      if (!owner.getOwnerId().equals(value("user")))
        throw new IllegalStateException("Owner mismatch");
      return Map.of("verified", true);
    }
    if (mode.equals("accountDeletionOutbox")) {
      String rpc = AccountDeletionServiceGrpc.getRunOutboxMethod().getFullMethodName();
      var c =
          context(
              "auth-service",
              rpc,
              "runAccountDeletionOutbox",
              false,
              "account-security:dispatch",
              purpose);
      var q =
          AccountDeletionReadRequest.newBuilder().setContext(RpcContextBridge.details(c)).build();
      AccountDeletionServiceGrpc.newBlockingStub(target)
          .withDeadlineAfter(25, TimeUnit.SECONDS)
          .withInterceptors(
              MetadataUtils.newAttachHeadersInterceptor(
                  headers(c, q, rpc, new RpcContextSecurity.Policy(false, false))))
          .runOutbox(q);
      return Map.of("dispatched", true);
    }
    if (mode.equals("emailChangeOutbox")) {
      String rpc = AccountEmailChangeServiceGrpc.getRunOutboxMethod().getFullMethodName();
      var c =
          context(
              "auth-service",
              rpc,
              "runEmailChangeOutbox",
              false,
              "account-security:dispatch",
              purpose);
      var q =
          RunEmailChangeOutboxRequest.newBuilder().setContext(RpcContextBridge.details(c)).build();
      var result =
          AccountEmailChangeServiceGrpc.newBlockingStub(target)
              .withDeadlineAfter(25, TimeUnit.SECONDS)
              .withInterceptors(
                  MetadataUtils.newAttachHeadersInterceptor(
                      headers(c, q, rpc, new RpcContextSecurity.Policy(false, false))))
              .runOutbox(q);
      return Map.of("dispatched", result.getDispatched());
    }
    if (mode.equals("recoveryOutbox")) {
      String rpc = PasswordRecoveryServiceGrpc.getRunOutboxMethod().getFullMethodName();
      var c =
          context(
              "auth-service",
              rpc,
              "runPasswordRecoveryOutbox",
              false,
              "recovery:dispatch",
              purpose);
      var q =
          RunPasswordRecoveryOutboxRequest.newBuilder()
              .setContext(RpcContextBridge.details(c))
              .build();
      var result =
          PasswordRecoveryServiceGrpc.newBlockingStub(target)
              .withDeadlineAfter(25, TimeUnit.SECONDS)
              .withInterceptors(
                  MetadataUtils.newAttachHeadersInterceptor(
                      headers(c, q, rpc, new RpcContextSecurity.Policy(false, false))))
              .runOutbox(q);
      return Map.of("dispatched", result.getDispatched());
    }
    if (mode.equals("contact")) {
      String rpc = NotificationContactServiceGrpc.getReadMethod().getFullMethodName();
      var c =
          context(
              "auth-service",
              rpc,
              "readNotificationContact",
              false,
              "notifications:contact",
              purpose);
      var q =
          NotificationContactRequest.newBuilder()
              .setContext(RpcContextBridge.details(c))
              .setUserId(value("user"))
              .build();
      var result =
          NotificationContactServiceGrpc.newBlockingStub(target)
              .withDeadlineAfter(25, TimeUnit.SECONDS)
              .withInterceptors(
                  MetadataUtils.newAttachHeadersInterceptor(
                      headers(c, q, rpc, new RpcContextSecurity.Policy(false, false))))
              .read(q);
      if (input.hasNonNull("expectedEmail") && !result.getEmail().equals(value("expectedEmail")))
        throw new IllegalStateException("Current contact mismatch");
      return Map.of(
          "found",
          result.getFound(),
          "active",
          result.getActive(),
          "version",
          result.getContactVersion());
    }
    if (mode.equals("runTenant") || mode.equals("runAccount")) {
      boolean tenant = mode.equals("runTenant");
      String rpc =
          tenant
              ? NotificationDeliveryServiceGrpc.getRunTenantMethod().getFullMethodName()
              : NotificationDeliveryServiceGrpc.getRunAccountMethod().getFullMethodName();
      var c =
          context(
              "notification-service",
              rpc,
              tenant ? "runTenantNotificationDelivery" : "runAccountNotificationDelivery",
              tenant,
              "notifications:deliver",
              purpose);
      var q =
          RunNotificationDeliveryRequest.newBuilder()
              .setContext(RpcContextBridge.details(c))
              .build();
      var stub =
          NotificationDeliveryServiceGrpc.newBlockingStub(target)
              .withDeadlineAfter(25, TimeUnit.SECONDS)
              .withInterceptors(
                  MetadataUtils.newAttachHeadersInterceptor(
                      headers(c, q, rpc, new RpcContextSecurity.Policy(tenant, false))));
      var result = tenant ? stub.runTenant(q) : stub.runAccount(q);
      return Map.of("claimed", result.getClaimed());
    }
    if (mode.equals("forgedPreferences")) return preferences();
    boolean account = mode.equals("account"), owner = mode.equals("owner");
    String rpc =
        owner
            ? NotificationIngressServiceGrpc.getCreateOwnerNoticeMethod().getFullMethodName()
            : account
                ? NotificationIngressServiceGrpc.getPublishAccountEventMethod().getFullMethodName()
                : NotificationIngressServiceGrpc.getPublishTenantEventMethod().getFullMethodName();
    String action =
        owner
            ? "createOwnerNotificationNotice"
            : account ? "publishAccountNotificationEvent" : "publishTenantNotificationEvent";
    var c =
        context("notification-service", rpc, action, !account, "notifications:publish", purpose);
    var stub =
        NotificationIngressServiceGrpc.newBlockingStub(target)
            .withDeadlineAfter(30, TimeUnit.SECONDS);
    NotificationAdmission result;
    if (owner) {
      var q =
          CreateOwnerNoticeRequest.newBuilder()
              .setContext(RpcContextBridge.details(c))
              .setTenantId(value("tenant"))
              .setNoticeId(value("eventId"))
              .setOwnerUserId(value("user"))
              .setPurpose(CreateOwnerNoticeRequest.PurposeValue.PURPOSE_BANK_RENEWAL)
              .build();
      result =
          stub.withInterceptors(
                  MetadataUtils.newAttachHeadersInterceptor(
                      headers(c, q, rpc, new RpcContextSecurity.Policy(true, false))))
              .createOwnerNotice(q);
    } else {
      var q =
          NotificationEventRequest.newBuilder()
              .setContext(RpcContextBridge.details(c))
              .setEventJson(value("eventJson"))
              .build();
      stub =
          stub.withInterceptors(
              MetadataUtils.newAttachHeadersInterceptor(
                  headers(c, q, rpc, new RpcContextSecurity.Policy(!account, false))));
      result = account ? stub.publishAccountEvent(q) : stub.publishTenantEvent(q);
    }
    return Map.of(
        "eventId",
        result.getEventId(),
        "inbox",
        result.getInboxCreated(),
        "deliveries",
        result.getDeliveryRequestsCreated(),
        "acceptedAt",
        result.getAcceptedAt());
  }

  private Object preferences() {
    String rpc = NotificationSettingsServiceGrpc.getGetPreferencesMethod().getFullMethodName();
    Instant now = Instant.now();
    var q =
        NotificationSettingsUserRequest.newBuilder()
            .setUserId(value("user"))
            .setEmail("forged@harness.invalid")
            .setHeader(
                Header.newBuilder()
                    .setNodeId("owned-probe")
                    .setRequestId(UUID.randomUUID().toString()))
            .build();
    var claims =
        TrustedTenantContext.newBuilder()
            .setContextVersion(1)
            .setCredentialKind(CredentialKind.CREDENTIAL_KIND_WEB_TENANT)
            .setActorUserId(value("user"))
            .setActorGeneration("1")
            .setMembershipGeneration("1")
            .setTenantId(value("tenant"))
            .setCredentialId(value("credential"))
            .setSessionId(value("credential"))
            .addScopes("read")
            .setIssuerService(issuer)
            .setAudienceService("notification-service")
            .setAction("getPreferences")
            .setIssuedAt(now.toString())
            .setExpiresAt(now.plusSeconds(30).toString())
            .setAssertionId(UUID.randomUUID().toString());
    var raw = RequestContext.newBuilder().setHeader(q.getHeader()).setContext(claims).build();
    var c =
        security
            .authorize(raw, rpc, new RpcContextSecurity.Policy(true, false))
            .block(Duration.ofSeconds(15));
    q = q.toBuilder().setContext(RpcContextBridge.details(c)).build();
    var result =
        NotificationSettingsServiceGrpc.newBlockingStub(target)
            .withDeadlineAfter(25, TimeUnit.SECONDS)
            .withInterceptors(
                MetadataUtils.newAttachHeadersInterceptor(
                    headers(c, q, rpc, new RpcContextSecurity.Policy(true, false))))
            .getPreferences(q);
    if (!result.getEmail().equals(value("expectedEmail")))
      throw new IllegalStateException("Request email overrode current primary");
    return Map.of("currentContact", "PASS");
  }

  public void close() throws Exception {
    target.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
    authChannel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
  }

  public static void main(String[] args) throws Exception {
    try (var probe = new NotificationIngressProbe(Path.of(args[0]))) {
      Object result;
      try {
        result = probe.execute();
        if (probe.input.hasNonNull("expectedStatus"))
          throw new IllegalStateException("Unexpected admission");
      } catch (StatusRuntimeException error) {
        if (!probe.input.hasNonNull("expectedStatus")
            || !error.getStatus().getCode().name().equals(probe.value("expectedStatus")))
          throw error;
        result = Map.of("denial", "PASS", "status", error.getStatus().getCode().name());
      }
      System.out.println(JsonMapper.builder().build().writeValueAsString(result));
    }
  }
}
