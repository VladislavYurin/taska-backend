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
public final class AdminEmailOperator implements AutoCloseable {
  private final JsonNode input;
  private final String issuer;
  private final ManagedChannel authChannel, target;
  private final RpcContextSecurity security;
  private final ManagedServiceContexts contexts;

  AdminEmailOperator(Path path) throws Exception {
    input = JsonMapper.builder().build().readTree(Files.readAllBytes(path));
    issuer = value("issuer");
    Path material = Path.of(value("material")), identity = material.resolve(issuer);
    var channels =
        new FileMtlsRpcChannels(
            identity.resolve("ca.crt"),
            identity.resolve("tls.crt"),
            identity.resolve("tls.key"),
            value("environment"));
    authChannel = channels.create("localhost", input.path("authPort").asInt(), "auth-service");
    target = channels.create("localhost", input.path("authPort").asInt(), "auth-service");
    var auth = new RpcControlClient(authChannel);
    var trust =
        new ManagedRpcTrust(
            material.resolve("public/trust.json"),
            identity.resolve("active.signing.json"),
            issuer,
            value("environment"),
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
    if (input.hasNonNull("token")) {
      var binding =
          GatewayCredentialServiceGrpc.newBlockingStub(authChannel)
              .withDeadlineAfter(10, TimeUnit.SECONDS)
              .resolveGatewayCredential(
                  ResolveGatewayCredentialRequest.newBuilder()
                      .setCredential(value("token"))
                      .build())
              .getBinding();
      if (binding.getCredentialKind() != CredentialKind.CREDENTIAL_KIND_WEB_GLOBAL
          || !binding.hasActorUserId()
          || !binding.hasSessionId())
        throw new IllegalArgumentException("Expected a global web session");
      Instant now = Instant.now();
      var request =
          RequestContext.newBuilder()
              .setHeader(
                  Header.newBuilder().setRequestId(UUID.randomUUID().toString()).setNodeId(issuer))
              .setContext(
                  binding.toBuilder()
                      .clearScopes()
                      .addScopes("account:write")
                      .setContextVersion(1)
                      .setIssuerService(issuer)
                      .setAudienceService(audience)
                      .setAction(action)
                      .setAssertionId(UUID.randomUUID().toString())
                      .setIssuedAt(now.toString())
                      .setExpiresAt(now.plusSeconds(30).toString()))
              .build();
      return security
          .authorize(request, rpc, new RpcContextSecurity.Policy(false, true))
          .block(Duration.ofSeconds(15));
    }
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
            new RpcContextSecurity.Policy(tenant, true))
        .block(Duration.ofSeconds(15));
  }

  private void run() {
    boolean start = value("mode").equals("start");
    if (!start && !value("mode").equals("confirm"))
      throw new IllegalArgumentException("Expected start or confirm");
    String rpc =
        start
            ? AdminEmailEnrollmentServiceGrpc.getStartMethod().getFullMethodName()
            : AdminEmailEnrollmentServiceGrpc.getConfirmMethod().getFullMethodName();
    var c =
        context(
            "auth-service",
            rpc,
            start ? "startAdminEmailEnrollment" : "confirmAdminEmailEnrollment",
            false,
            "admin-email:recover",
            "ADMIN_EMAIL_RECOVERY");
    var stub =
        AdminEmailEnrollmentServiceGrpc.newBlockingStub(target)
            .withDeadlineAfter(25, TimeUnit.SECONDS);
    var mutation = MutationOptions.newBuilder().setIdempotencyKey(value("key"));
    if (start) {
      var q =
          StartAdminEmailRequest.newBuilder()
              .setContext(RpcContextBridge.details(c))
              .setUserId(value("user"))
              .setNewEmail(value("email"))
              .setReason(value("reason"))
              .setMutation(mutation)
              .build();
      var result =
          stub.withInterceptors(
                  MetadataUtils.newAttachHeadersInterceptor(
                      headers(c, q, rpc, new RpcContextSecurity.Policy(false, true))))
              .start(q);
      System.out.println(
          JsonMapper.builder()
              .build()
              .writeValueAsString(
                  Map.of(
                      "challengeId",
                      result.getChallengeId(),
                      "purpose",
                      result.getPurpose(),
                      "expiresAt",
                      result.getExpiresAt(),
                      "maskedDestination",
                      result.getMaskedDestination())));
    } else {
      var q =
          ConfirmAdminEmailRequest.newBuilder()
              .setContext(RpcContextBridge.details(c))
              .setUserId(value("user"))
              .setChallengeId(value("challenge"))
              .setCode(value("code"))
              .setMutation(mutation)
              .build();
      stub.withInterceptors(
              MetadataUtils.newAttachHeadersInterceptor(
                  headers(c, q, rpc, new RpcContextSecurity.Policy(false, true))))
          .confirm(q);
      System.out.println("{\"confirmed\":true}");
    }
  }

  @Override
  public void close() throws Exception {
    target.shutdownNow();
    authChannel.shutdownNow();
    target.awaitTermination(5, TimeUnit.SECONDS);
    authChannel.awaitTermination(5, TimeUnit.SECONDS);
  }

  public static void main(String[] args) throws Exception {
    try (var operator = new AdminEmailOperator(Path.of(args[0]))) {
      operator.run();
    } catch (Exception error) {
      System.err.println("Admin email operation failed: " + Status.fromThrowable(error).getCode());
      System.exit(1);
    }
  }
}
