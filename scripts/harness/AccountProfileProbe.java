import com.google.protobuf.Message;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.MetadataUtils;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import mapper.GrpcErrorDetails;
import ru.taska.api.auth.profile.v1.GetUserProfileRequest;
import ru.taska.api.auth.profile.v1.GetUserProfileRequestBody;
import ru.taska.api.auth.profile.v1.ProfileServiceGrpc;
import ru.taska.api.auth.profile.v1.UpdateMyProfileRequest;
import ru.taska.api.b2b.v1.CredentialKind;
import ru.taska.api.b2b.v1.GatewayCredentialServiceGrpc;
import ru.taska.api.b2b.v1.RequestContext;
import ru.taska.api.b2b.v1.ResolveGatewayCredentialRequest;
import ru.taska.api.b2b.v1.TrustedTenantContext;
import ru.taska.api.common.v1.Header;
import ru.taska.security.tenant.FileMtlsRpcChannels;
import ru.taska.security.tenant.ManagedRpcTrust;
import ru.taska.security.tenant.RpcContextSecurity;
import ru.taska.security.tenant.RpcControlClient;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** Собственный signed RPC контур: primary credential, проверка payload и настоящий profile handler. */
public class AccountProfileProbe {
  private final JsonNode input;
  private final RpcContextSecurity security;
  private final ManagedChannel channel;
  private final TrustedTenantContext binding;

  AccountProfileProbe(Path parameters) throws Exception {
    input = JsonMapper.builder().build().readTree(Files.readAllBytes(parameters));
    Path material = Path.of(input.path("material").asText()), identity = material.resolve("api-gateway");
    var channels = new FileMtlsRpcChannels(identity.resolve("ca.crt"), identity.resolve("tls.crt"),
        identity.resolve("tls.key"), "test");
    channel = channels.create("localhost", input.path("authPort").asInt(), "auth-service");
    var auth = new RpcControlClient(channel);
    var trust = new ManagedRpcTrust(material.resolve("public/trust.json"), identity.resolve("active.signing.json"),
        "api-gateway", "test", Clock.systemUTC());
    security = new RpcContextSecurity("api-gateway", Clock.systemUTC(), trust,
        (issuer,jti,until) -> auth.consume("api-gateway",issuer,jti,until),
        (c,r,p) -> trust.allowed(c,r,p) ? auth.allowed(c,r,p) : reactor.core.publisher.Mono.just(false),
        (issuer,kid,fingerprint) -> auth.currentKey("api-gateway",issuer,kid,fingerprint));
    binding = GatewayCredentialServiceGrpc.newBlockingStub(channel).withDeadlineAfter(10,TimeUnit.SECONDS)
        .resolveGatewayCredential(ResolveGatewayCredentialRequest.newBuilder().setCredential(input.path("token").asText()).build())
        .getBinding();
  }

  private <Q extends Message> void call(String rpc, String action, boolean mutation,
      Function<RequestContext,Q> build, java.util.function.BiConsumer<ProfileServiceGrpc.ProfileServiceBlockingStub,Q> send) {
    Instant now = Instant.now();
    var claims = binding.toBuilder();
    if (binding.getCredentialKind() == CredentialKind.CREDENTIAL_KIND_WEB_GLOBAL) {
      // This probe signs the message without TenantClientInterceptor.
      String required = mutation ? "account:write" : "account:read";
      if (!binding.getScopesList().contains(required)) throw new IllegalStateException("Missing session scope");
      claims.clearScopes().addScopes(required);
    }
    var c = RequestContext.newBuilder().setHeader(Header.newBuilder().setRequestId(UUID.randomUUID().toString()).setNodeId("api-gateway"))
        .setContext(claims.setContextVersion(1).setIssuerService("api-gateway").setAudienceService("auth-service")
            .setAction(action).setIssuedAt(now.toString()).setExpiresAt(now.plusSeconds(30).toString())
            .setAssertionId(UUID.randomUUID().toString())).build();
    var policy = new RpcContextSecurity.Policy(false,mutation);
    var parent = security.authorize(c,rpc,policy).block(Duration.ofSeconds(15));
    var q = build.apply(c);
    String assertion = security.sign(parent,q,rpc,policy).block(Duration.ofSeconds(15));
    var headers = new Metadata();
    headers.put(Metadata.Key.of("x-taska-context",Metadata.ASCII_STRING_MARSHALLER),assertion);
    send.accept(ProfileServiceGrpc.newBlockingStub(channel).withDeadlineAfter(15,TimeUnit.SECONDS)
        .withInterceptors(MetadataUtils.newAttachHeadersInterceptor(headers)),q);
  }

  private void update(String actor) {
    call(ProfileServiceGrpc.getUpdateMyProfileMethod().getFullMethodName(),"updateMyProfile",true,
        c -> UpdateMyProfileRequest.newBuilder().setContext(c).setHeader(c.getHeader()).setActorUserId(actor).setDisplayName("Direct web").build(),
        (s,q) -> s.updateMyProfile(q));
  }

  private static void denied(Runnable work, String reason) {
    try { work.run(); throw new IllegalStateException("RPC не отклонил запрещённое изменение"); }
    catch (StatusRuntimeException error) {
      if (error.getStatus().getCode()!=Status.Code.PERMISSION_DENIED
          || reason!=null && !reason.equals(GrpcErrorDetails.decode(error.getTrailers()).get("reason")))
        throw new IllegalStateException("Неверный отказ RPC профиля");
    }
  }

  private void run() {
    String actor = binding.getActorUserId();
    call(ProfileServiceGrpc.getGetUserProfileMethod().getFullMethodName(),"getUserProfile",false,
        c -> GetUserProfileRequest.newBuilder().setContext(c).setHeader(c.getHeader())
            .setBody(GetUserProfileRequestBody.newBuilder().setUserId(actor)).build(), (s,q) -> s.getUserProfile(q));
    denied(() -> update(input.path("foreign").asText()),
        binding.getCredentialKind()==CredentialKind.CREDENTIAL_KIND_USER_PAT ? "SESSION_REQUIRED" : null);
    if (binding.getCredentialKind()==CredentialKind.CREDENTIAL_KIND_USER_PAT) denied(() -> update(actor),"SESSION_REQUIRED");
    else update(actor);
  }

  public static void main(String[] args) throws Exception {
    var probe = new AccountProfileProbe(Path.of(args[0]));
    try { probe.run(); System.out.println("PROFILE_PROBE_PASS"); }
    finally { probe.channel.shutdownNow().awaitTermination(5,TimeUnit.SECONDS); }
  }
}
