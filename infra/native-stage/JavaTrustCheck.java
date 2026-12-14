import java.io.InputStream;
import java.nio.file.*;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.time.Clock;
import ru.taska.api.b2b.v1.CredentialKind;
import ru.taska.api.b2b.v1.RequestContext;
import ru.taska.api.b2b.v1.TrustedTenantContext;
import ru.taska.security.tenant.ManagedRpcTrust;
import ru.taska.security.tenant.RpcContextSecurity;

/**
 * TAS-561: loads material from native_ops.py init with the real ManagedRpcTrust.
 * Usage (JDK 21, classpath = grpc-common-lib jar and its dependencies):
 *   java -cp "$CP" JavaTrustCheck.java <TASKA_NATIVE_ROOT> <DEPLOY_ENVIRONMENT>
 * Prints identity names and verdicts only. Exit 1 on the first failure.
 */
public final class JavaTrustCheck {
  static final String[] IDENTITIES = {
    "auth-service", "api-gateway", "tenant-service", "billing-service", "project-service",
    "workflow-service", "issue-service", "notification-service", "admin-service",
    "oauth-server", "mcp-server", "taska-operator"
  };

  public static void main(String[] args) throws Exception {
    Path root = Path.of(args[0]);
    String environment = args[1];
    Path trustFile = root.resolve("trust/trust.json");
    var certificates = CertificateFactory.getInstance("X.509");
    for (String name : IDENTITIES) {
      // The constructor validates the whole snapshot and signs/verifies with active.signing.json.
      var trust =
          new ManagedRpcTrust(
              trustFile, root.resolve(name).resolve("active.signing.json"), name, environment,
              Clock.systemUTC());
      X509Certificate leaf;
      try (InputStream in = Files.newInputStream(root.resolve(name).resolve("tls.crt"))) {
        leaf = (X509Certificate) certificates.generateCertificate(in);
      }
      require(trust.peerAllowed(name, leaf), name + " leaf fingerprint accepted");
      require(!trust.peerAllowed("auth-service".equals(name) ? "api-gateway" : "auth-service", leaf),
          name + " leaf refused for another identity");
      require(trust.signingKey(name) != null, name + " signing key matches the snapshot");
    }
    var tenant =
        new ManagedRpcTrust(
            trustFile, root.resolve("tenant-service/active.signing.json"), "tenant-service",
            environment, Clock.systemUTC());
    require(
        tenant.allowed(
            service("tenant-service", "auth-service", "readFreeIdentity", "FREE_MINIMIZATION", "free:minimize"),
            "ru.taska.b2b.v1.FreeIdentityService/ReadFreeIdentity",
            new RpcContextSecurity.Policy(false, false)),
        "FREE_MINIMIZATION edge allows tenant-service -> auth-service ReadFreeIdentity");
    require(
        tenant.allowed(
            service("tenant-service", "billing-service", "listBillingPlans", "billing", "read", "catalog:resolve"),
            "ru.taska.b2b.v1.BillingService/ListBillingPlans",
            new RpcContextSecurity.Policy(false, false)),
        "billing edge allows tenant-service -> billing-service ListBillingPlans");
    require(
        !tenant.allowed(
            service("tenant-service", "auth-service", "readFreeIdentity", "FREE_MINIMIZATION", "free:identity"),
            "ru.taska.b2b.v1.FreeIdentityService/ReadFreeIdentity",
            new RpcContextSecurity.Policy(false, false)),
        "a scope outside the edge is refused");
    var operator =
        new ManagedRpcTrust(
            trustFile, root.resolve("taska-operator/active.signing.json"), "taska-operator",
            environment, Clock.systemUTC());
    require(
        operator.allowed(
            service("taska-operator", "auth-service", "startAdminEmailEnrollment", "ADMIN_EMAIL_RECOVERY",
                "admin-email:recover"),
            "ru.taska.b2b.v1.AdminEmailEnrollmentService/Start",
            new RpcContextSecurity.Policy(false, true)),
        "TAS-481 operator edge allows Start");
    System.out.println("ManagedRpcTrust accepted the snapshot for all " + IDENTITIES.length + " identities");
  }

  static RequestContext service(String issuer, String audience, String action, String purpose, String... scopes) {
    var context =
        TrustedTenantContext.newBuilder()
            .setIssuerService(issuer)
            .setAudienceService(audience)
            .setAction(action)
            .setCredentialKind(CredentialKind.CREDENTIAL_KIND_SERVICE)
            .setServicePurpose(purpose)
            .setServiceIdentity(issuer)
            .setActorGeneration("1");
    for (String scope : scopes) context.addScopes(scope);
    return RequestContext.newBuilder().setContext(context).build();
  }

  static void require(boolean ok, String what) {
    System.out.println((ok ? "ok   " : "FAIL ") + what);
    if (!ok) System.exit(1);
  }
}
