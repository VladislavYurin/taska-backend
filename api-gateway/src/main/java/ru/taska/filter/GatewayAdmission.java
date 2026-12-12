package ru.taska.filter;

import io.grpc.Status;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PreDestroy;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.Duration;
import java.util.HexFormat;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.env.Environment;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;
import ru.taska.domain.GatewayContext;
import ru.taska.security.SignupClientAddress;
import ru.taska.security.tenant.RpcContextBridge;

/**
 * Transport capacity only. The key is derived after credential verification, never from URL or
 * request IDs.
 */
final class GatewayAdmission {
  record Limits(int requests, int concurrency) {}

  record Key(String scope, String owner, String actor, Limits total, Limits individual) {}

  private final Limits tenant, actor, global, anonymous;
  private final int windowSeconds, timeoutMillis;
  private final SignupClientAddress addresses;
  private final LocalAdmission local;
  private final PostgresAdmission shared;
  private final MeterRegistry meters;

  @Autowired
  GatewayAdmission(Environment env, ObjectProvider<MeterRegistry> meters) {
    this(env, meters.getIfAvailable(), Clock.systemUTC());
  }

  static GatewayAdmission local() {
    var defaults = new StandardEnvironment();
    defaults
        .getPropertySources()
        .remove(StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME);
    defaults
        .getPropertySources()
        .remove(StandardEnvironment.SYSTEM_PROPERTIES_PROPERTY_SOURCE_NAME);
    return new GatewayAdmission(defaults, null, Clock.systemUTC());
  }

  GatewayAdmission(Environment env, MeterRegistry meters, Clock clock) {
    this.meters = meters;
    addresses = new SignupClientAddress(env.getProperty("signup.trusted-proxy-cidrs", ""));
    tenant = limits(env, "tenant", 1200, 64);
    actor = limits(env, "actor", 300, 16);
    global = limits(env, "global", 300, 16);
    anonymous = limits(env, "public", 240, 12);
    timeoutMillis = number(env, "timeout-ms", 60000, 600000);
    windowSeconds = number(env, "window-seconds", 60, 86400);
    local = new LocalAdmission(clock, windowSeconds, number(env, "max-keys", 30000, 1000000));
    String url = env.getProperty("gateway.admission.r2dbc-url", "");
    if (url.isBlank() && env.getProperty("gateway.admission.distributed", Boolean.class, false))
      throw new IllegalArgumentException("Shared admission store required");
    shared = url.isBlank() ? null : new PostgresAdmission(url, windowSeconds, timeoutMillis);
  }

  private static Limits limits(Environment env, String name, int requests, int concurrency) {
    return new Limits(
        number(env, name + ".requests", requests, 1000000),
        number(env, name + ".concurrency", concurrency, 10000));
  }

  private static int number(Environment env, String property, int fallback, int max) {
    int value = env.getProperty("gateway.admission." + property, Integer.class, fallback);
    if (value < 1 || value > max)
      throw new IllegalArgumentException("Invalid gateway admission " + property);
    return value;
  }

  Key key(ServerWebExchange exchange, GatewayContext context) {
    var verified = context.verified();
    if (verified != null) {
      String credential =
          RpcContextBridge.details(verified).getContext().getCredentialKind().name();
      String company = verified.tenantId();
      if (company != null && !company.isBlank())
        return new Key(
            "tenant",
            digest("tenant", company),
            digest(company, verified.actorId(), credential),
            tenant,
            actor);
      return globalKey(verified.actorId(), credential);
    }
    var user = context.userContext();
    if (user != null) return globalKey(user.userId(), user.tokenKind().name());
    String peer = digest("public", addresses.resolve(exchange));
    return new Key("public", peer, peer, anonymous, anonymous);
  }

  private Key globalKey(String user, String credential) {
    return new Key(
        "global", digest("global", user), digest("global", user, credential), global, global);
  }

  private static String digest(String... segments) {
    try {
      return HexFormat.of()
          .formatHex(
              MessageDigest.getInstance("SHA-256")
                  .digest(String.join("\u0000", segments).getBytes(StandardCharsets.UTF_8)));
    } catch (NoSuchAlgorithmException impossible) {
      throw new IllegalStateException(impossible);
    }
  }

  <T> Mono<T> execute(Key key, Mono<T> work) {
    return Mono.using(
            () -> local.reserve(key),
            unused ->
                shared == null
                    ? dispatch(key, work)
                    : shared.withLease(
                        key,
                        Mono.defer(() -> dispatch(key, work)),
                        () -> record(key, "reserve_error"),
                        () -> record(key, "release_error")),
            Runnable::run,
            true)
        .doOnError(AdmissionRejected.class, e -> record(key, "rejected"));
  }

  private <T> Mono<T> dispatch(Key key, Mono<T> work) {
    record(key, "admitted");
    return work.timeout(
            Duration.ofMillis(timeoutMillis),
            Mono.defer(
                () -> {
                  record(key, "timeout");
                  return Mono.error(
                      Status.DEADLINE_EXCEEDED
                          .withDescription("Gateway deadline exceeded")
                          .asRuntimeException());
                }))
        .doOnCancel(() -> record(key, "cancelled"));
  }

  private void record(Key key, String outcome) {
    if (meters != null)
      meters
          .counter("taska.gateway.admission", "scope", key.scope(), "outcome", outcome)
          .increment();
  }

  @PreDestroy
  void close() {
    if (shared != null) shared.close();
  }
}
