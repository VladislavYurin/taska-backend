package ru.taska.filter;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

import io.grpc.Status;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.net.InetSocketAddress;
import java.time.Clock;
import java.time.Duration;
import java.util.Arrays;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;
import ru.taska.domain.EndpointSecurity;
import ru.taska.domain.GatewayContext;
import ru.taska.error.GatewayErrorHandler;
import ru.taska.error.RestErrorMapper;
import tools.jackson.databind.ObjectMapper;

class GatewayAdmissionTest {
  final SimpleMeterRegistry meters = new SimpleMeterRegistry();

  static MockServerWebExchange request() {
    return MockServerWebExchange.from(
        MockServerHttpRequest.get("/api/v1/projects")
            .remoteAddress(new InetSocketAddress("192.0.2.1", 443))
            .header(
                "X-Forwarded-For",
                "192.0.2." + java.util.concurrent.ThreadLocalRandom.current().nextInt(2, 240))
            .header("Idempotency-Key", UUID.randomUUID().toString())
            .build());
  }

  static GatewayContext tenant(String id) throws Exception {
    var fixture = new TrustedGatewayContextTest();
    fixture.setup();
    var original = fixture.fixture.reply;
    fixture.fixture.reply =
        original.toBuilder().setBinding(original.getBinding().toBuilder().setTenantId(id)).build();
    return fixture
        .factory
        .buildContext(
            UUID.randomUUID().toString(),
            fixture.exchange("/api/v1/projects", id),
            EndpointSecurity.PROTECTED)
        .block();
  }

  @Test
  void saturatedCompanyLeavesNeighborAvailableAndLabelsBounded() throws Exception {
    var gate =
        new GatewayAdmission(
            new MockEnvironment().withProperty("gateway.admission.tenant.concurrency", "2"),
            meters,
            Clock.systemUTC());
    String a = UUID.randomUUID().toString();
    var keyA = gate.key(request(), tenant(a));
    var otherA = gate.key(request(), tenant(a));
    var keyB = gate.key(request(), tenant(UUID.randomUUID().toString()));
    assertThat(keyA.actor()).isNotEqualTo(otherA.actor());
    var one = gate.execute(keyA, Mono.never()).subscribe();
    var two = gate.execute(otherA, Mono.never()).subscribe();
    AtomicInteger starts = new AtomicInteger(), refused = new AtomicInteger();
    long[] latency = new long[100];
    try {
      for (int n = 0; n < latency.length; n++) {
        for (int i = 0; i < 10; i++)
          gate.execute(keyA, Mono.fromSupplier(starts::incrementAndGet))
              .onErrorResume(AdmissionRejected.class, e -> Mono.just(refused.incrementAndGet()))
              .block();
        long start = System.nanoTime();
        assertThat(gate.execute(keyB, Mono.just("B")).block(Duration.ofSeconds(1))).isEqualTo("B");
        latency[n] = (System.nanoTime() - start) / 1000;
      }
      Arrays.sort(latency);
      System.out.printf(
          "admission A_rejected=%d B_ok=100 B_errors=0 B_p95_us=%d B_p99_us=%d%n",
          refused.get(), latency[94], latency[98]);
      assertThat(latency[98]).isLessThan(250000L);
      assertThat(refused.get()).isEqualTo(1000);
      assertThat(starts.get()).isZero();
    } finally {
      one.dispose();
      two.dispose();
    }
    assertThat(gate.execute(keyA, Mono.just("freed")).block()).isEqualTo("freed");
    meters
        .getMeters()
        .forEach(
            m ->
                m.getId()
                    .getTags()
                    .forEach(
                        t -> {
                          assertThat(t.getKey()).isIn("scope", "outcome");
                          assertThat(t.getValue())
                              .isIn("tenant", "rejected", "admitted", "cancelled");
                        }));
  }

  @Test
  void randomKeysDoNotFundAdditionalAttemptsAndRefusalIsHttp429() throws Exception {
    var gate =
        new GatewayAdmission(
            new MockEnvironment().withProperty("gateway.admission.actor.requests", "1"),
            meters,
            Clock.systemUTC());
    var ctx = tenant(UUID.randomUUID().toString());
    var factory = mock(GatewayContextFactory.class);
    when(factory.buildContext(any(), any(), any())).thenReturn(Mono.just(ctx));
    var executor = new GatewayRequestExecutor(new RequestIdProvider(), factory, gate);
    AtomicInteger starts = new AtomicInteger();
    executor
        .execute(request(), EndpointSecurity.PROTECTED, c -> Mono.just(starts.incrementAndGet()))
        .block();
    var denied = request();
    new GatewayErrorHandler(new ObjectMapper(), new RestErrorMapper())
        .handleError(
            denied,
            catchThrowableOfType(
                AdmissionRejected.class,
                () ->
                    executor
                        .execute(
                            denied,
                            EndpointSecurity.PROTECTED,
                            c -> Mono.just(starts.incrementAndGet()))
                        .block()),
            "test")
        .block();
    assertThat(denied.getResponse().getStatusCode().value()).isEqualTo(429);
    assertThat(denied.getResponse().getHeaders().getFirst("Retry-After")).matches("[1-9][0-9]*");
    assertThat(denied.getResponse().getBodyAsString().block()).contains("RATE_LIMITED");
    assertThat(starts.get()).isEqualTo(1);
  }

  @Test
  void timeoutFreesSlotsAndRetryCannotInvokeHandlerTwice() {
    var gate =
        new GatewayAdmission(
            new MockEnvironment()
                .withProperty("gateway.admission.timeout-ms", "60")
                .withProperty("gateway.admission.public.concurrency", "1"),
            meters,
            Clock.systemUTC());
    var factory = mock(GatewayContextFactory.class);
    var context = new GatewayContext("test", "node", null);
    when(factory.buildContext(any(), any(), any())).thenReturn(Mono.just(context));
    var executor = new GatewayRequestExecutor(new RequestIdProvider(), factory, gate);
    var starts = new AtomicInteger();
    StepVerifier.create(
            executor
                .execute(
                    request(),
                    EndpointSecurity.PUBLIC,
                    c -> {
                      starts.incrementAndGet();
                      return Mono.never();
                    })
                .retry(1))
        .expectErrorMatches(e -> Status.fromThrowable(e).getCode() == Status.Code.ABORTED)
        .verify(Duration.ofSeconds(3));
    assertThat(starts.get()).isEqualTo(1);
    assertThat(meters.get("taska.gateway.admission").tag("outcome", "timeout").counter().count())
        .isEqualTo(1);
    assertThat(executor.execute(request(), EndpointSecurity.PUBLIC, c -> Mono.just("ok")).block())
        .isEqualTo("ok");
  }

  @Test
  void forgedForwardedForIgnoredAndGlobalAdminHasSeparateBoundedBudget() {
    var gate =
        new GatewayAdmission(
            new MockEnvironment()
                .withProperty("gateway.admission.public.requests", "1")
                .withProperty("gateway.admission.global.requests", "1"),
            meters,
            Clock.systemUTC());
    var publicContext = new GatewayContext("a", "node", null);
    var admin =
        new GatewayContext(
            "b",
            "node",
            ru.taska.domain.GatewayUserContext.builder()
                .userId("operator")
                .globalRole(ru.taska.domain.GlobalRole.GLOBAL_ADMIN)
                .build());
    for (var ctx : java.util.List.of(publicContext, admin)) {
      gate.execute(gate.key(request(), ctx), Mono.just("ok")).block();
      assertThatThrownBy(() -> gate.execute(gate.key(request(), ctx), Mono.just("bad")).block())
          .isInstanceOf(AdmissionRejected.class);
    }
    assertThatThrownBy(
            () ->
                new GatewayAdmission(
                    new MockEnvironment().withProperty("gateway.admission.distributed", "true"),
                    meters,
                    Clock.systemUTC()))
        .isInstanceOf(IllegalArgumentException.class);
  }
}
