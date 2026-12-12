package ru.taska.filter;

import static org.assertj.core.api.Assertions.*;

import java.nio.charset.StandardCharsets;
import java.sql.DriverManager;
import java.time.Clock;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.springframework.mock.env.MockEnvironment;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import reactor.core.publisher.Mono;

@Testcontainers
class GatewayAdmissionIntegrationTest {
  @Container static final PostgreSQLContainer<?> pg = new PostgreSQLContainer<>("postgres:16");

  @Test
  void replicasShareAtomicSlotsAndRateHistoryWithoutDependingOnClientIdentifiers()
      throws Exception {
    var env =
        new MockEnvironment()
            .withProperty("gateway.admission.distributed", "true")
            .withProperty("gateway.admission.tenant.concurrency", "1")
            .withProperty("gateway.admission.tenant.requests", "3")
            .withProperty(
                "gateway.admission.r2dbc-url",
                "r2dbc:postgresql://"
                    + pg.getUsername()
                    + ":"
                    + pg.getPassword()
                    + "@"
                    + pg.getHost()
                    + ":"
                    + pg.getMappedPort(5432)
                    + "/"
                    + pg.getDatabaseName());
    var meters = new io.micrometer.core.instrument.simple.SimpleMeterRegistry();
    var left = new GatewayAdmission(env, meters, Clock.systemUTC());
    var right = new GatewayAdmission(env, null, Clock.systemUTC());
    try (var connection =
            DriverManager.getConnection(pg.getJdbcUrl(), pg.getUsername(), pg.getPassword());
        var statement = connection.createStatement();
        var schema = getClass().getResourceAsStream("/admission-v1.sql")) {
      var a =
          left.key(
              GatewayAdmissionTest.request(),
              GatewayAdmissionTest.tenant(UUID.randomUUID().toString()));
      var b =
          left.key(
              GatewayAdmissionTest.request(),
              GatewayAdmissionTest.tenant(UUID.randomUUID().toString()));
      var starts = new AtomicInteger();
      var work = Mono.fromSupplier(starts::incrementAndGet);
      assertThatThrownBy(() -> left.execute(a, work).block())
          .isInstanceOf(io.grpc.StatusRuntimeException.class);
      assertThat(starts.get()).isZero();
      assertThat(meters.get("taska.gateway.admission").tag("outcome", "reserve_error").counter().count())
          .isEqualTo(1);
      assertThat(meters.find("taska.gateway.admission").tag("outcome", "release_error").counter())
          .isNull();
      statement.execute(new String(schema.readAllBytes(), StandardCharsets.UTF_8));
      meters.clear();
      var running = new CountDownLatch(1);
      var active =
          left.execute(a, Mono.never().doOnSubscribe(ignored -> running.countDown())).subscribe();
      try {
        assertThat(running.await(5, TimeUnit.SECONDS)).isTrue();
        assertThatThrownBy(() -> right.execute(a, work).block())
            .isInstanceOf(AdmissionRejected.class);
        assertThat(right.execute(b, work).block()).isEqualTo(1);
      } finally {
        active.dispose();
      }
      for (int i = 0; i < 100; i++) {
        try (var result =
            statement.executeQuery(
                "select count(*) from gateway_admission.attempt where active_until >"
                    + " clock_timestamp()")) {
          result.next();
          if (result.getInt(1) == 0) break;
        }
        Thread.sleep(20);
      }
      assertThat(right.execute(a, work).block()).isEqualTo(2);
      assertThat(left.execute(a, work).block()).isEqualTo(3);
      // A third replica with an empty local cache is still bound by the shared record.
      var fresh = new GatewayAdmission(env, null, Clock.systemUTC());
      try {
        assertThatThrownBy(() -> fresh.execute(a, work).block())
            .isInstanceOf(AdmissionRejected.class);
        assertThat(starts.get()).isEqualTo(3);
      } finally {
        fresh.close();
      }
      assertThat(meters.find("taska.gateway.admission").tag("outcome", "reserve_error").counter())
          .isNull();
      try (var rows = statement.executeQuery(
          "SELECT bool_and(remove_at >= started_at + interval '60 seconds') FROM gateway_admission.attempt")) {
        assertThat(rows.next()).isTrue();
        assertThat(rows.getBoolean(1)).isTrue();
      }
      // A failed cleanup must not replace the original work error or count another admission.
      statement.execute("""
          CREATE FUNCTION gateway_admission.block_release() RETURNS trigger LANGUAGE plpgsql AS $$
          BEGIN
            RAISE EXCEPTION 'fixture release failure';
          END $$;
          CREATE TRIGGER block_release BEFORE UPDATE ON gateway_admission.attempt
          FOR EACH ROW EXECUTE FUNCTION gateway_admission.block_release();
          """);
      try {
        var failure = new IllegalStateException("fixture work failure");
        assertThatThrownBy(() -> left.execute(b, Mono.error(failure)).block()).isSameAs(failure);
        assertThat(meters.get("taska.gateway.admission").tag("outcome", "release_error").counter().count())
            .isEqualTo(1);
        assertThat(meters.find("taska.gateway.admission").tag("outcome", "reserve_error").counter())
            .isNull();
      } finally {
        statement.execute("DROP TRIGGER block_release ON gateway_admission.attempt");
        statement.execute("DROP FUNCTION gateway_admission.block_release()");
      }
    } finally {
      meters.close();
      left.close();
      right.close();
    }
  }
}
