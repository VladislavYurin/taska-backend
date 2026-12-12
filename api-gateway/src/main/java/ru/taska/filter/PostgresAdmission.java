package ru.taska.filter;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.r2dbc.pool.ConnectionPool;
import io.r2dbc.pool.ConnectionPoolConfiguration;
import io.r2dbc.spi.Connection;
import io.r2dbc.spi.ConnectionFactories;
import io.r2dbc.spi.Statement;
import java.time.Duration;
import java.util.UUID;
import java.util.function.Function;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/** The gateway owns a separate, disposable coordination database. No service data is read. */
final class PostgresAdmission {
  private final ConnectionPool pool;
  private final int windowSeconds, leaseMillis;

  PostgresAdmission(String url, int windowSeconds, int timeoutMillis) {
    this.windowSeconds = windowSeconds;
    leaseMillis = timeoutMillis + 5000; // includes the bounded acquisition round trip
    try {
      pool =
          new ConnectionPool(
              ConnectionPoolConfiguration.builder(ConnectionFactories.get(url))
                  .initialSize(0)
                  .maxSize(16)
                  .acquireRetry(0)
                  .maxAcquireTime(Duration.ofSeconds(1))
                  .build());
    } catch (RuntimeException invalid) {
      throw new IllegalArgumentException("Invalid gateway admission store");
    }
  }

  <T> Mono<T> withLease(
      GatewayAdmission.Key key, Mono<T> work, Runnable reserveFailed, Runnable releaseFailed) {
    return Mono.usingWhen(
        reserve(key).doOnError(StatusRuntimeException.class, error -> reserveFailed.run()),
        id -> work,
        id -> release(id, releaseFailed),
        (id, error) -> release(id, releaseFailed),
        id -> release(id, releaseFailed));
  }

  private Mono<UUID> reserve(GatewayAdmission.Key key) {
    UUID id = UUID.randomUUID();
    return run(c ->
            c.createStatement("select gateway_admission.reserve($1,$2,$3,$4,$5,$6,$7,$8,$9)")
                .bind(0, key.owner())
                .bind(1, key.actor())
                .bind(2, id)
                .bind(3, windowSeconds)
                .bind(4, leaseMillis)
                .bind(5, key.total().requests())
                .bind(6, key.individual().requests())
                .bind(7, key.total().concurrency())
                .bind(8, key.individual().concurrency()))
        .onErrorMap(
            error ->
                Status.UNAVAILABLE
                    .withDescription("Admission store unavailable")
                    .asRuntimeException())
        .flatMap(retry -> retry == 0 ? Mono.just(id) : Mono.error(new AdmissionRejected(retry)));
  }

  private Mono<Void> release(UUID id, Runnable failed) {
    return run(c ->
            c.createStatement(
                    "update gateway_admission.attempt set active_until='epoch' where id=$1"
                        + " returning 1")
                .bind(0, id))
        .then()
        .onErrorResume(
            error -> {
              failed.run();
              return Mono.empty();
            });
  }

  private Mono<Integer> run(Function<Connection, Statement> query) {
    return Mono.usingWhen(
            pool.create(),
            c ->
                Flux.from(query.apply(c).execute())
                    .flatMap(result -> result.map((row, meta) -> row.get(0, Integer.class)))
                    .single(),
            Connection::close)
        .timeout(Duration.ofSeconds(2));
  }

  void close() {
    pool.dispose();
  }
}
