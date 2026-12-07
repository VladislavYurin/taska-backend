package ru.taska.billing;

import static org.junit.jupiter.api.Assertions.*;
import static ru.taska.billing.SubscriptionIntegrationTest.*;

import java.util.*;
import org.junit.jupiter.api.*;
import org.springframework.r2dbc.connection.R2dbcTransactionManager;
import org.springframework.transaction.reactive.TransactionalOperator;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.*;
import reactor.core.publisher.*;
import reactor.core.scheduler.Schedulers;

@Testcontainers
@Timeout(120)
class PlanTermsScanIntegrationTest {
  @Container static final PostgreSQLContainer<?> database = SubscriptionIntegrationTest.pg;
  final SubscriptionIntegrationTest f = new SubscriptionIntegrationTest();
  PlanTermsScan scan;
  List<UUID> tenants;

  @BeforeAll
  static void setup() throws Exception {
    SubscriptionIntegrationTest.setup();
  }

  @AfterAll
  static void close() {
    SubscriptionIntegrationTest.close();
  }

  @BeforeEach
  void seed() {
    f.reset();
    scan = new PlanTermsScan(db, TransactionalOperator.create(new R2dbcTransactionManager(pool)));
    tenants = new ArrayList<>();
    for (int i = 0; i < 7; i++) {
      UUID t = UUID.randomUUID();
      tenants.add(t);
      f.init(t, FREE, "init").block(WAIT);
    }
    // PostgreSQL uuid ordering is unsigned byte order (canonical UUID text), not UUID.compareTo.
    tenants.sort(Comparator.comparing(UUID::toString));
  }

  @Test
  void boundedCursorPersistsAcrossRestartAndReturnsToFailedOrInterruptedBatch() {
    assertEquals(tenants.subList(0, 3), scan.claim(3).block(WAIT));
    var restarted =
        new PlanTermsScan(db, TransactionalOperator.create(new R2dbcTransactionManager(pool)));
    assertEquals(tenants.subList(3, 6), restarted.claim(3).block(WAIT));
    assertEquals(tenants.subList(6, 7), restarted.claim(3).block(WAIT));
    assertEquals(tenants.subList(0, 3), restarted.claim(3).block(WAIT));
    assertEquals(
        0L,
        db.sql("SELECT count(*) n FROM taska.subscriptions")
            .map((r, m) -> r.get("n", Long.class))
            .one()
            .block(WAIT));
  }

  @Test
  void concurrentClaimsAreDisjointUntilTheCursorWraps() {
    var batches =
        Flux.range(0, 3)
            .flatMap(i -> scan.claim(2).subscribeOn(Schedulers.boundedElastic()), 3)
            .collectList()
            .block(WAIT);
    assertNotNull(batches);
    var unique = new HashSet<UUID>();
    for (var batch : batches) {
      assertEquals(2, batch.size());
      for (UUID t : batch) assertTrue(unique.add(t));
    }
    assertEquals(new HashSet<>(tenants.subList(0, 6)), unique);
    assertEquals(tenants.subList(6, 7), scan.claim(2).block(WAIT));
  }

  @Test
  void invalidBatchCannotAdvanceCursor() {
    assertThrows(Exception.class, () -> scan.claim(0).block(WAIT));
    assertThrows(Exception.class, () -> scan.claim(21).block(WAIT));
    assertEquals(tenants.subList(0, 1), scan.claim(1).block(WAIT));
  }
}
