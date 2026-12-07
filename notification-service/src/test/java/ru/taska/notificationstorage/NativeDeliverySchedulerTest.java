package ru.taska.notificationstorage;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import java.util.*;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.NotificationDeliveryServiceGrpc;
import ru.taska.security.tenant.*;

class NativeDeliverySchedulerTest {
  @Test
  void disabledSchedulerCreatesNoAuthorityOrWork() {
    var contexts = mock(ManagedServiceContexts.class);
    var worker = mock(NativeDeliveryWorker.class);
    new NativeDeliveryScheduler(contexts, worker, false, "").tick();
    verifyNoInteractions(contexts, worker);
  }

  @Test
  void emptyAllowlistHasOnlyExplicitGlobalAccountPurpose() {
    var contexts = mock(ManagedServiceContexts.class);
    var worker = mock(NativeDeliveryWorker.class);
    var current =
        NotificationTestContext.context(
            null,
            null,
            "notification-service",
            "runAccountNotificationDelivery",
            Set.of("notifications:deliver"),
            "NOTIFICATION_DELIVERY");
    when(contexts.authorize(
            eq("NOTIFICATION_DELIVERY"),
            eq("notification-service"),
            eq(NotificationDeliveryServiceGrpc.getRunAccountMethod().getFullMethodName()),
            eq("runAccountNotificationDelivery"),
            isNull(),
            eq(Set.of("notifications:deliver")),
            eq(new RpcContextSecurity.Policy(false, false))))
        .thenReturn(Mono.just(current));
    when(worker.run(false))
        .thenReturn(
            VerifiedTenantContext.current()
                .map(
                    c -> {
                      assertNull(c.tenantId());
                      assertNull(c.actorId());
                      return 0;
                    }));
    var scheduler = new NativeDeliveryScheduler(contexts, worker, true, "");
    scheduler.tick();
    scheduler.tick();
    verify(worker, times(2)).run(false);
    verify(worker, never()).run(true);
  }

  @Test
  void tenantAndAccountRunsReceiveSeparateCurrentScopes() {
    UUID tenant = UUID.randomUUID();
    var contexts = mock(ManagedServiceContexts.class);
    var worker = mock(NativeDeliveryWorker.class);
    var observed = new ArrayList<String>();
    when(contexts.authorize(
            anyString(), anyString(), anyString(), anyString(), any(), anySet(), any()))
        .thenAnswer(
            i ->
                Mono.just(
                    NotificationTestContext.context(
                        i.getArgument(4),
                        null,
                        "notification-service",
                        i.getArgument(3),
                        i.getArgument(5),
                        i.getArgument(0))));
    when(worker.run(anyBoolean()))
        .thenAnswer(
            i ->
                VerifiedTenantContext.current()
                    .map(
                        c -> {
                          observed.add(Objects.toString(c.tenantId(), "ACCOUNT"));
                          return 0;
                        }));
    new NativeDeliveryScheduler(contexts, worker, true, tenant.toString()).tick();
    assertEquals(List.of(tenant.toString(), "ACCOUNT"), observed);
  }

  @Test
  void invalidDuplicateAndUnboundedTenantListsAreRejected() {
    var contexts = mock(ManagedServiceContexts.class);
    var worker = mock(NativeDeliveryWorker.class);
    String id = UUID.randomUUID().toString();
    for (String invalid :
        List.of(
            "missing-tenant",
            id + "," + id,
            id + ",",
            String.join(
                ",",
                java.util.stream.IntStream.range(0, 101)
                    .mapToObj(i -> UUID.randomUUID().toString())
                    .toList())))
      assertThrows(
          IllegalArgumentException.class,
          () -> new NativeDeliveryScheduler(contexts, worker, true, invalid));
    verifyNoInteractions(contexts, worker);
  }
}
