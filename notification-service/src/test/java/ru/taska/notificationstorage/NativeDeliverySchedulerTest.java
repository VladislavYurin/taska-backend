package ru.taska.notificationstorage;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.NotificationDeliveryServiceGrpc;
import ru.taska.jobs.TenantWorkScheduler;
import ru.taska.security.tenant.ManagedServiceContexts;
import ru.taska.security.tenant.NotificationTestContext;
import ru.taska.security.tenant.RpcContextSecurity;
import ru.taska.security.tenant.VerifiedTenantContext;

class NativeDeliverySchedulerTest {
  @Test
  void disabledSchedulerCreatesNoAuthorityOrWork() {
    var contexts = mock(ManagedServiceContexts.class);
    var worker = mock(NativeDeliveryWorker.class);
    var queue = mock(TenantWorkScheduler.class);
    new NativeDeliveryScheduler(contexts, worker, queue, false).tick();
    verifyNoInteractions(contexts, worker, queue);
  }

  @Test
  void emptyQueueKeepsExplicitGlobalAccountPurpose() {
    var contexts = mock(ManagedServiceContexts.class);
    var worker = mock(NativeDeliveryWorker.class);
    var queue = mock(TenantWorkScheduler.class);
    when(queue.run(eq(4), any())).thenReturn(Mono.just(0));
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
    var scheduler = new NativeDeliveryScheduler(contexts, worker, queue, true);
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
    var queue = mock(TenantWorkScheduler.class);
    var lease = mock(TenantWorkScheduler.Lease.class);
    when(lease.tenantId()).thenReturn(tenant);
    when(queue.run(eq(4), any())).thenAnswer(invocation -> {
      Function<TenantWorkScheduler.Lease, Mono<Void>> consume = invocation.getArgument(1);
      return consume.apply(lease).thenReturn(1);
    });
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
    when(worker.run(lease)).thenReturn(VerifiedTenantContext.current().map(context -> {
      observed.add(context.tenantId());
      assertEquals("runTenantNotificationDelivery", context.action());
      return 1;
    }));
    when(worker.run(false)).thenReturn(VerifiedTenantContext.current().map(context -> {
      assertNull(context.tenantId());
      assertEquals("runAccountNotificationDelivery", context.action());
      observed.add("ACCOUNT");
      return 0;
    }));
    new NativeDeliveryScheduler(contexts, worker, queue, true).tick();
    assertEquals(List.of(tenant.toString(), "ACCOUNT"), observed);
  }
}
