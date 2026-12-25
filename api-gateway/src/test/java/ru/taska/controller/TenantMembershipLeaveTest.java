package ru.taska.controller;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.util.UUID;
import java.util.function.Function;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.MutationOptions;
import ru.taska.api.b2b.v1.Operation;
import ru.taska.domain.EndpointSecurity;
import ru.taska.domain.GatewayContext;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.filter.GatewayRequestExecutor;
import ru.taska.service.TenantManagementClient;

class TenantMembershipLeaveTest {
  private final UUID tenant = UUID.randomUUID();
  private final String key = UUID.randomUUID().toString();
  private final GatewayRequestExecutor executor = mock(GatewayRequestExecutor.class);
  private final TenantManagementClient client = mock(TenantManagementClient.class);
  private final TenantManagementController controller = new TenantManagementController(executor, client);

  @BeforeEach
  @SuppressWarnings("unchecked")
  void executeProtectedAction() {
    doAnswer(invocation -> Mono.defer(() -> ((Function<GatewayContext, Mono<Object>>)
        invocation.getArgument(2)).apply(new GatewayContext("owned", "api-gateway", null))))
        .when(executor).execute(any(), eq(EndpointSecurity.PROTECTED), any());
    when(client.leave(eq(tenant), eq(true), any(), any()))
        .thenReturn(Mono.just(Operation.newBuilder().setState(Operation.StateValue.STATE_SUCCEEDED).build()));
  }

  void leave(String... versions) {
    var request = MockServerHttpRequest.post("/api/v1/tenants/" + tenant + "/leave")
        .header("Idempotency-Key", key);
    if (versions.length > 0) request.header("If-Match", versions);
    var exchange = MockServerWebExchange.from(request.body("{\"confirmed\":true}"));
    assertEquals(202, controller.leave(tenant, exchange).block().getStatusCode().value());
  }

  @Test
  void absentVersionRemainsOptional() {
    leave();
    var mutation = ArgumentCaptor.forClass(MutationOptions.class);
    verify(client).leave(eq(tenant), eq(true), mutation.capture(), any());
    assertFalse(mutation.getValue().hasExpectedVersion());
    assertEquals(key, mutation.getValue().getIdempotencyKey());
  }

  @Test
  void suppliedVersionReachesRootWithoutQuotes() {
    leave("\"7\"");
    var mutation = ArgumentCaptor.forClass(MutationOptions.class);
    verify(client).leave(eq(tenant), eq(true), mutation.capture(), any());
    assertEquals("7", mutation.getValue().getExpectedVersion());
  }

  @Test
  void invalidOrDuplicateVersionNeverCallsRoot() {
    for (String[] values : new String[][] {{"7"}, {"\"0\""}, {"\"9223372036854775808\""},
        {"\"7\"", "\"8\""}, {""}}) {
      var error = assertThrows(DomainException.class, () -> leave(values));
      assertEquals(DomainStatus.INVALID_ARGUMENT, error.getStatus());
      assertEquals("If-Match", error.getDetails().get("field"));
    }
    verifyNoInteractions(client);
  }
}
