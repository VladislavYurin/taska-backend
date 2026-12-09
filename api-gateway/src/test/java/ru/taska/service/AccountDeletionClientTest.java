package ru.taska.service;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import java.util.*;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.MutationOptions;
import ru.taska.capability.ManagedDomainReads;

class AccountDeletionClientTest {
  @SuppressWarnings("unchecked")
  private AccountDeletionClient client(Throwable failure) {
    var reads = mock(ManagedDomainReads.class);
    ObjectProvider<ManagedDomainReads> provider = mock(ObjectProvider.class);
    when(provider.getIfAvailable()).thenReturn(reads);
    when(reads.service(
            anyString(), anyString(), anyString(), anyString(), isNull(), anySet(), any(), any()))
        .thenReturn(Mono.error(failure));
    return new AccountDeletionClient(provider);
  }

  private void failures(AccountDeletionClient client, io.grpc.Status.Code expected) {
    var key = MutationOptions.newBuilder().setIdempotencyKey(UUID.randomUUID().toString()).build();
    for (Mono<?> call :
        List.of(
            client.prerequisites("owned"),
            client.start("owned", "EMAIL", "owned-ip", key),
            client.confirm("owned", UUID.randomUUID().toString(), "12345678", key))) {
      var error = assertThrows(io.grpc.StatusRuntimeException.class, () -> call.block());
      assertEquals(expected, error.getStatus().getCode());
      assertEquals(
          "DEPENDENCY_UNAVAILABLE",
          mapper.GrpcErrorDetails.decode(error.getTrailers()).get("code"));
      assertEquals("UNKNOWN", mapper.GrpcErrorDetails.decode(error.getTrailers()).get("outcome"));
    }
  }

  @Test
  void missingRpcDuringRollingUpdateIsTemporaryUnavailable() {
    failures(
        client(io.grpc.Status.UNIMPLEMENTED.asRuntimeException()), io.grpc.Status.Code.UNAVAILABLE);
  }

  @Test
  void primaryTimeoutPreservesAmbiguousDeadline() {
    failures(
        client(new java.util.concurrent.TimeoutException()), io.grpc.Status.Code.DEADLINE_EXCEEDED);
  }
}
