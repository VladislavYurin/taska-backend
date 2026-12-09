package ru.taska.billing;

import static org.mockito.Mockito.*;

import io.grpc.*;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;
import ru.taska.api.b2b.v1.*;
import ru.taska.security.tenant.RpcContextSecurity;

class PlanTermsRpcBoundaryTest {
  @Test
  @SuppressWarnings({"rawtypes", "unchecked"})
  void workersAndExistingReadsUseTheSingleRegistryGuardAndRejectUnverifiedPeer() {
    ObjectProvider<RpcContextSecurity> provider = mock(ObjectProvider.class);
    when(provider.getIfAvailable()).thenReturn(mock(RpcContextSecurity.class));
    var guard = new BillingConfiguration().registrySecurity(provider, "test");
    for (var method :
        java.util.List.of(
            PlanTermsServiceGrpc.getRunMethod(),
            PlanTermsServiceGrpc.getRunTenantMethod(),
            BillingServiceGrpc.getGetSubscriptionMethod())) {
      ServerCall call = mock(ServerCall.class);
      when(call.getMethodDescriptor()).thenReturn(method);
      when(call.getAttributes()).thenReturn(Attributes.EMPTY);
      ServerCallHandler next = mock(ServerCallHandler.class);
      guard.interceptCall(call, new Metadata(), next);
      verifyNoInteractions(next);
      verify(call)
          .close(argThat(s -> ((Status) s).getCode() == Status.Code.UNAUTHENTICATED), any());
    }
  }
}
