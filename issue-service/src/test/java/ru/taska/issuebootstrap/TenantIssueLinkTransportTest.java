package ru.taska.issuebootstrap;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

import io.grpc.Attributes;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.Status;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;
import ru.taska.api.issue.v1.IssueServiceGrpc;
import ru.taska.security.tenant.RpcContextSecurity;

class TenantIssueLinkTransportTest {
  @Test
  void activatedLinksRequireVerifiedTransportInsteadOfReturningNotActivated() {
    for (var method :
        List.of(
            IssueServiceGrpc.getListIssueLinksMethod(),
            IssueServiceGrpc.getCreateIssueLinkMethod(),
            IssueServiceGrpc.getDeleteIssueLinkMethod())) {
      assertClosed(method, true, Status.Code.UNAUTHENTICATED);
    }
  }

  @Test
  void linksStayClosedWithoutConfiguredTrust() {
    assertClosed(IssueServiceGrpc.getCreateIssueLinkMethod(), false, Status.Code.UNAVAILABLE);
  }

  @Test
  void unknownDomainIsNotActivatedByLinkSupport() {
    assertClosed(
        IssueServiceGrpc.getListIssueLinksMethod().toBuilder()
            .setFullMethodName("ru.taska.issue.v1.IssueService/UnimplementedDomain")
            .build(),
        true,
        Status.Code.UNAVAILABLE);
  }

  @SuppressWarnings({"rawtypes", "unchecked"})
  private void assertClosed(MethodDescriptor<?, ?> method, boolean trust, Status.Code expected) {
    var beans = new DefaultListableBeanFactory();
    if (trust) beans.registerSingleton("security", mock(RpcContextSecurity.class));
    var interceptor =
        new TenantStorageConfiguration()
            .issueTenantTransportClosed(beans.getBeanProvider(RpcContextSecurity.class), "test");
    ServerCall call = mock(ServerCall.class);
    when(call.getMethodDescriptor()).thenReturn(method);
    when(call.getAttributes()).thenReturn(Attributes.EMPTY);
    ServerCallHandler next = mock(ServerCallHandler.class);
    interceptor.interceptCall(call, new Metadata(), next);
    var status = ArgumentCaptor.forClass(Status.class);
    verify(call).close(status.capture(), any(Metadata.class));
    assertEquals(expected, status.getValue().getCode());
    verifyNoInteractions(next);
  }
}
