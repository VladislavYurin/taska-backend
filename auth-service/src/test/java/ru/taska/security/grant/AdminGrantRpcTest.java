package ru.taska.security.grant;

import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.mockito.Mockito.mock;

import org.junit.jupiter.api.Test;
import org.springframework.aop.framework.ProxyFactory;

/** The packaged gRPC server wraps services in class proxies for metrics. */
class AdminGrantRpcTest {
  @Test
  void managedRpcCanBeProxied() {
    var proxy = new ProxyFactory(new AdminGrantRpc(mock(AdminGrantStore.class)));
    proxy.setProxyTargetClass(true);
    assertInstanceOf(AdminGrantRpc.class, proxy.getProxy());
  }
}
