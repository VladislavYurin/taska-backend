package ru.taska.security.account;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;

import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.springframework.aop.framework.ProxyFactory;
import org.springframework.beans.factory.support.StaticListableBeanFactory;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.TenantCleanupRequest;
import ru.taska.capability.ManagedDomainReads;

class AuthTenantCleanupTest {
  @Test
  void proxiedGrpcEndpointRejectsUnauthenticatedCleanupBeforeAnyTransaction() {
    var db = mock(DatabaseClient.class);
    var tx = mock(TransactionalOperator.class);
    var readers = new StaticListableBeanFactory().getBeanProvider(ManagedDomainReads.class);
    var factory = new ProxyFactory(new AuthTenantCleanup(readers, db, tx));
    factory.setProxyTargetClass(true);
    var rpc = (AuthTenantCleanup) factory.getProxy();
    var request = TenantCleanupRequest.newBuilder().setOwner("auth-service").build();
    assertThrows(io.grpc.StatusRuntimeException.class, () -> rpc.clean(Mono.just(request)).block(Duration.ofSeconds(5)));
    verifyNoInteractions(db, tx);
  }
}
