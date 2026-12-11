package ru.taska.security.session;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import java.time.Clock;
import java.time.OffsetDateTime;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentMatchers;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.r2dbc.core.FetchSpec;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;
import ru.taska.api.b2b.v1.MfaChallenge;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;

class AdminMfaStoreTest {
  @Test
  void staleFirstFactorRequiresFreshAuthenticationWithoutCreatingChallenge() {
    var userId = UUID.randomUUID();
    var database = mock(DatabaseClient.class);
    var query = mock(DatabaseClient.GenericExecuteSpec.class);
    @SuppressWarnings("unchecked")
    FetchSpec<Map<String, Object>> result = mock(FetchSpec.class);
    var transactions = mock(TransactionalOperator.class);
    var sessions = mock(WebSessionStore.class);
    when(database.sql(anyString())).thenReturn(query);
    when(query.bind("id", userId)).thenReturn(query);
    when(query.fetch()).thenReturn(result);
    when(result.one()).thenReturn(Mono.just(
        Map.of("auth_version", 2L, "email_verified_at", OffsetDateTime.now())));
    when(transactions.transactional(ArgumentMatchers.<Mono<MfaChallenge>>any()))
        .thenAnswer(call -> call.<Mono<MfaChallenge>>getArgument(0));
    var store = new AdminMfaStore(database, transactions, sessions, Clock.systemUTC(), new byte[32]);

    StepVerifier.create(store.start(userId, 1L, UUID.randomUUID()))
        .expectErrorSatisfies(error -> {
          var denied = assertInstanceOf(DomainException.class, error);
          assertEquals(DomainStatus.UNAUTHENTICATED, denied.getStatus());
          assertEquals("AUTHENTICATION_REQUIRED", denied.getDetails().get("code"));
        })
        .verify();

    verify(database).sql(anyString());
    verifyNoMoreInteractions(database);
    verifyNoInteractions(sessions);
  }
}
