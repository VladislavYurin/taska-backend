package ru.taska.controller;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import reactor.test.StepVerifier;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;

class TenantRestInputTest {
  @Test
  void reportsSameMissingFieldRegardlessOfIterationOrder() {
    for (var order : List.of(List.of("role", "email"), List.of("email", "role"))) {
      var exchange = MockServerWebExchange.from(MockServerHttpRequest.post("/").body("{}"));
      var required = new LinkedHashSet<>(order);
      StepVerifier.create(TenantRestInput.body(exchange, required, Set.of("note")))
          .expectErrorSatisfies(error -> {
            var validation = (DomainException) error;
            assertEquals(DomainStatus.INVALID_ARGUMENT, validation.getStatus());
            assertEquals("email", validation.getDetails().get("field"));
            assertEquals("REQUIRED", validation.getDetails().get("violation"));
          })
          .verify();
    }
  }
}
