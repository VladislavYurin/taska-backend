package ru.taska.security.tenant;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Stream;
import mapper.GrpcExceptionMapper;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.http.HttpMethod;
import org.springframework.http.MediaType;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.CredentialKind;
import ru.taska.api.b2b.v1.RequestContext;
import ru.taska.api.b2b.v1.TrustedTenantContext;
import ru.taska.controller.TenantManagementController;
import ru.taska.domain.ActionChannel;
import ru.taska.domain.GatewayContext;
import ru.taska.error.GatewayErrorHandler;
import ru.taska.error.RestErrorMapper;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.filter.GatewayContextFactory;
import ru.taska.filter.GatewayRequestExecutor;
import ru.taska.filter.RequestIdProvider;
import ru.taska.service.TenantManagementClient;
import tools.jackson.databind.json.JsonMapper;

class BillingProfileConflictHttpTest {
  @ParameterizedTest
  @MethodSource("errors")
  void preservesExistingTransportAndMachineCodes(
      boolean trusted, HttpMethod method, DomainStatus status, String code, int expectedStatus) {
    var client = mock(TenantManagementClient.class);
    var contexts = mock(GatewayContextFactory.class);
    UUID tenant = UUID.randomUUID();
    String actor = UUID.randomUUID().toString();
    var claims = TrustedTenantContext.newBuilder()
        .setCredentialKind(CredentialKind.CREDENTIAL_KIND_WEB_TENANT)
        .setActorUserId(actor).setTenantId(tenant.toString()).addScopes("read").addScopes("write")
        .build();
    var context = new GatewayContext("profile-trace", "api-gateway", null, ActionChannel.UI,
        new VerifiedTenantContext(actor, tenant.toString(), UUID.randomUUID().toString(),
            "gatewayRequest", Set.of("read", "write"),
            RequestContext.newBuilder().setContext(claims).build().toByteArray()));
    when(contexts.buildContext(anyString(), any(), any())).thenReturn(Mono.just(context));
    var error = GrpcExceptionMapper.toStatusRuntimeException(
        new DomainException(status, code, Map.of("code", code)));
    when(client.billingProfile(any(), any())).thenReturn(Mono.error(error));
    when(client.putBillingProfile(any(), any(), any(), any())).thenReturn(Mono.error(error));
    var handler = new GatewayErrorHandler(JsonMapper.builder().build(), new RestErrorMapper());
    ReflectionTestUtils.setField(handler, "trustedEnabled", trusted);
    var http = WebTestClient.bindToController(new TenantManagementController(
            new GatewayRequestExecutor(new RequestIdProvider(), contexts), client))
        .webFilter((exchange, chain) -> chain.filter(exchange)
            .onErrorResume(failure -> handler.handleError(exchange, failure, "profile-trace")))
        .build();
    var request = http.method(method).uri("/api/v1/tenants/" + tenant + "/billing/profile");
    if (method == HttpMethod.PUT) {
      request.header("Idempotency-Key", UUID.randomUUID().toString()).header("If-Match", "\"1\"")
          .contentType(MediaType.APPLICATION_JSON)
          .bodyValue(Map.of("buyer", Map.of("kind", "CONSUMER", "name", "Тестовый покупатель",
              "email", "fixture@harness.invalid", "address", Map.of("country", "ES",
                  "postalCode", "28001", "city", "Madrid", "line1", "Тестовая улица"))));
    }
    request.exchange().expectStatus().isEqualTo(expectedStatus)
        .expectHeader().contentType(trusted ? MediaType.APPLICATION_PROBLEM_JSON : MediaType.APPLICATION_JSON)
        .expectHeader().valueEquals("X-Request-Id", "profile-trace")
        .expectBody().jsonPath("$.code").isEqualTo(trusted ? code : status.name())
        .jsonPath("$.message").isEqualTo(code)
        .jsonPath("$.details.code").isEqualTo(code)
        .jsonPath("$.buyer").doesNotExist().jsonPath("$.version").doesNotExist()
        .jsonPath("$.details.buyer").doesNotExist();
  }

  static Stream<Arguments> errors() {
    return Stream.of(false, true).flatMap(trusted -> Stream.of(
        Arguments.of(trusted, HttpMethod.GET, DomainStatus.ABORTED, "OWNERSHIP_TRANSFER_PENDING", 409),
        Arguments.of(trusted, HttpMethod.PUT, DomainStatus.ABORTED, "OWNERSHIP_TRANSFER_PENDING", 409),
        Arguments.of(trusted, HttpMethod.PUT, DomainStatus.ABORTED, "VERSION_CONFLICT", trusted ? 412 : 409),
        Arguments.of(trusted, HttpMethod.PUT, DomainStatus.ALREADY_EXISTS, "IDEMPOTENCY_CONFLICT", 409),
        Arguments.of(trusted, HttpMethod.GET, DomainStatus.PERMISSION_DENIED, "OWNER_REQUIRED", 403),
        Arguments.of(trusted, HttpMethod.PUT, DomainStatus.PERMISSION_DENIED, "OWNER_REQUIRED", 403)));
  }
}
