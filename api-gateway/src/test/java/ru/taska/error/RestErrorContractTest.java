package ru.taska.error;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import org.yaml.snakeyaml.Yaml;

class RestErrorContractTest {
  @Test
  void everyPublishedCompanyRouteUsesProblemContract() throws Exception {
    try (var input = getClass().getResourceAsStream("/static/openapi.yml")) {
      Map<String, Object> spec = new Yaml().load(input);
      var paths = (Map<String, Object>) spec.get("paths");
      var company = paths.keySet().stream()
          .filter(p -> p.startsWith("/api/v1/tenants") || p.startsWith("/api/v1/admin/tenants")
              || p.startsWith("/api/v1/tenant-invitations/"))
          .toList();
      assertThat(company).hasSizeGreaterThanOrEqualTo(5);
      for (String path : company) {
        var exchange = MockServerWebExchange.from(MockServerHttpRequest.get(path.replaceAll("\\{[^}]+}", "id")));
        assertThat(RestErrorContract.usesProblemContract(exchange, Map.of())).as(path).isTrue();
      }
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  void publishedErrorCodeListsMatchBlueprint() throws Exception {
    var blueprint = Files.readString(Path.of("..", "docs", "b2b", "contracts", "b2b.proto"));
    var enumBlock = Pattern.compile("(?s)enum ErrorCode \\{([^}]+)}").matcher(blueprint);
    assertThat(enumBlock.find()).isTrue();
    var expected = Pattern.compile("ERROR_CODE_([A-Z_]+) = [1-9][0-9]*;")
        .matcher(enumBlock.group(1))
        .results()
        .map(match -> match.group(1))
        .toList();
    assertThat(expected).contains("INVALID_MFA_CODE", "MFA_RETRY_LATER").doesNotHaveDuplicates();
    try (var input = getClass().getResourceAsStream("/static/openapi.yml")) {
      Map<String, Object> spec = new Yaml().load(input);
      var components = (Map<String, Object>) spec.get("components");
      var schemas = (Map<String, Map<String, Object>>) components.get("schemas");
      assertThat(schemas.get("ErrorCodeDto").get("enum")).isEqualTo(expected);
      assertThat(schemas.get("CapabilityDenialCode").get("enum")).isEqualTo(expected);
    }
  }

  @Test
  void unallocatedReturnErrorsUseProblemContract() {
    var exchange = MockServerWebExchange.from(
        MockServerHttpRequest.post("/api/v1/admin/billing/unallocated-returns"));
    assertThat(RestErrorContract.usesProblemContract(exchange, Map.of())).isTrue();
    var other = MockServerWebExchange.from(
        MockServerHttpRequest.post("/api/v1/admin/billing/unallocated-returns-extra"));
    assertThat(RestErrorContract.usesProblemContract(other, Map.of())).isFalse();
  }

  @Test
  void webLogoutUsesProblemContractOnlyOnPublishedPath() {
    var current = MockServerWebExchange.from(MockServerHttpRequest.delete("/api/v1/auth/web-sessions/current"));
    var other = MockServerWebExchange.from(MockServerHttpRequest.delete("/api/v1/auth/web-sessions/another"));
    assertThat(RestErrorContract.usesProblemContract(current, Map.of())).isTrue();
    assertThat(RestErrorContract.usesProblemContract(other, Map.of())).isFalse();
  }

  @Test
  void issueQuotaProblemContractIsLimitedToCreation() {
    var creation = MockServerWebExchange.from(MockServerHttpRequest.post("/api/v1/projects/p/issues"));
    var changes = MockServerWebExchange.from(MockServerHttpRequest.patch("/api/v1/issues/i"));
    for (String code : new String[] {"QUOTA_EXCEEDED", "READ_ONLY"}) {
      assertThat(RestErrorContract.usesProblemContract(creation, Map.of("code", code))).isTrue();
      assertThat(RestErrorContract.usesProblemContract(changes, Map.of("code", code))).isFalse();
      assertThat(RestErrorContract.usesProblemContract(creation, Map.of("reason", code))).isFalse();
    }
    assertThat(RestErrorContract.usesProblemContract(creation, Map.of("code", "NOT_FOUND"))).isFalse();
  }

  @Test
  void lifecycleConflictsDoNotChangeErrorsOfNestedOrReadOperations() {
    for (String path : new String[]{"/api/v1/projects/p/members/u", "/api/v1/projects/p/issues", "/api/v1/projects/p"}) {
      var exchange = MockServerWebExchange.from(MockServerHttpRequest.get(path));
      assertThat(RestErrorContract.usesProblemContract(exchange, Map.of("code", "VERSION_CONFLICT"))).isFalse();
    }
    var archive = MockServerWebExchange.from(MockServerHttpRequest.delete("/api/v1/projects/p"));
    assertThat(RestErrorContract.usesProblemContract(archive, Map.of("code", "VERSION_CONFLICT"))).isTrue();
    assertThat(RestErrorContract.usesProblemContract(archive, Map.of("reason", "LAST_ADMIN"))).isFalse();
    assertThat(RestErrorContract.usesProblemContract(archive, Map.of("reason", "VERSION_CONFLICT"))).isTrue();
  }
}
