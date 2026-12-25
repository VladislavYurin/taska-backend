package ru.taska.controller;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.HashSet;
import java.util.Set;
import tools.jackson.databind.JsonNode;

final class TenantManagementContract {
  private static final String COMPANY = "/api/v1/tenants/{tenantId}/";
  private static final String SCHEMAS = "#/components/schemas/";
  private static final Set<String> INITIAL =
      Set.of(
          "createTenant",
          "listTenantMembers",
          "getTenantOperation",
          "refreshWebSession",
          "createTenantSession",
          "revokeTenantSession",
          "listBillingPlans",
          "getEntitlement",
          "getProjectTaskQuota",
          "cancelTenantCreation",
          "setTenantMemberRole",
          "setTenantMemberState",
          "removeTenantMember",
          "leaveTenant",
          "getTenantQuotas");

  private record Entry(
      String method,
      String path,
      String operation,
      String body,
      String reply,
      int status,
      boolean version) {}

  private static final Entry[] EXPECTED = {
    new Entry(
        "post",
        "cancel-creation",
        "cancelTenantCreation",
        "ConfirmedActionDto",
        "TenantDto",
        200,
        true),
    new Entry(
        "patch",
        "members/{userId}/role",
        "setTenantMemberRole",
        "ChangeMemberRoleRequestDto",
        "TenantMembershipChangeDto",
        200,
        true),
    new Entry(
        "patch",
        "members/{userId}/state",
        "setTenantMemberState",
        "ChangeMemberStateRequestDto",
        "TenantMembershipChangeDto",
        200,
        true),
    new Entry("delete", "members/{userId}", "removeTenantMember", null, "OperationDto", 202, true),
    new Entry("post", "leave", "leaveTenant", "ConfirmedActionDto", "OperationDto", 202, false),
    new Entry("get", "quotas", "getTenantQuotas", null, "QuotaSnapshotDto", 200, false)
  };

  static void verify(JsonNode contract) {
    var actual = new HashSet<String>();
    for (var path : contract.path("paths")) {
      for (var operation : path) {
        if (operation.has("x-tas-536-ready-contract"))
          assertThat(actual.add(operation.path("operationId").asString())).isTrue();
      }
    }
    assertThat(actual).isEqualTo(INITIAL);
    assertThat(contract.at("/info/x-tas-536-scope/readyOperations").asInt())
        .isEqualTo(actual.size());
    for (var e : EXPECTED) {
      var op = contract.path("paths").path(COMPANY + e.path()).path(e.method());
      assertThat(op.path("operationId").asString()).isEqualTo(e.operation());
      assertThat(op.path("security").path(0).has("bearerAuth")).isTrue();
      // Absent routes previously defaulted to session-only for PAT/delegation.
      assertThat(op.path("x-pat-scope").asString()).isEqualTo("session");
      if (e.operation().equals("getTenantQuotas"))
        assertThat(op.path("x-admin-grant-scope").asString()).isEqualTo("read");
      else assertThat(op.has("x-admin-grant-scope")).isFalse();
      var params = new HashSet<String>();
      for (var param : op.path("parameters")) {
        var resolved = contract.at(param.path("$ref").asString().substring(1));
        boolean optionalLeaveVersion = e.operation().equals("leaveTenant")
            && resolved.path("name").asString().equals("If-Match")
            && resolved.path("in").asString().equals("header");
        assertThat(resolved.path("required").asBoolean()).isEqualTo(!optionalLeaveVersion);
        assertThat(
                params.add(resolved.path("in").asString() + "/" + resolved.path("name").asString()))
            .isTrue();
      }
      var expected = new HashSet<>(Set.of("path/tenantId"));
      if (e.path().contains("{userId}")) expected.add("path/userId");
      if (!"get".equals(e.method())) expected.add("header/Idempotency-Key");
      if (e.version() || e.operation().equals("leaveTenant")) expected.add("header/If-Match");
      assertThat(params).isEqualTo(expected);
      assertThat(op.path("responses").has("428")).isEqualTo(e.version());
      assertThat(op.path("responses").has("412"))
          .isEqualTo(e.version() || e.operation().equals("leaveTenant"));
      assertThat(op.has("requestBody")).isEqualTo(e.body() != null);
      if (e.body() != null) {
        assertThat(op.at("/requestBody/required").asBoolean()).isTrue();
        assertThat(op.at("/requestBody/content/application~1json/schema/$ref").asString())
            .isEqualTo(SCHEMAS + e.body());
      }
      assertThat(
              op.at("/responses/" + e.status() + "/content/application~1json/schema/$ref")
                  .asString())
          .isEqualTo(SCHEMAS + e.reply());
      assertThat(contract.at("/components/schemas").has(e.reply())).isTrue();
    }
    assertThat(contract.at("/components/schemas/QuotaSnapshotDto").toString())
        .doesNotContain("\"projectId\"");
    assertThat(
            contract
                .at("/components/schemas/TenantMembershipChangeDto/properties/email/maxLength")
                .asInt(-1))
        .isZero();
  }
}
