package ru.taska.controller;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.*;
import org.junit.jupiter.api.Test;
import ru.taska.api.auth.profile.v1.UserDetails;
import ru.taska.api.b2b.v1.*;

class TenantActivityControllerTest {
  @Test
  void neverCopiesInternalFieldsOrEnrichesInvitationTargets() {
    var profile =
        UserDetails.newBuilder()
            .setUserId("user")
            .setDisplayName("Current")
            .setEmail("owned@harness.invalid")
            .build();
    var row =
        TenantActivity.newBuilder()
            .setId("item")
            .setTenantId("tenant")
            .setKind("INVITATION_ACCEPTED")
            .setActorUserId("user")
            .setTargetId("user")
            .setTargetType("INVITATION");
    var page =
        TenantActivityPage.newBuilder()
            .addItems(row)
            .addActiveUserIds("user")
            .setNextCursor("next")
            .build();
    var view = TenantActivityController.view(page, Map.of("user", profile));
    assertThat(view).containsOnlyKeys("items", "nextCursor").containsEntry("nextCursor", "next");
    var entry = (Map<?, ?>) ((List<?>) view.get("items")).getFirst();
    assertThat(entry.get("actor"))
        .isEqualTo(
            Map.of(
                "userId",
                "user",
                "displayName",
                "Current",
                "email",
                "owned@harness.invalid",
                "platformAdmin",
                false));
    assertThat(entry.get("target")).isEqualTo(Map.of("id", "user", "type", "INVITATION"));
  }

  @Test
  void missingContactsPreserveImmutableReferenceAndDoNotExposeDirectoryInternals() {
    var row =
        TenantActivity.newBuilder()
            .setId("item")
            .setTenantId("tenant")
            .setKind("ROLE_CHANGED")
            .setActorUserId("operator")
            .setPlatformAdmin(true)
            .setTargetId("user")
            .setTargetType("MEMBER");
    var view =
        TenantActivityController.view(
            TenantActivityPage.newBuilder().addItems(row).build(), Map.of());
    assertThat(view).containsOnlyKeys("items");
    var entry = (Map<?, ?>) ((List<?>) view.get("items")).getFirst();
    assertThat(entry.get("actor")).isEqualTo(Map.of("userId", "operator", "platformAdmin", true));
    assertThat(entry.get("target")).isEqualTo(Map.of("id", "user", "type", "MEMBER"));
  }
}
