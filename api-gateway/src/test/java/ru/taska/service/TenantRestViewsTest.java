package ru.taska.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import ru.taska.api.b2b.v1.AccessSession;
import ru.taska.api.b2b.v1.Dispute;
import ru.taska.api.b2b.v1.Money;
import ru.taska.api.b2b.v1.PlanVersion;
import ru.taska.api.b2b.v1.PlanVersionPage;
import ru.taska.api.b2b.v1.QuotaSnapshot;
import ru.taska.api.b2b.v1.QuotaUsage;
import ru.taska.api.b2b.v1.TenantInvitationPreview;
import ru.taska.api.b2b.v1.TrustedTenantContext;

class TenantRestViewsTest {
  @SuppressWarnings("unchecked")
  Map<String, Object> view(com.google.protobuf.Message value) {
    return (Map<String, Object>) TenantRestViews.rest(value);
  }

  @Test
  void disputeReferencesAndCoverageAreAdditiveOptionalFields() {
    var previous = Dispute.newBuilder().setState(Dispute.StateValue.STATE_OPEN).build();
    assertThat(view(previous))
        .doesNotContainKeys("externalReference", "evidenceReference", "hasActivePaidCoverage");
    var dispute = previous.toBuilder()
        .setExternalReference("verified-dispute")
        .setEvidenceReference("verified-outcome")
        .setHasActivePaidCoverage(false)
        .build();
    assertThat(view(dispute))
        .containsEntry("externalReference", "verified-dispute")
        .containsEntry("evidenceReference", "verified-outcome")
        .containsEntry("hasActivePaidCoverage", false);
  }

  @Test
  void falseZeroAndEmptyCollectionsArePublicValuesWhileAbsentOptionalLimitStaysAbsent() {
    var bounded =
        view(
            QuotaUsage.newBuilder()
                .setKind(QuotaUsage.KindValue.KIND_PROJECT)
                .setUsed("0")
                .setReserved("0")
                .setLimit("0")
                .setVersion("1")
                .build());
    assertThat(bounded)
        .containsEntry("kind", "PROJECT")
        .containsEntry("unlimited", false)
        .containsEntry("limit", "0");
    var unlimited =
        view(
            QuotaUsage.newBuilder()
                .setKind(QuotaUsage.KindValue.KIND_PROJECT)
                .setUsed("0")
                .setReserved("0")
                .setUnlimited(true)
                .setVersion("1")
                .build());
    assertThat(unlimited).containsEntry("unlimited", true).doesNotContainKeys("limit", "projectId");
    assertThat(view(PlanVersionPage.getDefaultInstance()))
        .containsEntry("items", java.util.List.of())
        .doesNotContainKey("nextCursor");
  }

  @Test
  void aggregateOmitsInternalLifetimeMaximumAndRejectsProjectIdentifiers() {
    var seat = QuotaUsage.newBuilder().setKind(QuotaUsage.KindValue.KIND_SEAT).setUsed("1").build();
    var lifetime =
        QuotaUsage.newBuilder()
            .setKind(QuotaUsage.KindValue.KIND_TASK_LIFETIME)
            .setUsed("49")
            .build();
    var snapshot = QuotaSnapshot.newBuilder().addQuotas(seat).addQuotas(lifetime).build();
    assertThat(view(snapshot).get("quotas")).isEqualTo(java.util.List.of(view(seat)));
    assertThatThrownBy(
            () ->
                view(snapshot.toBuilder()
                        .setQuotas(0, seat.toBuilder().setProjectId("private-project"))
                        .build())
                    .get("quotas"))
        .isInstanceOf(io.grpc.StatusRuntimeException.class);
  }

  @Test
  void invitationPreviewKeepsTheExistingShapeAndTheDeletionReason() {
    var preview = TenantInvitationPreview.newBuilder()
        .setTenantName("Удаляемая компания")
        .setAcceptanceOpen(false)
        .addAcceptanceBlockedReasons("TENANT_DELETING")
        .build();
    assertThat(view(preview))
        .containsEntry("acceptanceOpen", false)
        .containsEntry("acceptanceBlockedReasons", List.of("TENANT_DELETING"));
  }

  @Test
  void sessionContractUsesBearerAndNumericExpiry() {
    var session =
        view(
            AccessSession.newBuilder()
                .setTokenType(AccessSession.TokenTypeValue.TOKEN_TYPE_Bearer)
                .setExpiresIn(900)
                .build());
    assertThat(session)
        .containsEntry("tokenType", "Bearer")
        .containsEntry("expiresIn", 900L)
        .containsEntry("mfaVerified", false)
        .doesNotContainKey("tenantId");
  }

  @Test
  void internalCatalogFieldsAreNotPublishedAndUnknownEnumsFailClosed() {
    var plan =
        PlanVersion.newBuilder()
            .setKind(PlanVersion.KindValue.KIND_FREE)
            .setPeriod(PlanVersion.PeriodValue.PERIOD_NONE)
            .setState(PlanVersion.StateValue.STATE_PUBLISHED)
            .setPrice(
                Money.newBuilder()
                    .setCurrency(Money.CurrencyValue.CURRENCY_EUR)
                    .setAmountMinor("0")
                    .setExponent(2))
            .setMaxAttachmentBytes("12345")
            .build();
    assertThat(view(plan))
        .containsEntry("kind", "FREE")
        .containsEntry("state", "PUBLISHED")
        .doesNotContainKey("maxAttachmentBytes");
    assertThatThrownBy(() -> view(plan.toBuilder().setKindValue(12345).build()))
        .isInstanceOf(io.grpc.StatusRuntimeException.class);
    assertThatThrownBy(() -> view(TrustedTenantContext.getDefaultInstance()))
        .isInstanceOf(io.grpc.StatusRuntimeException.class);
  }
}
