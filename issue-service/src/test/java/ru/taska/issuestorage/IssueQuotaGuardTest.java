package ru.taska.issuestorage;

import static org.assertj.core.api.Assertions.*;

import java.time.Instant;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import ru.taska.api.b2b.v1.*;
import ru.taska.exception.DomainException;

class IssueQuotaGuardTest {
  final String tenant = UUID.randomUUID().toString();

  Entitlement terms(boolean unlimited) {
    var e =
        Entitlement.newBuilder()
            .setTenantId(tenant)
            .setVersion("2")
            .setPlanVersionId(UUID.randomUUID().toString())
            .setValidFrom(Instant.now().minusSeconds(1).toString())
            .setIssuedAt(Instant.now().toString());
    for (var k :
        new QuotaLimit.KindValue[] {
          QuotaLimit.KindValue.KIND_PROJECT,
          QuotaLimit.KindValue.KIND_SEAT,
          QuotaLimit.KindValue.KIND_STORAGE_BYTES,
          QuotaLimit.KindValue.KIND_TASK_LIFETIME
        }) {
      var l = QuotaLimit.newBuilder().setKind(k).setUnlimited(unlimited);
      if (!unlimited) l.setLimit(k == QuotaLimit.KindValue.KIND_STORAGE_BYTES ? "100" : "50");
      e.addLimits(l);
    }
    return e.build();
  }

  ContentStorageQuota storage(long used, long reserved, boolean unlimited) {
    var q =
        QuotaUsage.newBuilder()
            .setKind(QuotaUsage.KindValue.KIND_STORAGE_BYTES)
            .setUsed(Long.toString(used))
            .setReserved(Long.toString(reserved))
            .setVersion("2")
            .setUnlimited(unlimited);
    if (!unlimited) q.setLimit("100");
    return ContentStorageQuota.newBuilder()
        .setTenantId(tenant)
        .setEntitlementVersion("2")
        .setStorage(q)
        .build();
  }

  @Test
  void equalityDoesNotCloseOtherMutationsButEitherExcessDoes() {
    var e = terms(false);
    assertThat(IssueQuotaGuard.restrictions(e, 50, storage(90, 10, false))).isEmpty();
    assertThat(IssueQuotaGuard.restrictions(e, 51, storage(0, 0, false)))
        .containsExactly(RestrictionCode.RESTRICTION_CODE_OVER_QUOTA);
    assertThat(IssueQuotaGuard.restrictions(e, 0, storage(90, 11, false)))
        .containsExactly(RestrictionCode.RESTRICTION_CODE_OVER_QUOTA);
    assertThat(IssueQuotaGuard.restrictions(terms(true), 500, storage(200, 1, true))).isEmpty();
  }

  @Test
  void unknownStaleCrossTenantAndMalformedPrimaryNeverPermit() {
    var valid = storage(0, 0, false);
    for (var q :
        new ContentStorageQuota[] {
          ContentStorageQuota.getDefaultInstance(),
          valid.toBuilder().setTenantId(UUID.randomUUID().toString()).build(),
          valid.toBuilder().setEntitlementVersion("1").build(),
          valid.toBuilder().setStorage(valid.getStorage().toBuilder().setUnlimited(true)).build(),
          valid.toBuilder().setStorage(valid.getStorage().toBuilder().setLimit("101")).build(),
          valid.toBuilder().setStorage(valid.getStorage().toBuilder().setReserved("-1")).build(),
          valid.toBuilder().setStorage(valid.getStorage().toBuilder().setUsed("00")).build(),
          valid.toBuilder()
              .setStorage(
                  valid.getStorage().toBuilder()
                      .setUsed(Long.toString(Long.MAX_VALUE))
                      .setReserved("1"))
              .build()
        })
      assertThatThrownBy(() -> IssueQuotaGuard.restrictions(terms(false), 0, q))
          .isInstanceOf(DomainException.class);
  }

  @Test
  void addingQuotaDoesNotRemoveIndependentCauses() {
    var m =
        MembershipSnapshot.newBuilder()
            .addIndependentRestrictions(RestrictionCode.RESTRICTION_CODE_OWNER_PAUSE)
            .addIndependentRestrictions(RestrictionCode.RESTRICTION_CODE_PAYMENT_DISPUTE)
            .build();
    var f =
        new ru.taska.capability.TenantDecisionFacts.Frame(
            null,
            null,
            m,
            Tenant.LifecycleValue.LIFECYCLE_ACTIVE,
            terms(false),
            null,
            null,
            Instant.now());
    var over = f.withRestrictions(Set.of(RestrictionCode.RESTRICTION_CODE_OVER_QUOTA));
    assertThat(over.membership().getIndependentRestrictionsList())
        .containsExactlyInAnyOrder(
            RestrictionCode.RESTRICTION_CODE_OWNER_PAUSE,
            RestrictionCode.RESTRICTION_CODE_PAYMENT_DISPUTE,
            RestrictionCode.RESTRICTION_CODE_OVER_QUOTA);
    assertThat(f.withRestrictions(Set.of()).membership().getIndependentRestrictionsList())
        .containsExactlyInAnyOrderElementsOf(m.getIndependentRestrictionsList());
  }
}
