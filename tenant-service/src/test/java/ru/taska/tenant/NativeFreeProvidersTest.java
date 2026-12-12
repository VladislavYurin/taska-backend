package ru.taska.tenant;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import java.nio.file.*;
import java.time.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.r2dbc.core.DatabaseClient;
import ru.taska.api.b2b.v1.*;
import ru.taska.capability.ManagedDomainReads;
import ru.taska.exception.DomainException;
import ru.taska.security.tenant.RegistryTestContext;

class NativeFreeProvidersTest {
  private static final Duration WAIT = Duration.ofSeconds(8);
  @TempDir Path temp;

  @Test
  void noAutomaticPurposeOrExtensionAndInvalidAssessmentFailsClosed() throws Exception {
    Clock clock = Clock.fixed(Instant.parse("2026-12-01T00:00:00Z"), ZoneOffset.UTC);
    String valid =
        "purpose=FREE_ELIGIBILITY\n"
            + "version=OWNED_TEST\n"
            + "approvedAt=2026-11-30T00:00:00Z\n"
            + "validUntil=2027-11-30T00:00:00Z";
    var source = temp.resolve("assessment");
    assertThrows(
        DomainException.class,
        () -> NativeFreeProviders.assessment(source.toString(), clock).block(WAIT));
    Files.writeString(source, valid);
    var result = NativeFreeProviders.assessment(source.toString(), clock).block(WAIT);
    assertEquals("OWNED_TEST", result.version());
    assertEquals(Instant.parse("2027-11-30T00:00:00Z"), result.validUntil());
    for (String invalid :
        List.of(
            valid.replace("FREE_ELIGIBILITY", "OTHER"),
            valid.replace("2026-11-30", "2026-12-02"),
            valid.replace("2027-11-30", "2026-12-01"),
            valid.replace("2027-11-30", "2027-12-01"),
            valid + "\nversion=other",
            valid + "\nother=forbidden")) {
      Files.writeString(source, invalid);
      assertThrows(
          DomainException.class,
          () -> NativeFreeProviders.assessment(source.toString(), clock).block(WAIT));
    }
  }

  @Test
  void versionSetMustRetainCurrentKeyAndNoSoftwareHashFallbackExists() {
    for (String invalid : List.of("", "2,2", "1,3", "2,0", " 2", "02"))
      assertThrows(DomainException.class, () -> new FreeHsm(2, invalid, "").keys().block(WAIT));
    var hsm = new FreeHsm(2, "1,2", temp.resolve("absent").toString());
    assertEquals(Set.of(1, 2), hsm.keys().block(WAIT).matchingVersions());
    for (int key : List.of(1, 2, 3)) {
      var error =
          assertThrows(DomainException.class, () -> hsm.sign(key, new byte[32]).block(WAIT));
      assertEquals("POLICY_NOT_CONFIGURED", error.getDetails().get("code"));
      assertFalse(error.toString().contains(temp.toString()));
    }
  }

  @Test
  void foreignOrUntrustedActorsCannotTriggerAPrimaryRead() {
    var reads = mock(ManagedDomainReads.class);
    var db = mock(DatabaseClient.class);
    var actor = UUID.randomUUID();
    var foreign =
        RegistryTestContext.as(
            UUID.randomUUID(),
            null,
            "createTenant",
            CredentialKind.CREDENTIAL_KIND_WEB_GLOBAL,
            true,
            NativeFreeProviders.confirmed(db, reads, actor));
    assertThrows(DomainException.class, () -> foreign.block(WAIT));
    var fakeCleanup =
        RegistryTestContext.as(
            actor,
            null,
            "advanceAccountCleanup",
            CredentialKind.CREDENTIAL_KIND_WEB_GLOBAL,
            true,
            NativeFreeProviders.confirmed(db, reads, actor));
    assertThrows(DomainException.class, () -> fakeCleanup.block(WAIT));
    verifyNoInteractions(db, reads);
  }
}
