package ru.taska.capability;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.UUID;
import org.junit.jupiter.api.Test;
import ru.taska.api.common.v1.Header;
import ru.taska.api.registry.v1.IssueTypeDeletionIntent;
import ru.taska.api.registry.v1.SavedTypeOperationAuthority;
import ru.taska.exception.DomainException;

class TypeDeletionIntentProofTest {
  private IssueTypeDeletionIntent intent() {
    String project = UUID.randomUUID().toString(),
        operation = UUID.randomUUID().toString(),
        actor = UUID.randomUUID().toString();
    return IssueTypeDeletionIntent.newBuilder()
        .setProjectId(project)
        .setOperationId(operation)
        .setSourceCode("SOURCE")
        .setSourceGeneration(UUID.randomUUID().toString())
        .setTargetCode("TARGET")
        .setTargetGeneration(UUID.randomUUID().toString())
        .setActorUserId(actor)
        .setState("PENDING")
        .setOriginalHeader(Header.newBuilder().setRequestId("request").setNodeId("node"))
        .setSavedAuthority(
            SavedTypeOperationAuthority.newBuilder()
                .setTenantId(UUID.randomUUID().toString())
                .setProjectId(project)
                .setOperationId(operation)
                .setActorUserId(actor)
                .setActorAuthVersion("1")
                .setMembershipVersion("2")
                .setOperationFence(3))
        .build();
  }

  @Test
  void mapOrderAndCoordinatorStateDoNotChangeCommandFingerprint() {
    var a =
        intent().toBuilder()
            .putStatusMappings("ZZ", "TODO")
            .putStatusMappings("AA", "DONE")
            .build();
    var b =
        a.toBuilder()
            .clearStatusMappings()
            .putStatusMappings("AA", "DONE")
            .putStatusMappings("ZZ", "TODO")
            .setState("COMPLETED")
            .build();
    assertEquals(TypeDeletionIntentProof.fingerprint(a), TypeDeletionIntentProof.fingerprint(b));
    assertNotEquals(
        TypeDeletionIntentProof.fingerprint(a),
        TypeDeletionIntentProof.fingerprint(b.toBuilder().putStatusMappings("AA", "TODO").build()));
  }

  @Test
  void proofCannotBeReboundToAnotherProjectOperationOrActor() {
    var a = intent();
    assertThrows(
        DomainException.class,
        () ->
            TypeDeletionIntentProof.validate(
                a.toBuilder().setProjectId(UUID.randomUUID().toString()).build()));
    assertThrows(
        DomainException.class,
        () ->
            TypeDeletionIntentProof.validate(
                a.toBuilder().setOperationId(UUID.randomUUID().toString()).build()));
    assertThrows(
        DomainException.class,
        () ->
            TypeDeletionIntentProof.validate(
                a.toBuilder().setActorUserId(UUID.randomUUID().toString()).build()));
    assertThrows(
        DomainException.class,
        () ->
            TypeDeletionIntentProof.validate(
                a.toBuilder().setTargetCode(a.getSourceCode()).build()));
  }
}
