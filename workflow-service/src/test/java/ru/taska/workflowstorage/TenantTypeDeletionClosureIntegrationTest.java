package ru.taska.workflowstorage;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static ru.taska.security.tenant.WorkflowTestContext.as;

import java.util.UUID;
import org.junit.jupiter.api.Test;

/** Постоянный workflow tombstone не позволяет позднему Reserve создать новый pin. */
class TenantTypeDeletionClosureIntegrationTest extends TenantWorkflowFixture {
  @Test
  void closeWithoutPinPreventsLateReserveAndIsTenantBound() {
    UUID project = UUID.randomUUID(), operation = UUID.randomUUID();
    var own = graph(A, project);
    var foreign = graph(B, project);
    String hash = "a".repeat(64);
    as(
            A,
            ACTOR,
            store.execute(
                s ->
                    s.lockProject(project)
                        .then(s.closeTypeDeletion(project, operation, hash, "CANCELLED"))))
        .block(WAIT);
    as(
            A,
            ACTOR,
            store.execute(
                s ->
                    s.lockProject(project)
                        .then(s.closeTypeDeletion(project, operation, hash, "CANCELLED"))))
        .block(WAIT);
    assertThrows(
        Exception.class,
        () ->
            as(
                    A,
                    ACTOR,
                    store.execute(
                        s -> s.lockProject(project).then(s.pin(project, operation, own.id()))))
                .block(WAIT));
    assertNull(as(A, ACTOR, store.execute(s -> s.pin(project, operation))).block(WAIT));
    var pin =
        as(
                B,
                ACTOR,
                store.execute(
                    s -> s.lockProject(project).then(s.pin(project, operation, foreign.id()))))
            .block(WAIT);
    assertEquals(foreign.id(), pin.workflow());
    assertThrows(
        Exception.class,
        () ->
            as(
                    A,
                    ACTOR,
                    store.execute(
                        s -> s.closeTypeDeletion(project, operation, "b".repeat(64), "CANCELLED")))
                .block(WAIT));
    assertThrows(
        Exception.class,
        () ->
            as(
                    A,
                    ACTOR,
                    store.execute(s -> s.closeTypeDeletion(project, operation, hash, "COMPLETED")))
                .block(WAIT));
  }

  @Test
  void completedClosureKeepsReleasedPinClosedAndDoesNotTouchOtherOperation() {
    UUID project = UUID.randomUUID(), operation = UUID.randomUUID(), other = UUID.randomUUID();
    var graph = graph(A, project);
    String hash = "c".repeat(64);
    as(
            A,
            ACTOR,
            store.execute(
                s ->
                    s.lockProject(project)
                        .then(s.pin(project, operation, graph.id()))
                        .then(s.closeTypeDeletion(project, operation, hash, "COMPLETED"))
                        .then(s.releasePin(project, operation))))
        .block(WAIT);
    assertTrue(as(A, ACTOR, store.execute(s -> s.pin(project, operation))).block(WAIT).released());
    assertThrows(
        Exception.class,
        () ->
            as(
                    A,
                    ACTOR,
                    store.execute(
                        s -> s.lockProject(project).then(s.pin(project, operation, graph.id()))))
                .block(WAIT));
    assertEquals(
        graph.id(),
        as(
                A,
                ACTOR,
                store.execute(s -> s.lockProject(project).then(s.pin(project, other, graph.id()))))
            .block(WAIT)
            .workflow());
    as(
            A,
            ACTOR,
            store.execute(
                s ->
                    s.closeTypeDeletion(project, operation, hash, "COMPLETED")
                        .then(s.releasePin(project, operation))))
        .block(WAIT);
    assertTrue(as(A, ACTOR, store.execute(s -> s.pin(project, operation))).block(WAIT).released());
    assertEquals(
        Boolean.FALSE,
        as(
                A,
                ACTOR,
                store.execute(s -> s.pin(project, other).map(TenantWorkflowStore.Pin::released)))
            .block(WAIT));
  }
}
