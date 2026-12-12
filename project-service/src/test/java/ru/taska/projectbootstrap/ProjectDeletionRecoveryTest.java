package ru.taska.projectbootstrap;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.Operation;
import ru.taska.projectstorage.ProjectDeletions;
import ru.taska.security.tenant.ManagedServiceContexts;
import ru.taska.security.tenant.ProjectTestContext;
import ru.taska.security.tenant.VerifiedTenantContext;

/** Ошибка authority или списка одного tenant не должна останавливать следующий. */
class ProjectDeletionRecoveryTest {
  @Test
  void authorizationFailureDoesNotStarveTheNextTenant() {
    isolation(true);
  }

  @Test
  void pendingFailureDoesNotStarveTheNextTenant() {
    isolation(false);
  }

  private void isolation(boolean authorityFails) {
    UUID first = UUID.randomUUID(), second = UUID.randomUUID(), operation = UUID.randomUUID();
    var deletions = mock(ProjectDeletions.class);
    var contexts = mock(ManagedServiceContexts.class);
    var firstContext = ProjectTestContext.cleanup(first, VerifiedTenantContext.current()).block();
    var secondContext = ProjectTestContext.cleanup(second, VerifiedTenantContext.current()).block();
    when(contexts.authorize(
            anyString(), anyString(), anyString(), anyString(), any(), any(), any()))
        .thenAnswer(
            i ->
                first.equals(i.getArgument(4))
                    ? authorityFails
                        ? Mono.error(new IllegalStateException("Отказ authority"))
                        : Mono.just(firstContext)
                    : Mono.just(secondContext));
    when(deletions.pending())
        .thenAnswer(
            i ->
                VerifiedTenantContext.current()
                    .flatMap(
                        c ->
                            c.tenantId().equals(first.toString())
                                ? Mono.error(new IllegalStateException("Отказ списка"))
                                : Mono.just(List.of(operation))));
    when(deletions.recover(operation)).thenReturn(Mono.just(Operation.getDefaultInstance()));
    var directory = mock(ProjectDeletionDirectory.class);
    when(directory.page(null)).thenReturn(Mono.just(List.of(first, second)));
    var worker = new ProjectDeletionRecovery(deletions, contexts, directory, "");
    worker.tick();
    worker.tick();
    verify(deletions, times(2)).recover(operation);
  }

  @Test
  void cursorAdvancesPastAFullPageAndWrapsWhileOperatorHintsAreDeduplicated() {
    var directory = mock(ProjectDeletionDirectory.class);
    var contexts = mock(ManagedServiceContexts.class);
    var deletions = mock(ProjectDeletions.class);
    var page = java.util.stream.LongStream.range(0, 100).mapToObj(i -> new UUID(0, i)).toList();
    var next = UUID.randomUUID();
    when(directory.page(null)).thenReturn(Mono.just(page));
    when(directory.page(page.getLast())).thenReturn(Mono.just(List.of(next)));
    when(contexts.authorize(anyString(), anyString(), anyString(), anyString(), any(), any(), any()))
        .thenReturn(Mono.empty());
    var worker = new ProjectDeletionRecovery(deletions, contexts, directory, page.getFirst().toString());
    worker.tick();
    worker.tick();
    worker.tick();
    verify(directory, times(2)).page(null);
    verify(directory).page(page.getLast());
    verify(contexts, times(202)).authorize(anyString(), anyString(), anyString(), anyString(), any(), any(), any());
  }
}
