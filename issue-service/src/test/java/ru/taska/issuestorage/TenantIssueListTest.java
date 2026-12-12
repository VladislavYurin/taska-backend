package ru.taska.issuestorage;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.*;
import static ru.taska.security.tenant.IssueStorageTestContext.as;

import io.grpc.Status;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;
import ru.taska.api.issue.v1.ListIssuesRequest;
import ru.taska.api.issue.v1.ListIssuesRequestBody;
import ru.taska.config.props.IssueProperties;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.security.tenant.IssueStorageTestContext;

class TenantIssueListTest {
  private final UUID tenant = UUID.randomUUID(), project = UUID.randomUUID(), actor = UUID.randomUUID();
  private final TenantIssueStore store = mock(TenantIssueStore.class);
  private final TenantIssueAccess access = mock(TenantIssueAccess.class);
  private final TenantIssueQueries queries = new TenantIssueQueries(store, access);
  private final ListIssuesRequestBody request = ListIssuesRequestBody.newBuilder()
      .setProjectId(project.toString()).setActorUserId(actor.toString()).build();

  private TenantIssueQueryApi api(TenantIssueQueries source) {
    var config = new IssueProperties(null, new IssueProperties.Pagination(7, 40),
        null, null, null, null, new IssueProperties.Search(3), null);
    return new TenantIssueQueryApi(source, access, mock(TenantIssueMetadataApi.class), config);
  }

  private void denied(ListIssuesRequestBody q, String action, DomainStatus status) {
    var error = assertThrows(DomainException.class,
        () -> as(tenant, actor, action, api(queries).list(q)).block());
    assertEquals(status, error.getStatus());
  }

  @Test
  void usesConfiguredDefaultsWithoutLosingTheTotalOnAnEmptyPage() {
    var source = mock(TenantIssueQueries.class);
    when(source.list(project, TenantIssueQueries.Filter.all(), 0, 7))
        .thenReturn(Mono.just(new TenantIssueQueries.ListPage(List.of(), 0)));
    when(source.list(project, TenantIssueQueries.Filter.all(), Integer.MAX_VALUE, 40))
        .thenReturn(Mono.just(new TenantIssueQueries.ListPage(List.of(), 21)));
    var api = api(source);
    assertEquals(0, as(tenant, actor, "listIssues", api.list(request)).block().getTotalCount());
    var last = request.toBuilder().setPage(Integer.MAX_VALUE).setPageSize(40).build();
    var page = as(tenant, actor, "listIssues", api.list(last)).block();
    assertEquals(21, page.getTotalCount());
    assertEquals(0, page.getIssuesCount());
  }

  @Test
  void invalidFiltersAndPaginationDoNotReadAuthorityOrStorage() {
    for (var invalid : List.of(
        request.toBuilder().setPage(-1),
        request.toBuilder().setPageSize(0),
        request.toBuilder().setPageSize(41),
        request.toBuilder().setProjectId(""),
        request.toBuilder().setLabelId("1-1-1-1-1"),
        request.toBuilder().setAssigneeId(new UUID(0, 0).toString()),
        request.toBuilder().setStatusKey(" "),
        request.toBuilder().setStatusKey("a b"),
        request.toBuilder().setStatusKey("S".repeat(65)))) {
      denied(invalid.build(), "listIssues", DomainStatus.INVALID_ARGUMENT);
    }
    verifyNoInteractions(access, store);
  }

  @Test
  void storagePageLimitStillAppliesWhenConfiguredMaximumIsLarger() {
    var config = new IssueProperties(null, new IssueProperties.Pagination(20, 200),
        null, null, null, null, new IssueProperties.Search(3), null);
    var api = new TenantIssueQueryApi(queries, access, mock(TenantIssueMetadataApi.class), config);
    var oversized = request.toBuilder().setPageSize(101).build();
    var error = assertThrows(DomainException.class,
        () -> as(tenant, actor, "listIssues", api.list(oversized)).block());
    assertEquals(DomainStatus.INVALID_ARGUMENT, error.getStatus());
    verifyNoInteractions(access, store);
  }

  @Test
  void actorActionAndTenantComeFromTheVerifiedContextOnly() {
    denied(request, "searchIssues", DomainStatus.PERMISSION_DENIED);
    denied(request.toBuilder().setActorUserId(UUID.randomUUID().toString()).build(),
        "listIssues", DomainStatus.PERMISSION_DENIED);
    var global = IssueStorageTestContext.gateway(tenant, actor, "listIssues", "UI", null).toBuilder();
    global.getContextBuilder().clearTenantId();
    var error = assertThrows(DomainException.class,
        () -> IssueStorageTestContext.attributed(global.build(), api(queries).list(request)).block());
    assertEquals(DomainStatus.PERMISSION_DENIED, error.getStatus());
    var unauthenticated = assertThrows(DomainException.class, () -> api(queries).list(request).block());
    assertEquals(DomainStatus.UNAUTHENTICATED, unauthenticated.getStatus());
    verifyNoInteractions(access, store);
  }

  @Test
  void aContextInsideTheGrpcPayloadDoesNotAuthenticateTheCall() {
    var grpc = new TenantIssueGrpc(null, null, null, api(queries), null);
    var q = ListIssuesRequest.newBuilder()
        .setContext(IssueStorageTestContext.gateway(tenant, actor, "listIssues", "UI", null))
        .setBody(request).build();
    var refusal = assertThrows(RuntimeException.class, () -> grpc.listIssues(Mono.just(q)).block());
    assertEquals(Status.Code.UNAUTHENTICATED, Status.fromThrowable(refusal).getCode());
    verifyNoInteractions(access, store);
  }

  @Test
  void invisibleProjectAndUnavailableAuthorityNeverFallBackToARead() {
    when(access.readMany(List.of(project)))
        .thenReturn(Mono.error(new DomainException(DomainStatus.NOT_FOUND, "PROJECT_NOT_FOUND")))
        .thenReturn(Mono.error(new DomainException(DomainStatus.UNAVAILABLE, "PROJECT_UNAVAILABLE")))
        .thenReturn(Mono.empty());
    denied(request, "listIssues", DomainStatus.NOT_FOUND);
    denied(request, "listIssues", DomainStatus.UNAVAILABLE);
    denied(request, "listIssues", DomainStatus.UNAVAILABLE);
    verify(access, times(3)).readMany(List.of(project));
    verifyNoMoreInteractions(access);
    verifyNoInteractions(store);
  }
}
