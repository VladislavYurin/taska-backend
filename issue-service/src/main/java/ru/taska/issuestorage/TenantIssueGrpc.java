package ru.taska.issuestorage;

import mapper.GrpcExceptionMapper;
import org.springframework.grpc.server.service.GrpcService;
import reactor.core.publisher.Mono;
import ru.taska.api.issue.v1.AddIssueCommentRequest;
import ru.taska.api.issue.v1.AddIssueCommentResponse;
import ru.taska.api.issue.v1.AddIssueLabelRequest;
import ru.taska.api.issue.v1.AddIssueLabelResponse;
import ru.taska.api.issue.v1.AddIssueWorklogRequest;
import ru.taska.api.issue.v1.AddIssueWorklogResponse;
import ru.taska.api.issue.v1.AssignIssueRequest;
import ru.taska.api.issue.v1.CountProjectIssuesBatchInternalRequest;
import ru.taska.api.issue.v1.CountProjectIssuesBatchInternalResponse;
import ru.taska.api.issue.v1.CreateIssueRequest;
import ru.taska.api.issue.v1.CreateProjectLabelRequest;
import ru.taska.api.issue.v1.DeleteIssueCommentRequest;
import ru.taska.api.issue.v1.DeleteIssueCommentResponse;
import ru.taska.api.issue.v1.DeleteIssueRequest;
import ru.taska.api.issue.v1.DeleteIssueResponse;
import ru.taska.api.issue.v1.DeleteIssueWorklogRequest;
import ru.taska.api.issue.v1.DeleteIssueWorklogResponse;
import ru.taska.api.issue.v1.DeleteProjectLabelRequest;
import ru.taska.api.issue.v1.DeleteProjectLabelResponse;
import ru.taska.api.issue.v1.GetIssueByKeyRequest;
import ru.taska.api.issue.v1.GetIssueDetailsResponse;
import ru.taska.api.issue.v1.GetIssueRequest;
import ru.taska.api.issue.v1.GetIssueWatchStateRequest;
import ru.taska.api.issue.v1.GetIssueWatchStateResponse;
import ru.taska.api.issue.v1.GetProjectTaskQuotasRequest;
import ru.taska.api.issue.v1.GetProjectTaskQuotasResponse;
import ru.taska.api.issue.v1.IssueEventType;
import ru.taska.api.issue.v1.IssueResponse;
import ru.taska.api.issue.v1.IssueWithHistoryResponse;
import ru.taska.api.issue.v1.ListIssueCommentsRequest;
import ru.taska.api.issue.v1.ListIssueCommentsResponse;
import ru.taska.api.issue.v1.ListIssueLabelsRequest;
import ru.taska.api.issue.v1.ListIssueLabelsResponse;
import ru.taska.api.issue.v1.ListIssueWatchersRequest;
import ru.taska.api.issue.v1.ListIssueWatchersResponse;
import ru.taska.api.issue.v1.ListIssueWorklogsRequest;
import ru.taska.api.issue.v1.ListIssueWorklogsResponse;
import ru.taska.api.issue.v1.ListProjectLabelsRequest;
import ru.taska.api.issue.v1.ListProjectLabelsResponse;
import ru.taska.api.issue.v1.PatchIssueRequest;
import ru.taska.api.issue.v1.PatchIssueResponse;
import ru.taska.api.issue.v1.ProjectLabelResponse;
import ru.taska.api.issue.v1.ReactorIssueServiceGrpc;
import ru.taska.api.issue.v1.RemoveIssueLabelRequest;
import ru.taska.api.issue.v1.RemoveIssueLabelResponse;
import ru.taska.api.issue.v1.TransitionIssueRequest;
import ru.taska.api.issue.v1.UnwatchIssueRequest;
import ru.taska.api.issue.v1.UnwatchIssueResponse;
import ru.taska.api.issue.v1.UpdateIssueCommentRequest;
import ru.taska.api.issue.v1.UpdateIssueCommentResponse;
import ru.taska.api.issue.v1.UpdateIssueRequest;
import ru.taska.api.issue.v1.UpdateIssueResponse;
import ru.taska.api.issue.v1.UpdateIssueWorklogRequest;
import ru.taska.api.issue.v1.UpdateIssueWorklogResponse;
import ru.taska.api.issue.v1.UpdateProjectLabelRequest;
import ru.taska.api.issue.v1.WatchIssueRequest;
import ru.taska.api.issue.v1.WatchIssueResponse;
import ru.taska.exception.DomainException;
import ru.taska.security.tenant.RpcContextBridge;

/**
 * Существующий контракт IssueService, доступный только через нативный транспорт с привязкой к
 * сообщению.
 */
@GrpcService
public final class TenantIssueGrpc extends ReactorIssueServiceGrpc.IssueServiceImplBase {
  private final TenantIssueApi api;
  private final TenantIssueMetadataApi metadata;
  private final TenantIssueQueryApi queries;
  private final TenantIssueSubresourceApi subresources;

  public TenantIssueGrpc(TenantIssueApi api, TenantIssueMetadataApi metadata, TenantIssueQueryApi queries, TenantIssueSubresourceApi subresources) {
    this.api = api;
    this.metadata = metadata;
    this.queries = queries;
    this.subresources = subresources;
  }

  @Override
  public Mono<ru.taska.api.issue.v1.SearchIssuesResponse> searchIssues(Mono<ru.taska.api.issue.v1.SearchIssuesRequest> q) {
    return errors(q.flatMap(r -> queries.search(r.getBody())));
  }

  @Override
  public Mono<ru.taska.api.issue.v1.ListIssuesForBoardResponse> listIssuesForBoard(Mono<ru.taska.api.issue.v1.ListIssuesForBoardRequest> q) {
    return errors(q.flatMap(r -> queries.board(r.getBody())));
