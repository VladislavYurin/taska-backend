package ru.taska.transport.grpc;

import static ru.taska.service.IssueWriteContext.writeWithTenant;

import static ru.taska.transport.grpc.logging.GrpcIssueLogging.logOnError;
import static ru.taska.transport.grpc.logging.GrpcIssueLogging.logValidationError;

import exception.GrpcExceptionHandler;

import io.grpc.StatusRuntimeException;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

import nullable.NullableFieldParsers;

import org.springframework.stereotype.Service;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import ru.taska.annotation.TrackMetrics;
import ru.taska.api.issue.v1.AddIssueLabelRequest;
import ru.taska.api.issue.v1.AddIssueLabelResponse;
import ru.taska.api.issue.v1.AssignIssueRequest;
import ru.taska.api.issue.v1.CountProjectIssuesBatchInternalRequest;
import ru.taska.api.issue.v1.CountProjectIssuesBatchInternalResponse;
import ru.taska.api.issue.v1.CreateIssueRequest;
import ru.taska.api.issue.v1.CreateProjectLabelRequest;
import ru.taska.api.issue.v1.DeleteIssueRequest;
import ru.taska.api.issue.v1.DeleteIssueResponse;
import ru.taska.api.issue.v1.DeleteProjectLabelRequest;
import ru.taska.api.issue.v1.DeleteProjectLabelResponse;
import ru.taska.api.issue.v1.GetIssueByKeyRequest;
import ru.taska.api.issue.v1.GetIssueDetailsResponse;
import ru.taska.api.issue.v1.GetIssueRequest;
import ru.taska.api.issue.v1.IssuePriority;
import ru.taska.api.issue.v1.IssueResponse;
import ru.taska.api.issue.v1.IssueType;
import ru.taska.api.issue.v1.IssueWithHistoryResponse;
import ru.taska.api.issue.v1.ListIssueLabelsRequest;
import ru.taska.api.issue.v1.ListIssueLabelsResponse;
import ru.taska.api.issue.v1.ListIssuesForBoardRequest;
import ru.taska.api.issue.v1.ListIssuesForBoardRequestBody;
import ru.taska.api.issue.v1.ListIssuesForBoardResponse;
import ru.taska.api.issue.v1.ListIssuesRequest;
import ru.taska.api.issue.v1.ListIssuesResponse;
import ru.taska.api.issue.v1.ListProjectLabelsRequest;
import ru.taska.api.issue.v1.ListProjectLabelsResponse;
import ru.taska.api.issue.v1.PatchIssueRequest;
import ru.taska.api.issue.v1.PatchIssueResponse;
import ru.taska.api.issue.v1.ProjectIssueCount;
import ru.taska.api.issue.v1.ProjectLabelResponse;
import ru.taska.api.issue.v1.RemoveIssueLabelRequest;
import ru.taska.api.issue.v1.RemoveIssueLabelResponse;
import ru.taska.api.issue.v1.SearchIssuesRequest;
import ru.taska.api.issue.v1.SearchIssuesResponse;
import ru.taska.api.issue.v1.TransitionIssueRequest;
import ru.taska.api.issue.v1.UpdateIssueRequest;
import ru.taska.api.issue.v1.UpdateIssueResponse;
import ru.taska.api.issue.v1.UpdateProjectLabelRequest;
import ru.taska.domain.dto.IssuePatch;
import ru.taska.domain.dto.labels.LabelCommands;
import ru.taska.exception.DomainException;
import ru.taska.mapper.IssueDetailsMapper;
import ru.taska.mapper.IssueMapper;
import ru.taska.mapper.LabelMapper;
import ru.taska.repository.IssueRepository;
import ru.taska.service.IssueDetailsService;
import ru.taska.service.IssueService;
import ru.taska.service.IssueWatcherService;
import ru.taska.service.LabelService;
import ru.taska.service.patch.IssuePatchService;
import ru.taska.service.transition.IssueTransitionService;
import ru.taska.transport.grpc.dto.ValidatedIssueByKeyRequest;
import ru.taska.transport.grpc.dto.ValidatedIssueRequest;
import ru.taska.transport.grpc.validator.IssueGrpcRequestValidators;

import validator.GrpcRequestValidators;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Supplier;

@Slf4j
@Service
@RequiredArgsConstructor
public class GrpcIssueService {

    private final IssueRepository issueStatsRepository;


    private final IssueService issueService;
    private final IssueWatcherService issueWatcherService;
    private final IssueTransitionService issueTransitionService;
    private final IssuePatchService issuePatchService;
    private final IssueMapper issueMapper;
    private final LabelService labelService;
    private final LabelMapper labelMapper;
    private final IssueDetailsService issueDetailsService;
    private final IssueDetailsMapper issueDetailsMapper;

    public Mono<CountProjectIssuesBatchInternalResponse> countProjectIssuesBatchInternal(
            Mono<CountProjectIssuesBatchInternalRequest> request) {
        return request.flatMap(req -> GrpcRequestValidators.parseUuidListOrInvalidArgument(
                req.getProjectIdsList(), "projectIds").flatMap(ids -> {
            if (ids.isEmpty()) {
                return Mono.just(CountProjectIssuesBatchInternalResponse.getDefaultInstance());
            }
            var counts = req.hasIssueTypeKey()
                    ? issueStatsRepository.countProjectIssueTypesBatch(ids, req.getIssueTypeKey(), req.getIncludeDeleted())
                    : issueStatsRepository.countProjectsBatch(ids);
            return counts
                    .map(row -> ProjectIssueCount.newBuilder()
                            .setProjectId(row.projectId().toString()).setIssueCount(row.issueCount()).build())
                    .collectList().map(items -> CountProjectIssuesBatchInternalResponse.newBuilder()
                            .addAllItems(items).setFiltersApplied(true).build());
        }));
    }

    @TrackMetrics(counter = "issue-service_create-issue_grpc_counter",
            timer = "issue-service_create-issue_grpc_timer")
    public Mono<IssueResponse> createIssue(Mono<CreateIssueRequest> request) {
        return request
                .flatMap(req -> Mono.zip(
                                            Mono.zip(
                                                    GrpcRequestValidators.requireNonBlankOrInvalidArgument(
                                                            req.getHeader().getRequestId(), "header.requestId"
                                                    ),
                                                    GrpcRequestValidators.requireNonBlankOrInvalidArgument(
                                                            req.getHeader().getNodeId(), "header.nodeId"
                                                    ),
                                                    GrpcRequestValidators.validateIdempotencyKey(
                                                            req.getBody().getIdempotencyKey(), "body.idempotencyKey"
                                                    ),
                                                    GrpcRequestValidators.parseUuidOrInvalidArgument(
                                                            req.getBody().getProjectId(), "body.projectId"
                                                    ),
                                                    validator.IssueTypeKeys.required(req.getBody().hasIssueTypeKey(),
                                                            req.getBody().getIssueTypeKey(), req.getBody().getIssueType()),
                                                    GrpcRequestValidators.requireNonBlankOrInvalidArgument(
                                                            req.getBody().getSummary(), "body.summary"
                                                    ),
                                                    GrpcRequestValidators.requireSpecifiedOrInvalidArgument(
                                                            req.getBody().getPriority(), "body.priority"
                                                    ),
                                                    GrpcRequestValidators.parseUuidOrInvalidArgument(
                                                            req.getBody().getReporterId(), "body.reporterId"
                                                    )),
                                            Mono.zip(
                                                    GrpcRequestValidators.requireOptionalPositiveZeroOrInvalidArgument(
                                                            req.getBody().hasStoryPoints(), req.getBody().getStoryPoints(), "body.storyPoints"
                                                    ),
                                                    GrpcRequestValidators.requireStartDateBeforeDueDate(
                                                            req.getBody().hasStartDate(), req.getBody().getStartDate(),
                                                            req.getBody().hasDueDate(), req.getBody().getDueDate(),
                                                            "body.startDate", "body.dueDate"
                                                    ),
                                                    GrpcRequestValidators.requireOptionalPositiveZeroOrInvalidArgument(
                                                            req.getBody().hasOriginalEstimateMinutes(), req.getBody().getOriginalEstimateMinutes(), "body.originalEstimateMinutes"
                                                    ),
                                                    GrpcRequestValidators.requireOptionalPositiveZeroOrInvalidArgument(
                                                            req.getBody().hasRemainingEstimateMinutes(), req.getBody().getRemainingEstimateMinutes(), "body.remainingEstimateMinutes"
                                                    )
                                            )
                                    )
                        .doOnError(StatusRuntimeException.class, logValidationError(
                                req.getHeader().getRequestId(), req.getHeader().getNodeId(), "createIssue"
                        ))
                        .flatMap(t -> {
                            String requestId = t.getT1().getT1();
                            String nodeId = t.getT1().getT2();
                            String idempotencyKey = t.getT1().getT3();
                            UUID projectId = t.getT1().getT4();
                            ru.taska.domain.IssueType issueType = t.getT1().getT5();
                            String summary = t.getT1().getT6();
                            IssuePriority priority = t.getT1().getT7();
                            UUID reporterId = t.getT1().getT8();
                            BigDecimal storyPoints = t.getT2().getT1().orElse(null);
                            LocalDate startDate = t.getT2().getT2().getFirst().orElse(null);
                            LocalDate dueDate = t.getT2().getT2().getLast().orElse(null);
                            Integer originalEstimateMinutes = t.getT2().getT3().orElse(null);
                            Integer remainingEstimateMinutes = t.getT2().getT4().orElse(null);

                            String description = req.getBody().getDescription();

                            log.info("[{}][{}] createIssue: idempotencyKey={}, projectId={}, issueType={}, summary={}, priority={}, reporterId={} " +
                                    "storyPoints={}, startDate={}, dueDate={}, originalEstimateMinutes={}, remainingEstimateMinutes={}",
                                    requestId, nodeId, idempotencyKey, projectId, issueType, summary, priority, reporterId, storyPoints,
                                     startDate, dueDate, originalEstimateMinutes, remainingEstimateMinutes);

                            return writeWithTenant(() -> issueService.createIssue(
                                            requestId,
                                            nodeId,
                                            idempotencyKey,
                                            projectId,
                                            issueType,
                                            summary,
                                            description,
                                            issueMapper.toDomainIssuePriority(priority),
                                            reporterId,
                                            storyPoints,
                                            startDate,
                                            dueDate,
                                            originalEstimateMinutes,
                                            remainingEstimateMinutes,
                                            req.getBody().hasStatusKey() ? req.getBody().getStatusKey() : null
                                    ))
                                    .doOnNext(issue ->
                                            log.info("[{}][{}] createIssue: successfully created, issueId={}",
                                                    requestId, nodeId, issue.getId())
                                    )
                                    .doOnError(DomainException.class,
                                            logOnError(requestId, nodeId, "createIssue")
                                    );
                        }))
                .map(issueMapper::toIssueProto);
    }

    @TrackMetrics(counter = "issue-service_get-issue_grpc_counter",
            timer = "issue-service_get-issue_grpc_timer")
    public Mono<IssueWithHistoryResponse> getIssue(Mono<GetIssueRequest> request) {
        return request
                .flatMap(req -> Mono.zip(
                                GrpcRequestValidators.requireNonBlankOrInvalidArgument(
                                        req.getHeader().getRequestId(), "header.requestId"
                                ),
                                GrpcRequestValidators.requireNonBlankOrInvalidArgument(
                                        req.getHeader().getNodeId(), "header.nodeId"
                                ),
                                GrpcRequestValidators.parseUuidOrInvalidArgument(
                                        req.getBody().getIssueId(), "body.issueId"
                                ),
                                GrpcRequestValidators.parseUuidOrInvalidArgument(
                                        req.getBody().getActorUserId(), "body.actorUserId"
                                ))
                        .doOnError(StatusRuntimeException.class,
                                logValidationError(
                                        req.getHeader().getRequestId(), req.getHeader().getNodeId(), "getIssue")
                        )
                        .flatMap(t -> {
                            String requestId = t.getT1();
                            String nodeId = t.getT2();
                            UUID issueId = t.getT3();
                            UUID actorUserId = t.getT4();

                            log.info("[{}][{}] getIssue: issueId={}, actorUserId={}",
                                    requestId, nodeId, issueId, actorUserId);

                            return issueService.getIssue(
                                            requestId,
                                            nodeId,
                                            issueId,
                                            actorUserId
                                    )
                                    .flatMap(issueWithHistory -> issueWatcherService
                                            .getWatchState(issueId, actorUserId)
                                            .map(watchState -> issueMapper.toIssueDetailsProto(
                                                    issueWithHistory, watchState
                                            ))
                                    )
                                    .doOnSuccess(e ->
                                            log.info("[{}][{}] getIssue: successfully found, issueId={}, actorUserId={}",
                                                    requestId, nodeId, issueId, actorUserId)
                                    )
                                    .doOnError(logOnError(requestId, nodeId, "getIssue"));
                        }));
    }

    // TODO: Вынести валидацию gRPC-запросов в отдельный слой
    //       и заменить Tuple на именованные Validated*Request,
    //       чтобы разделить этапы валидации и обработки запроса.

    @TrackMetrics(counter = "issue-service_get-issue-details_grpc_counter",
            timer = "issue-service_get-issue-details_grpc_timer")
    public Mono<GetIssueDetailsResponse> getIssueDetails(Mono<GetIssueRequest> request) {
        return request.flatMap(this::validateAndFetchIssueDetails);
    }

    private Mono<GetIssueDetailsResponse> validateAndFetchIssueDetails(GetIssueRequest req) {
        return IssueGrpcRequestValidators.validateIssueScopedRequest(
                        req.getHeader(), req.getBody().getIssueId(), req.getBody().getActorUserId())
                .doOnError(StatusRuntimeException.class,
                        logValidationError(req.getHeader().getRequestId(), req.getHeader().getNodeId(), "getIssueDetails"))
                .flatMap(this::fetchIssueDetails);
    }

    private Mono<GetIssueDetailsResponse> fetchIssueDetails(ValidatedIssueRequest validated) {
        log.info("[{}][{}] getIssueDetails: issueId={}, actorUserId={}",
                validated.requestId(), validated.nodeId(), validated.issueId(), validated.actorUserId());

        return issueDetailsService.getIssueDetails(
                        validated.requestId(), validated.nodeId(), validated.issueId(), validated.actorUserId())
                .map(issueDetailsMapper::toProto)
                .doOnSuccess(response ->
                        log.info("[{}][{}] getIssueDetails: successfully found, issueId={}, actorUserId={}",
                                validated.requestId(), validated.nodeId(), validated.issueId(), validated.actorUserId()))
                .doOnError(logOnError(validated.requestId(), validated.nodeId(), "getIssueDetails"));
    }

    @TrackMetrics(counter = "issue-service_get-issue-by-key_grpc_counter",
            timer = "issue-service_get-issue-by-key_grpc_timer")
    public Mono<IssueResponse> getIssueByKey(Mono<GetIssueByKeyRequest> request) {
        return request.flatMap(this::validateAndFetchIssueByKey);
    }

    private Mono<IssueResponse> validateAndFetchIssueByKey(GetIssueByKeyRequest req) {
        return IssueGrpcRequestValidators.validateIssueKeyScopedRequest(
                        req.getHeader(), req.getBody().getIssueKey(), req.getBody().getActorUserId())
                .doOnError(StatusRuntimeException.class,
                        logValidationError(req.getHeader().getRequestId(), req.getHeader().getNodeId(), "getIssueByKey"))
                .flatMap(this::fetchIssueByKey);
    }

    private Mono<IssueResponse> fetchIssueByKey(ValidatedIssueByKeyRequest validated) {
        log.info("[{}][{}] getIssueByKey: issueKey={}, actorUserId={}",
                validated.requestId(), validated.nodeId(), validated.issueKey(), validated.actorUserId());

        return issueService.getIssueByKey(
                        validated.requestId(), validated.nodeId(), validated.issueKey(), validated.actorUserId())
                .map(issueMapper::toIssueProto)
                .doOnSuccess(response ->
                        log.info("[{}][{}] getIssueByKey: successfully found, issueKey={}, actorUserId={}",
                                validated.requestId(), validated.nodeId(), validated.issueKey(), validated.actorUserId()))
                .doOnError(logOnError(validated.requestId(), validated.nodeId(), "getIssueByKey"));
    }

    @TrackMetrics(counter = "issue-service_list-issues_grpc_counter",
            timer = "issue-service_list-issues_grpc_timer")
    public Mono<ListIssuesResponse> listIssues(Mono<ListIssuesRequest> request) {
        return request
                .flatMap(req -> Mono.zip(
                                        GrpcRequestValidators.requireNonBlankOrInvalidArgument(
                                                req.getHeader().getRequestId(), "header.requestId"
                                        ),
                                        GrpcRequestValidators.requireNonBlankOrInvalidArgument(
                                                req.getHeader().getNodeId(), "header.nodeId"
                                        ),
                                        GrpcRequestValidators.parseUuidOrInvalidArgument(
                                                req.getBody().getProjectId(), "body.projectId"
                                        ),
                                        GrpcRequestValidators.parseUuidOrInvalidArgument(
                                                req.getBody().getActorUserId(), "body.actorUserId"
                                        ),
                                        req.getBody().hasAssigneeId()
                                                ? GrpcRequestValidators.parseUuidOrInvalidArgument(req.getBody().getAssigneeId(), "body.assigneeId").map(Optional::of)
                                                : Mono.just(Optional.<UUID>empty()),
                                        req.getBody().hasLabelId()
                                                ? GrpcRequestValidators.parseUuidOrInvalidArgument(req.getBody().getLabelId(), "body.labelId").map(Optional::of)
                                                : Mono.just(Optional.<UUID>empty())
                                )
                                .doOnError(StatusRuntimeException.class,
                                        logValidationError(
                                                req.getHeader().getRequestId(), req.getHeader().getNodeId(), "listIssues")
                                )
                                .flatMap(t -> {
                                    String requestId = t.getT1();
                                    String nodeId = t.getT2();
                                    UUID projectId = t.getT3();
                                    UUID actorUserId = t.getT4();
                                    UUID assigneeId = t.getT5().orElse(null);
                                    UUID labelId = t.getT6().orElse(null);
                                    String statusKey = req.getBody().hasStatusKey()
                                            ? req.getBody().getStatusKey()
                                            : null;
                                    Integer pageSize = req.getBody().hasPageSize()
                                            ? req.getBody().getPageSize()
                                            : null;
                                    Integer page = req.getBody().hasPage()
                                            ? req.getBody().getPage()
                                            : null;

                                    log.info("[{}][{}] listIssues: projectId={}, actorUserId={}, status={}, assigneeId={}, page={}, pageSize={}, labelId={}",
                                            requestId, nodeId,
                                            projectId,
                                            actorUserId,
                                            statusKey,
                                            assigneeId,
                                            page,
                                            pageSize,
                                            labelId
                                    );

                                    return issueService.listIssues(
                                                    requestId,
                                                    nodeId,
                                                    projectId,
                                                    actorUserId,
                                                    statusKey,
                                                    assigneeId,
                                                    labelId,
                                                    page,
                                                    pageSize
                                            )
                                            .map(result -> ListIssuesResponse.newBuilder()
                                                    .addAllIssues(
                                                            result.items().stream()
                                                                    .map(issueWithLabels->issueMapper.toIssueProto(
                                                                            issueWithLabels.issue(),
                                                                            issueWithLabels.labels()
                                                                    ))
                                                                    .toList()
                                                    )
                                                    .setTotalCount((int) result.totalCount())
                                                    .build()
                                            )
                                            .doOnNext(result ->
                                                    log.info("[{}][{}] listIssues: successfully found {} issues",
                                                            requestId, nodeId, result.getTotalCount())
                                            )
                                            .doOnError(DomainException.class,
                                                    logOnError(requestId, nodeId, "listIssues")
                                            );
                                })
                );
    }

    @TrackMetrics(counter = "issue-service_assign-issue_grpc_counter",
            timer = "issue-service_assign-issue_grpc_timer")
    public Mono<IssueResponse> assignIssue(Mono<AssignIssueRequest> request) {
        return request
                .flatMap(req -> Mono.zip(
                                GrpcRequestValidators.requireNonBlankOrInvalidArgument(
                                        req.getHeader().getRequestId(), "header.requestId"
                                ),
                                GrpcRequestValidators.requireNonBlankOrInvalidArgument(
                                        req.getHeader().getNodeId(), "header.nodeId"
                                ),
                                GrpcRequestValidators.parseUuidOrInvalidArgument(
                                        req.getBody().getIssueId(), "body.issueId"
                                ),
                                GrpcRequestValidators.parseUuidOrInvalidArgument(
                                        req.getBody().getAssigneeId(), "body.assigneeId"
                                ),
                                GrpcRequestValidators.parseUuidOrInvalidArgument(
                                        req.getBody().getActorUserId(), "body.actorUserId"
                                ))
                        .doOnError(StatusRuntimeException.class,
                                logValidationError(
                                        req.getHeader().getRequestId(), req.getHeader().getNodeId(), "assignIssue")
                        )
                        .flatMap(t -> {
                            String requestId = t.getT1();
                            String nodeId = t.getT2();
                            UUID issueId = t.getT3();
                            UUID assigneeId = t.getT4();
                            UUID actorUserId = t.getT5();

                            log.info("[{}][{}] assignIssue: issueId={}, assigneeId={}, actorUserId={}",
                                    requestId, nodeId, issueId, assigneeId, actorUserId);

                            return writeWithTenant(() -> issueService.assignIssue(
                                            requestId,
                                            nodeId,
                                            issueId,
                                            assigneeId,
                                            actorUserId
                                    ))
                                    .doOnSuccess(e ->
                                            log.info("[{}][{}] assignIssue: successfully assigned, issueId={}",
                                                    requestId, nodeId, issueId)
                                    )
                                    .doOnError(DomainException.class,
                                            logOnError(requestId, nodeId, "assignIssue")
                                    );
                        }))
                .map(issueMapper::toIssueProto);
    }


    /**
     * Удаляет задачу на основе Mono<{@link ru.taska.api.issue.v1.DeleteIssueRequest}>
     *
     * @param request .proto с айди задачи и инициатором удаления
     * @return Mono<{@link DeleteIssueResponse}> с соответствующими параметрами созданного проекта
     */
    @TrackMetrics(counter = "issue-service_delete-issue_grpc_counter",
            timer = "issue-service_delete-issue_grpc_timer")
    public Mono<DeleteIssueResponse> deleteIssue(Mono<DeleteIssueRequest> request) {
        return request
                .flatMap(req -> Mono.zip(
                                GrpcRequestValidators.requireNonBlankOrInvalidArgument(
                                        req.getHeader().getRequestId(), "header.requestId"
                                ),
                                GrpcRequestValidators.requireNonBlankOrInvalidArgument(
                                        req.getHeader().getNodeId(), "header.nodeId"
                                ),
                                GrpcRequestValidators.parseUuidOrInvalidArgument(
                                        req.getBody().getIssueId(), "body.issueId"
                                ),
                                GrpcRequestValidators.parseUuidOrInvalidArgument(
                                        req.getBody().getActorUserId(), "body.actorUserId"
                                ))
                        .doOnError(StatusRuntimeException.class,
                                logValidationError(
                                        req.getHeader().getRequestId(), req.getHeader().getNodeId(), "deleteIssue")
                        )
                        .flatMap(t -> {
                            String requestId = t.getT1();
                            String nodeId = t.getT2();
                            UUID issueId = t.getT3();
                            UUID actorUserId = t.getT4();

                            log.info("[{}][{}] deleteIssue: issueId = {}, actorUserId = {}",
                                    requestId, nodeId, issueId, actorUserId);

                            return writeWithTenant(() -> issueService.deleteIssue(
                                    requestId,
                                    nodeId,
                                    issueId,
                                    actorUserId
                            ));
                        })
                        .map(issueMapper::toDeleteIssueProto));
    }

    /**
     * Обновляет задачу на основе Mono<{@link ru.taska.api.issue.v1.UpdateIssueRequest}>
     *
     * @param request .proto с параметрами на обновление задачи
     * @return Mono<{@link UpdateIssueResponse}> с соответствующими параметрами созданного проекта
     */
    @TrackMetrics(counter = "issue-service_update-issue_grpc_counter",
            timer = "issue-service_update-issue_grpc_timer")
    public Mono<UpdateIssueResponse> updateIssue(Mono<UpdateIssueRequest> request) {
        return request
                .flatMap(req -> Mono.zip(
                        Mono.zip(
                                GrpcRequestValidators.requireNonBlankOrInvalidArgument(req.getHeader().getRequestId(), "header.requestId"),
                                GrpcRequestValidators.requireNonBlankOrInvalidArgument(req.getHeader().getNodeId(), "header.nodeId"),
                                GrpcRequestValidators.parseUuidOrInvalidArgument(req.getBody().getIssueId(), "body.issueId"),
                                GrpcRequestValidators.parseUuidOrInvalidArgument(req.getBody().getActorUserId(), "body.actorUserId"),
                                GrpcRequestValidators.requireNonBlankOrInvalidArgument(req.getBody().getSummary(), "body.summary"),
                                GrpcRequestValidators.requireNonBlankOrInvalidArgument(req.getBody().getDescription(), "body.description"),
                                GrpcRequestValidators.requireSpecifiedOrInvalidArgument(req.getBody().getPriority(), "body.priority")
                        ),
                        Mono.zip(
                                GrpcRequestValidators.requireOptionalPositiveZeroOrInvalidArgument(
                                        req.getBody().hasStoryPoints(), req.getBody().getStoryPoints(), "body.storyPoints"
                                ),
                                GrpcRequestValidators.requireStartDateBeforeDueDate(
                                        req.getBody().hasStartDate(), req.getBody().getStartDate(),
                                        req.getBody().hasDueDate(), req.getBody().getDueDate(),
                                        "body.startDate", "body.dueDate"
                                ),
                                GrpcRequestValidators.requireOptionalPositiveZeroOrInvalidArgument(
                                        req.getBody().hasOriginalEstimateMinutes(), req.getBody().getOriginalEstimateMinutes(), "body.originalEstimateMinutes"
                                ),
                                GrpcRequestValidators.requireOptionalPositiveZeroOrInvalidArgument(
                                        req.getBody().hasRemainingEstimateMinutes(), req.getBody().getRemainingEstimateMinutes(), "body.remainingEstimateMinutes"
                                )
                        )
                ))
                .flatMap(t -> {
                    String requestId = t.getT1().getT1();
                    String nodeId = t.getT1().getT2();
                    UUID issueId = t.getT1().getT3();
                    UUID actorUserId = t.getT1().getT4();
                    String summary = t.getT1().getT5();
                    String description = t.getT1().getT6();
                    ru.taska.domain.entity.IssuePriority priority = issueMapper.toDomainIssuePriority(t.getT1().getT7());
                    BigDecimal storyPoints = t.getT2().getT1().orElse(null);
                    LocalDate startDate = t.getT2().getT2().getFirst().orElse(null);
                    LocalDate dueDate = t.getT2().getT2().getLast().orElse(null);
                    Integer originalEstimateMinutes = t.getT2().getT3().orElse(null);
                    Integer remainingEstimateMinutes = t.getT2().getT4().orElse(null);

                    log.info("[{}][{}] updateIssue: issueId = {}, actorUserId = {}, summary = {}, description = {}, priority = {}" +
                                     "storyPoints={}, startDate={}, dueDate={}, originalEstimateMinutes={}, remainingEstimateMinutes={}",
                            requestId, nodeId, issueId, actorUserId, summary, description, priority, storyPoints,
                             startDate, dueDate, originalEstimateMinutes, remainingEstimateMinutes);
                    return writeWithTenant(() -> issueService.updateIssue(requestId, nodeId, issueId, actorUserId, summary, description, priority, storyPoints,
                                                    startDate, dueDate, originalEstimateMinutes, remainingEstimateMinutes));
                })
                .map(issueMapper::toUpdateIssueProto);
    }

    /**
     * Частично обновляет задачу (PATCH) с оптимистичной блокировкой по версии.
     *
     * @param request {@link Mono} с запросом {@link PatchIssueRequest}.
     * @return {@link Mono} с ответом {@link PatchIssueResponse}. {@code version_conflict == true} —
     * версия из {@code If-Match} не совпала с текущей версией задачи в БД, изменения не применены,
     * {@code issue} содержит текущее (неизменённое) состояние задачи. {@code version_conflict == false} —
     * изменения применены, {@code issue} содержит уже обновлённое состояние задачи.
     */
    @TrackMetrics(counter = "issue-service_patch-issue_grpc_counter",
            timer = "issue-service_patch-issue_grpc_timer")
    public Mono<PatchIssueResponse> patchIssue(Mono<PatchIssueRequest> request) {
        return request
                .flatMap(req -> Mono.zip(
                                Mono.zip(
                                        GrpcRequestValidators.requireNonBlankOrInvalidArgument(req.getHeader().getRequestId(), "header.requestId"),
                                        GrpcRequestValidators.requireNonBlankOrInvalidArgument(req.getHeader().getNodeId(), "header.nodeId"),
                                        GrpcRequestValidators.parseUuidOrInvalidArgument(req.getBody().getIssueId(), "body.issueId"),
                                        GrpcRequestValidators.parseUuidOrInvalidArgument(req.getBody().getActorUserId(), "body.actorUserId"),
                                        GrpcRequestValidators.requirePositiveOrInvalidArgument(req.getBody().getVersion(), "body.version"),
                                        validateIfPresent(req.getBody().hasSummary(), () ->
                                                GrpcRequestValidators.requireNonBlankOrInvalidArgument(req.getBody().getSummary(), "body.summary")),
                                        validateIfPresent(req.getBody().hasPriority(), () ->
                                                GrpcRequestValidators.requireSpecifiedOrInvalidArgument(req.getBody().getPriority(), "body.priority"))
                                ),
                                Mono.zip(
                                        NullableFieldParsers.parseNullableString(req.getBody().hasDescription(), req.getBody().getDescription()),
                                        NullableFieldParsers.parseNullableUuid(req.getBody().hasAssigneeId(), req.getBody().getAssigneeId(), "body.assigneeId"),
                                        NullableFieldParsers.parseNullableNonNegativeBigDecimal(req.getBody().hasStoryPoints(), req.getBody().getStoryPoints(), "body.storyPoints"),
                                        NullableFieldParsers.parseNullableDate(req.getBody().hasStartDate(), req.getBody().getStartDate(), "body.startDate"),
                                        NullableFieldParsers.parseNullableDate(req.getBody().hasDueDate(), req.getBody().getDueDate(), "body.dueDate"),
                                        NullableFieldParsers.parseNullableNonNegativeInt32(req.getBody().hasOriginalEstimateMinutes(), req.getBody().getOriginalEstimateMinutes(), "body.originalEstimateMinutes"),
                                        NullableFieldParsers.parseNullableNonNegativeInt32(req.getBody().hasRemainingEstimateMinutes(), req.getBody().getRemainingEstimateMinutes(), "body.remainingEstimateMinutes")
                                )
                        )
                        .doOnError(StatusRuntimeException.class, logValidationError(
                                req.getHeader().getRequestId(), req.getHeader().getNodeId(), "patchIssue"
                        ))
                        .flatMap(t -> {
                            String requestId = t.getT1().getT1();
                            String nodeId = t.getT1().getT2();
                            UUID issueId = t.getT1().getT3();
                            UUID actorUserId = t.getT1().getT4();
                            int version = t.getT1().getT5().intValue();
                            IssuePatch patch = new IssuePatch(
                                    t.getT1().getT6(),
                                    t.getT1().getT7().map(issueMapper::toDomainIssuePriority),
                                    t.getT2().getT1(),
                                    t.getT2().getT2(),
                                    t.getT2().getT3(),
                                    t.getT2().getT4(),
                                    t.getT2().getT5(),
                                    t.getT2().getT6(),
                                    t.getT2().getT7(),
                                    req.getBody().hasIssueTypeKey() ? java.util.Optional.of(validator.IssueTypeKeys.read(
                                            true, req.getBody().getIssueTypeKey(), IssueType.ISSUE_TYPE_UNSPECIFIED)) : java.util.Optional.empty()
                            );

                            log.info("[{}][{}] patchIssue: issueId={}, actorUserId={}, ifMatchVersion={}",
                                    requestId, nodeId, issueId, actorUserId, version);

                            return writeWithTenant(() -> issuePatchService.patchIssue(requestId, nodeId, issueId, actorUserId, version, patch))
                                    .doOnNext(result -> log.info("[{}][{}] patchIssue: issueId={}, versionConflict={}",
                                            requestId, nodeId, issueId, result.versionConflict()))
                                    .doOnError(DomainException.class, logOnError(requestId, nodeId, "patchIssue"));
                        }))
                .map(issueMapper::toPatchIssueResponseProto);
    }

    /**
     * Если поле не пришло — возвращает {@link Optional#empty()} без вызова {@code validatedValueSupplier}.
     * Если пришло — вызывает {@code validatedValueSupplier} и оборачивает результат в {@link Optional}.
     * Используется для полей patch запроса которые не могут быть null.
     *
     * @param present  пришло ли поле в запросе
     * @param validatedValueSupplier проверка/парсинг значения поля; вызывается только если {@code present == true}
     * @param <T>      тип значения после проверки
     * @return {@link Optional#empty()}, если поле не пришло; иначе {@link Optional} со значением
     * или ошибка из {@code validatedValueSupplier}
     */
    private static <T> Mono<Optional<T>> validateIfPresent(boolean present, Supplier<Mono<T>> validatedValueSupplier) {
        if (!present) {
            return Mono.just(Optional.empty());
        }
        return validatedValueSupplier.get().map(Optional::of);
    }

    /**
     * Выполняет переход задачи по workflow.
     *
     * @param request {@link Mono} с запросом {@link TransitionIssueRequest} с данными для перехода задачи по workflow.
     * @return {@link Mono} с ответом {@link IssueWithHistoryResponse}, включающим обновленные данные задачи с историей изменений.
     */
    @TrackMetrics(counter = "issue-service_transition-issue_grpc_counter",
            timer = "issue-service_transition-issue_grpc_timer")
    public Mono<IssueWithHistoryResponse> transitionIssue(Mono<TransitionIssueRequest> request) {
        return request
                .flatMap(req -> Mono.zip(
                                GrpcRequestValidators.requireNonBlankOrInvalidArgument(
                                        req.getHeader().getRequestId(), "header.requestId"
                                ),
                                GrpcRequestValidators.requireNonBlankOrInvalidArgument(
                                        req.getHeader().getNodeId(), "header.nodeId"
                                ),
                                GrpcRequestValidators.parseUuidOrInvalidArgument(
                                        req.getBody().getIssueId(), "body.issueId"
                                ),
                                GrpcRequestValidators.parseUuidOrInvalidArgument(
                                        req.getBody().getTransitionId(), "body.transitionId"
                                ),
                                GrpcRequestValidators.parseUuidOrInvalidArgument(
                                        req.getBody().getActorUserId(), "body.actorUserId"
                                ),
                                Mono.just(req.getBody().getPayload()),
                                validateIfPresent(req.getBody().hasExpectedVersion(), () ->
                                        GrpcRequestValidators.requirePositiveOrInvalidArgument(
                                                req.getBody().getExpectedVersion(), "body.expectedVersion"))
                        )
                        .doOnError(StatusRuntimeException.class,
                                logValidationError(
                                        req.getHeader().getRequestId(),
                                        req.getHeader().getNodeId(),
                                        "transitionIssue"
                                ))
                        .flatMap(t -> {
                            String requestId = t.getT1();
                            String nodeId = t.getT2();
                            UUID issueId = t.getT3();
                            UUID transitionId = t.getT4();
                            UUID actorUserId = t.getT5();
                            String payload = t.getT6();

                            log.info("[{}][{}] transitionIssue: issueId={}, transitionId={}, actorUserId={}",
                                    requestId, nodeId, issueId, transitionId, actorUserId);

                            return writeWithTenant(() -> issueTransitionService.transitionIssue(
                                            requestId,
                                            nodeId,
                                            issueId,
                                            transitionId,
                                            actorUserId,
                                            payload,
                                            t.getT7().map(Number::intValue).orElse(null)
                                    ))
                                    .doOnNext(issueWithHistory ->
                                            log.info(
                                                    "[{}][{}] transitionIssue: issue successfully transitioned, id={}, statusKey={}",
                                                    requestId, nodeId,
                                                    issueWithHistory.getIssue().getId(),
                                                    issueWithHistory.getIssue().getStatusKey())
                                    )
                                    .doOnError(DomainException.class,
                                            logOnError(requestId, nodeId, "transitionIssue")
                                    );
                        }))
                .map(issueMapper::toIssueDetailsProto);
    }


@TrackMetrics(counter = "issue-service_create-project-label_grpc_counter",
            timer = "issue-service_create-project-label_grpc_timer")
    public Mono<ProjectLabelResponse> createProjectLabel(Mono<CreateProjectLabelRequest> request) {
        return request
                .flatMap(req -> Mono.zip(
                                GrpcRequestValidators.requireNonBlankOrInvalidArgument(
                                        req.getHeader().getRequestId(), "header.requestId"
                                ),
                                GrpcRequestValidators.requireNonBlankOrInvalidArgument(
                                        req.getHeader().getNodeId(), "header.nodeId"
                                ),
                                GrpcRequestValidators.parseUuidOrInvalidArgument(
                                        req.getBody().getProjectId(), "body.projectId"
                                ),
                                GrpcRequestValidators.requireNonBlankOrInvalidArgument(
                                        req.getBody().getName(), "body.name"
                                ),
                                GrpcRequestValidators.requireNonBlankOrInvalidArgument(
                                        req.getBody().getColor(), "body.color"
                                ))
                        .doOnError(StatusRuntimeException.class,
                                logValidationError(req.getHeader().getRequestId(), req.getHeader().getNodeId(), "createProjectLabel")
                        )
                        .flatMap(t -> {
                            String requestId = t.getT1();
                            String nodeId = t.getT2();

                            log.info("[{}][{}] createProjectLabel: projectId={}, name={}, color={}",
                                    requestId, nodeId,
                                    req.getBody().getProjectId(),
                                    req.getBody().getName(),
                                    req.getBody().getColor()
                            );

                            LabelCommands.CreateProjectLabelRequestDto requestDto = labelMapper.toCreateProjectLabelRequestDto(req);

                            return labelService.createProjectLabel(requestId, nodeId, requestDto)
                                    .map(labelMapper::toProjectLabelProtoResponse)
                                    .doOnSuccess(result ->
                                            log.info("[{}][{}] createProjectLabel: successfully created, labelId={}",
                                                    requestId, nodeId, result.getId())
                                    )
                                    .doOnError(DomainException.class,
                                            logOnError(requestId, nodeId, "createProjectLabel")
                                    );
                        })
                );
    }

    @TrackMetrics(counter = "issue-service_create-project-label_grpc_counter",
            timer = "issue-service_create-project-label_grpc_timer")
    public Mono<ProjectLabelResponse> updateProjectLabel(Mono<UpdateProjectLabelRequest> request) {
        return request
                .flatMap(req -> Mono.zip(
                                GrpcRequestValidators.requireNonBlankOrInvalidArgument(
                                        req.getHeader().getRequestId(), "header.requestId"
                                ),
                                GrpcRequestValidators.requireNonBlankOrInvalidArgument(
                                        req.getHeader().getNodeId(), "header.nodeId"
                                ),
                                GrpcRequestValidators.parseUuidOrInvalidArgument(
                                        req.getBody().getLabelId(), "body.labelId"
                                ),
                                GrpcRequestValidators.parseUuidOrInvalidArgument(
                                        req.getBody().getProjectId(), "body.projectId"
                                ),
                                GrpcRequestValidators.requireNonBlankOrInvalidArgument(
                                        req.getBody().getName(), "body.name"
                                ),
                                GrpcRequestValidators.requireNonBlankOrInvalidArgument(
                                        req.getBody().getColor(), "body.color"
                                ),
                                GrpcRequestValidators.parseUuidOrInvalidArgument(
                                        req.getBody().getActorUserId(), "body.actorUserId"
                                ))
                        .doOnError(StatusRuntimeException.class,
                                logValidationError(req.getHeader().getRequestId(), req.getHeader().getNodeId(), "updateProjectLabel")
                        )
                        .flatMap(t -> {
                            String requestId = t.getT1();
                            String nodeId = t.getT2();
                            UUID labelId = t.getT3();


                            log.info("[{}][{}] updateProjectLabel: labelId={},projectId={}, name={}, color={}",
                                    requestId, nodeId,
                                    labelId,
                                    req.getBody().getProjectId(),
                                    req.getBody().getName(),
                                    req.getBody().getColor()
                            );

                            LabelCommands.UpdateProjectLabelRequestDto requestDto = labelMapper.toUpdateProjectLabelRequestDto(req);

                            return labelService.updateProjectLabel(requestId, nodeId, requestDto)
                                    .map(labelMapper::toProjectLabelProtoResponse)
                                    .doOnSuccess(result ->
                                            log.info("[{}][{}] updateProjectLabel: successfully updated, labelId={}",
                                                    requestId, nodeId, labelId)
                                    )
                                    .doOnError(DomainException.class,
                                            logOnError(requestId, nodeId, "updateProjectLabel")
                                    );
                        })
                );
    }

    @TrackMetrics(counter = "issue-service_delete-project-label_grpc_counter",
            timer = "issue-service_delete-project-label_grpc_timer")
    public Mono<DeleteProjectLabelResponse> deleteProjectLabel(Mono<DeleteProjectLabelRequest> request) {
        return request
                .flatMap(req -> Mono.zip(
                                        GrpcRequestValidators.requireNonBlankOrInvalidArgument(
                                                req.getHeader().getRequestId(), "header.requestId"),
                                        GrpcRequestValidators.requireNonBlankOrInvalidArgument(
                                                req.getHeader().getNodeId(), "header.nodeId"),
                                        GrpcRequestValidators.parseUuidOrInvalidArgument(
                                                req.getBody().getLabelId(), "body.labelId"),
                                        GrpcRequestValidators.parseUuidOrInvalidArgument(
                                                req.getBody().getProjectId(), "body.projectId"),
                                        GrpcRequestValidators.parseUuidOrInvalidArgument(
                                                req.getBody().getActorUserId(), "body.actorUserId")
                                )
                                .doOnError(StatusRuntimeException.class,
                                        logValidationError(req.getHeader().getRequestId(), req.getHeader().getNodeId(), "deleteProjectLabel")
                                )
                                .flatMap(t -> {
                                    String requestId = t.getT1();
                                    String nodeId = t.getT2();
                                    UUID labelId = t.getT3();

                                    log.info("[{}][{}] deleteProjectLabel: labelId={}, projectId={}",
                                            requestId, nodeId,
                                            labelId,
                                            req.getBody().getProjectId()
                                    );

                                    LabelCommands.DeleteProjectLabelRequestDto requestDto = labelMapper.toDeleteProjectLabelRequestDto(req);

                                    return labelService.deleteProjectLabel(requestId, nodeId, requestDto)
                                            .map(labelMapper::toDeleteProjectLabelProtoResponse)
                                            .doOnSuccess(result ->
                                                    log.info("[{}][{}] deleteProjectLabel: successfully deleted, labelId={}",
                                                            requestId, nodeId, labelId)
                                            )
                                            .doOnError(DomainException.class,
                                                    logOnError(requestId, nodeId, "deleteProjectLabel")
                                            );
                                })
                );
    }

    @TrackMetrics(counter = "issue-service_list-project-labels_grpc_counter",
            timer = "issue-service_list-project-labels_grpc_timer")
    public Mono<ListProjectLabelsResponse> listProjectLabels(Mono<ListProjectLabelsRequest> request) {
        return request
                .flatMap(req -> Mono.zip(
                                        GrpcRequestValidators.requireNonBlankOrInvalidArgument(
                                                req.getHeader().getRequestId(), "header.requestId"),
                                        GrpcRequestValidators.requireNonBlankOrInvalidArgument(
                                                req.getHeader().getNodeId(), "header.nodeId"),
                                        GrpcRequestValidators.parseUuidOrInvalidArgument(
                                                req.getBody().getProjectId(), "body.projectId"),
                                        GrpcRequestValidators.parseUuidOrInvalidArgument(
                                                req.getBody().getActorUserId(), "body.actorUserId")
                                )
                                .doOnError(StatusRuntimeException.class,
                                        logValidationError(req.getHeader().getRequestId(), req.getHeader().getNodeId(), "listProjectLabels")
                                )
                                .flatMap(t -> {
                                    String requestId = t.getT1();
                                    String nodeId = t.getT2();

                                    log.info("[{}][{}] listProjectLabels: projectId={}",
                                            requestId, nodeId,
                                            req.getBody().getProjectId()
                                    );

                                    LabelCommands.ListProjectLabelsRequestDto requestDto = labelMapper.toListProjectLabelsRequestDto(req);

                                    return labelService.listProjectLabels(requestId, nodeId, requestDto)
                                            .map(labelMapper::toListProjectLabelsProtoResponse)
                                            .doOnSuccess(result ->
                                                    log.info("[{}][{}] listProjectLabels: successfully found {} labels",
                                                            requestId, nodeId, result.getTotalCount())
                                            )
                                            .doOnError(DomainException.class,
                                                    logOnError(requestId, nodeId, "listProjectLabels")
                                            );
                                })
                );
    }

    @TrackMetrics(counter = "issue-service_add-issue-label_grpc_counter",
            timer = "issue-service_add-issue-label_grpc_timer")
    public Mono<AddIssueLabelResponse> addIssueLabel(Mono<AddIssueLabelRequest> request) {
        return request
                .flatMap(req -> Mono.zip(
                                        GrpcRequestValidators.requireNonBlankOrInvalidArgument(
                                                req.getHeader().getRequestId(), "header.requestId"),
                                        GrpcRequestValidators.requireNonBlankOrInvalidArgument(
                                                req.getHeader().getNodeId(), "header.nodeId"),
                                        GrpcRequestValidators.parseUuidOrInvalidArgument(
                                                req.getBody().getIssueId(), "body.issueId"),
                                        GrpcRequestValidators.parseUuidOrInvalidArgument(
                                                req.getBody().getLabelId(), "body.labelId"),
                                        GrpcRequestValidators.parseUuidOrInvalidArgument(
                                                req.getBody().getActorUserId(), "body.actorUserId")
                                )
                                .doOnError(StatusRuntimeException.class,
                                        logValidationError(req.getHeader().getRequestId(), req.getHeader().getNodeId(), "addIssueLabel")
                                )
                                .flatMap(t -> {
                                    String requestId = t.getT1();
                                    String nodeId = t.getT2();
                                    String issueId = t.getT2();
                                    UUID labelId = t.getT4();

                                    log.info("[{}][{}] addIssueLabel: issueId={}, labelId={}",
                                            requestId, nodeId,
                                            issueId,
                                            labelId
                                    );

                                    LabelCommands.AddIssueLabelRequestDto requestDto = labelMapper.toAddIssueLabelRequestDto(req);

                                    return writeWithTenant(() -> labelService.addIssueLabel(requestId, nodeId, requestDto))
                                            .map(labelMapper::toAddIssueLabelProtoResponse)
                                            .doOnSuccess(result ->
                                                    log.info("[{}][{}] addIssueLabel: successfully added label={}",
                                                            requestId, nodeId, labelId)
                                            )
                                            .doOnError(DomainException.class,
                                                    logOnError(requestId, nodeId, "addIssueLabel")
                                            );
                                })
                );
    }

    @TrackMetrics(counter = "issue-service_remove-issue-label_grpc_counter",
            timer = "issue-service_remove-issue-label_grpc_timer")
    public Mono<RemoveIssueLabelResponse> removeIssueLabel(Mono<RemoveIssueLabelRequest> request) {
        return request
                .flatMap(req -> Mono.zip(
                                        GrpcRequestValidators.requireNonBlankOrInvalidArgument(
                                                req.getHeader().getRequestId(), "header.requestId"),
                                        GrpcRequestValidators.requireNonBlankOrInvalidArgument(
                                                req.getHeader().getNodeId(), "header.nodeId"),
                                        GrpcRequestValidators.parseUuidOrInvalidArgument(
                                                req.getBody().getIssueId(), "body.issueId"),
                                        GrpcRequestValidators.parseUuidOrInvalidArgument(
                                                req.getBody().getLabelId(), "body.labelId"),
                                        GrpcRequestValidators.parseUuidOrInvalidArgument(
                                                req.getBody().getActorUserId(), "body.actorUserId")
                                )
                                .doOnError(StatusRuntimeException.class,
                                        logValidationError(req.getHeader().getRequestId(), req.getHeader().getNodeId(), "removeIssueLabel")
                                )
                                .flatMap(t -> {
                                    String requestId = t.getT1();
                                    String nodeId = t.getT2();
                                    UUID issueId = t.getT3();
                                    UUID labelId = t.getT4();

                                    log.info("[{}][{}] removeIssueLabel: issueId={}, labelId={}",
                                            requestId, nodeId,
                                            issueId,
                                            labelId
                                    );

                                    LabelCommands.RemoveIssueLabelRequestDto requestDto = labelMapper.toRemoveIssueLabelRequestDto(req);

                                    return writeWithTenant(() -> labelService.removeIssueLabel(requestId, nodeId, requestDto))
                                            .map(labelMapper::toRemoveIssueLabelProtoResponse)
                                            .doOnSuccess(result ->
                                                    log.info("[{}][{}] removeIssueLabel: successfully removed label={}",
                                                            requestId, nodeId, labelId)
                                            )
                                            .doOnError(DomainException.class,
                                                    logOnError(requestId, nodeId, "removeIssueLabel")
                                            );
                                })
                );
    }

    @TrackMetrics(counter = "issue-service_list-issue-labels_grpc_counter",
            timer = "issue-service_list-issue-labels_grpc_timer")
    public Mono<ListIssueLabelsResponse> listIssueLabels(Mono<ListIssueLabelsRequest> request) {
        return request
                .flatMap(req -> Mono.zip(
                                        GrpcRequestValidators.requireNonBlankOrInvalidArgument(
                                                req.getHeader().getRequestId(), "header.requestId"),
                                        GrpcRequestValidators.requireNonBlankOrInvalidArgument(
                                                req.getHeader().getNodeId(), "header.nodeId"),
                                        GrpcRequestValidators.parseUuidOrInvalidArgument(
                                                req.getBody().getIssueId(), "body.issueId"),
                                        GrpcRequestValidators.parseUuidOrInvalidArgument(
                                                req.getBody().getActorUserId(), "body.actorUserId")
                                )
                                .doOnError(StatusRuntimeException.class,
                                        logValidationError(req.getHeader().getRequestId(), req.getHeader().getNodeId(), "listIssueLabels")
                                )
                                .flatMap(t -> {
                                    String requestId = t.getT1();
                                    String nodeId = t.getT2();

                                    log.info("[{}][{}] listIssueLabels: issueId={}",
                                            requestId, nodeId,
                                            req.getBody().getIssueId()
                                    );

                                    LabelCommands.ListIssueLabelsRequestDto requestDto = labelMapper.toListIssueLabelsRequestDto(req);

                                    return labelService.listIssueLabels(requestId, nodeId, requestDto)
                                            .map(labelMapper::toListIssueLabelsProtoResponse)
                                            .doOnSuccess(result ->
                                                    log.info("[{}][{}] listIssueLabels: successfully found labels",
                                                            requestId, nodeId)
                                            )
                                            .doOnError(DomainException.class,
                                                    logOnError(requestId, nodeId, "listIssueLabels")
                                            );
                                })
                );
    }

    @TrackMetrics(counter = "issue-service_search-issues_grpc_counter",
            timer = "issue-service_search-issues_grpc_timer")
    public Mono<SearchIssuesResponse> searchIssues(Mono<SearchIssuesRequest> request) {
        return request
                .flatMap(req ->
                        Mono.zip(
                                        GrpcRequestValidators.requireNonBlankOrInvalidArgument(req.getHeader().getRequestId(), "header.requestId"),
                                        GrpcRequestValidators.requireNonBlankOrInvalidArgument(req.getHeader().getNodeId(), "header.nodeId"),
                                        GrpcRequestValidators.parseUuidOrInvalidArgument(req.getBody().getActorUserId(), "body.actorUserId"),
                                        GrpcRequestValidators.parseOptionalUuidOrInvalidArgument(req.getBody().hasProjectId(), req.getBody().getProjectId(), "body.projectId"),
                                        GrpcRequestValidators.parseOptionalUuidOrInvalidArgument(req.getBody().hasAssigneeId(), req.getBody().getAssigneeId(), "body.assigneeId"),
                                        GrpcRequestValidators.parseOptionalUuidOrInvalidArgument(req.getBody().hasReporterId(), req.getBody().getReporterId(), "body.reporterId"),
                                        GrpcRequestValidators.requireOptionalPositiveZeroOrInvalidArgument(req.getBody().hasPage(), req.getBody().getPage(), "body.page"),
                                        GrpcRequestValidators.requireOptionalPositiveOrInvalidArgument(req.getBody().hasPageSize(), req.getBody().getPageSize(), "body.pageSize")
                                )
                                .zipWith(
                                        Mono.zip(
                                                GrpcRequestValidators.requireOptionalSpecifiedOrInvalidArgument(req.getBody().hasPriority(), req.getBody().getPriority(), "body.priority"),
                                                validator.IssueTypeKeys.optional(req.getBody().hasIssueTypeKey(), req.getBody().getIssueTypeKey(), req.getBody().hasIssueType(), req.getBody().getIssueType())
                                        )
                                )
                                .doOnError(
                                        StatusRuntimeException.class,
                                        logValidationError(
                                                req.getHeader().getRequestId(),
                                                req.getHeader().getNodeId(),
                                                "searchIssues"
                                        )
                                )
                                .flatMap(t -> {
                                    var values = t.getT1();
                                    var enums = t.getT2();

                                    String requestId = values.getT1();
                                    String nodeId = values.getT2();
                                    UUID actorUserId = values.getT3();
                                    UUID projectId = values.getT4().orElse(null);
                                    UUID assigneeId = values.getT5().orElse(null);
                                    UUID reporterId = values.getT6().orElse(null);
                                    Integer page = values.getT7().orElse(null);
                                    Integer pageSize = values.getT8().orElse(null);

                                    IssuePriority protoPriority = enums.getT1().orElse(null);
                                    ru.taska.domain.IssueType protoIssueType = enums.getT2().orElse(null);

                                    ru.taska.domain.entity.IssuePriority priority = protoPriority != null
                                            ? issueMapper.toDomainIssuePriority(protoPriority)
                                            : null;

                                    ru.taska.domain.IssueType issueType = protoIssueType;

                                    String query = req.getBody().hasQuery()
                                            ? req.getBody().getQuery()
                                            : null;

                                    String statusKey = req.getBody().hasStatusKey()
                                            ? req.getBody().getStatusKey()
                                            : null;

                                    log.info(
                                            "[{}][{}] searchIssues: query={}, projectId={}, actorUserId={}, " +
                                                    "statusKey={}, assigneeId={}, reporterId={}, priority={}, " +
                                                    "issueType={}, page={}, pageSize={}",
                                            requestId, nodeId,query,projectId,actorUserId,
                                            statusKey,assigneeId,reporterId,priority,
                                            issueType,page,pageSize
                                    );

                                    return issueService.searchIssues(
                                                    requestId,
                                                    nodeId,
                                                    actorUserId,
                                                    query,
                                                    projectId,
                                                    statusKey,
                                                    assigneeId,
                                                    reporterId,
                                                    priority,
                                                    issueType,
                                                    page,
                                                    pageSize
                                            )
                                            .map(result ->
                                                    SearchIssuesResponse.newBuilder()
                                                            .addAllIssues(
                                                                    result.items().stream()
                                                                            .map(issueMapper::toIssueShortProto)
                                                                            .toList()
                                                            )
                                                            .setTotalCount((int) result.totalCount())
                                                            .build()
                                            )
                                            .doOnNext(response ->
                                                    log.info(
                                                            "[{}][{}] searchIssues: successfully found {} issues",
                                                            requestId,
                                                            nodeId,
                                                            response.getTotalCount()
                                                    )
                                            )
                                            .doOnError(
                                                    DomainException.class,
                                                    logOnError(requestId,nodeId,"searchIssues")
                                            );
                                })
                )
                .transform(GrpcExceptionHandler.withErrorHandling("searchIssues"));
    }
    @TrackMetrics(counter = "issue-service_list-issues-board_grpc_counter",
            timer = "issue-service_list-issues-board_grpc_timer")
    public Mono<ListIssuesForBoardResponse> listIssuesForBoard(Mono<ListIssuesForBoardRequest> request){
        return request.flatMap(
                req ->
                        Mono.zip(
                                        GrpcRequestValidators.requireNonBlankOrInvalidArgument(
                                                req.getHeader().getRequestId(), "header.requestId"),
                                        GrpcRequestValidators.requireNonBlankOrInvalidArgument(
                                                req.getHeader().getNodeId(), "header.nodeId"),
                                        GrpcRequestValidators.parseUuidOrInvalidArgument(
                                                req.getBody().getProjectId(), "body.projectId"),
                                        GrpcRequestValidators.parseUuidOrInvalidArgument(
                                                req.getBody().getActorUserId(), "body.actorUserId"),
                                        req.getBody().hasAssigneeId()
                                                ? GrpcRequestValidators.parseUuidOrInvalidArgument(
                                                                req.getBody().getAssigneeId(),
                                                                "body.assigneeId")
                                                        .map(Optional::of)
                                                : Mono.just(Optional.<UUID>empty()),
                                        validateLabelIds(req.getBody().getLabelIdsList()),
                                        validateBoardCursor(req.getBody()),
                                        validateBoardTime(
                                                req.getBody().hasDoneSince(),
                                                req.getBody().getDoneSince(),
                                                "doneSince"))
                                .doOnError(
                                        StatusRuntimeException.class,
                                        logValidationError(
                                                req.getHeader().getRequestId(),
                                                req.getHeader().getNodeId(),
                                                "listIssuesForBoard"))
                                .flatMap(
                                        t -> {
                                            String requestId = t.getT1();
                                            String nodeId = t.getT2();
                                            UUID projectId = t.getT3();
                                            UUID actorUserId = t.getT4();
                                            UUID assigneeId = t.getT5().orElse(null);
                                            String statusKey =
                                                    req.getBody().hasStatusKey()
                                                                    && !req.getBody()
                                                                            .getStatusKey()
                                                                            .isBlank()
                                                            ? req.getBody().getStatusKey()
                                                            : null;
                                            Integer pageSizePerColumn =
                                                    req.getBody().hasPageSizePerColumn()
                                                            ? req.getBody().getPageSizePerColumn()
                                                            : null;
                                            if (pageSizePerColumn != null
                                                    && (pageSizePerColumn < 1
                                                            || pageSizePerColumn > 200)) {
                                                return Mono.error(
                                                        io.grpc.Status.INVALID_ARGUMENT
                                                                .withDescription(
                                                                        "body.pageSizePerColumn"
                                                                            + " must be between 1"
                                                                            + " and 200")
                                                                .asRuntimeException());
                                            }
                                            ru.taska.domain.IssueType issueType =
                                                    (req.getBody().hasIssueTypeKey()
                                                                    || req.getBody()
                                                                                    .getIssueTypeValue()
                                                                            != 0)
                                                            ? validator.IssueTypeKeys.read(
                                                                    req.getBody().hasIssueTypeKey(),
                                                                    req.getBody().getIssueTypeKey(),
                                                                    req.getBody().getIssueType())
                                                            : null;
                                            ru.taska.domain.entity.IssuePriority priority =
                                                    req.getBody().getPriority()
                                                                    == IssuePriority
                                                                            .ISSUE_PRIORITY_UNSPECIFIED
                                                            ? null
                                                            : issueMapper.toDomainIssuePriority(
                                                                    req.getBody().getPriority());
                                            String query =
                                                    req.getBody().hasQuery()
                                                                    && !req.getBody()
                                                                            .getQuery()
                                                                            .isBlank()
                                                            ? req.getBody().getQuery()
                                                            : null;
                                            List<UUID> labelIds =
                                                    t.getT6().isEmpty() ? null : t.getT6();

                                            log.info(
                                                    "[{}][{}] listIssuesForBoard: projectId={},"
                                                        + " actorUserId={}, statusKey={},"
                                                        + " assigneeId={}, issueType={},"
                                                        + " includeDone={}, labelIds={},"
                                                        + " pageSizePerColumn={}, priority={},"
                                                        + " query={}",
                                                    requestId,
                                                    nodeId,
                                                    projectId,
                                                    actorUserId,
                                                    statusKey,
                                                    assigneeId,
                                                    issueType,
                                                    req.getBody().getIncludeDone(),
                                                    labelIds,
                                                    pageSizePerColumn,
                                                    priority,
                                                    query);
                                            BoardCursor cursor = t.getT7().orElse(null);
                                            var options =
                                                    new ru.taska.board.BoardReadOptions(
                                                            t.getT8().orElse(null),
                                                            req.getBody().hasColumnOrdering()
                                                                    ? req.getBody()
                                                                            .getColumnOrdering()
                                                                            .getUpdatedStatusKeysList()
                                                                    : null);
                                            Mono<ListIssuesForBoardResponse> result;
                                            if (statusKey != null
                                                    && (cursor != null
                                                            || pageSizePerColumn != null)) {
                                                result =
                                                        issueService
                                                                .listBoardColumnPage(
                                                                        requestId,
                                                                        nodeId,
                                                                        actorUserId,
                                                                        projectId,
                                                                        statusKey,
                                                                        assigneeId,
                                                                        issueType,
                                                                        req.getBody()
                                                                                .getIncludeDone(),
                                                                        req.getBody()
                                                                                .getDoneStatusKeysList(),
                                                                        labelIds,
                                                                        pageSizePerColumn == null
                                                                                ? 50
                                                                                : pageSizePerColumn,
                                                                        priority,
                                                                        query,
                                                                        cursor == null
                                                                                ? null
                                                                                : cursor.at(),
                                                                        cursor == null
                                                                                ? null
                                                                                : cursor.id(),
                                                                        options)
                                                                .map(
                                                                        page ->
                                                                                ListIssuesForBoardResponse
                                                                                        .newBuilder()
                                                                                        .addAllIssues(
                                                                                                page
                                                                                                        .items())
                                                                                        .setTotalCount(
                                                                                                page
                                                                                                        .totalCount())
                                                                                        .setHasMore(
                                                                                                page
                                                                                                        .hasMore())
                                                                                        .build());
                                            } else {
                                                // Legacy status-only requests without pagination
                                                // remain unbounded.
                                                result =
                                                        issueService
                                                                .listIssueBoard(
                                                                        requestId,
                                                                        nodeId,
                                                                        actorUserId,
                                                                        projectId,
                                                                        statusKey,
                                                                        assigneeId,
                                                                        issueType,
                                                                        req.getBody()
                                                                                .getIncludeDone(),
                                                                        req.getBody()
                                                                                .getDoneStatusKeysList(),
                                                                        labelIds,
                                                                        pageSizePerColumn,
                                                                        priority,
                                                                        query,
                                                                        options)
                                                                .map(
                                                                        issues ->
                                                                                ListIssuesForBoardResponse
                                                                                        .newBuilder()
                                                                                        .addAllIssues(
                                                                                                issues)
                                                                                        .build());
                                            }
                                            return result.map(
                                                            response ->
                                                                    response.toBuilder()
                                                                            .setBoardReadVersion(1)
                                                                            .build())
                                                    .doOnSuccess(
                                                            response ->
                                                                    log.info(
                                                                            "[{}][{}]"
                                                                                + " listIssuesForBoard:"
                                                                                + " successfully"
                                                                                + " found {}"
                                                                                + " issues",
                                                                            requestId,
                                                                            nodeId,
                                                                            response
                                                                                    .getIssuesCount()))
                                                    .doOnError(
                                                            DomainException.class,
                                                            logOnError(
                                                                    req.getHeader().getRequestId(),
                                                                    req.getHeader().getNodeId(),
                                                                    "listIssuesForBoard"));
                                        }));
    }

    private record BoardCursor(Instant at, UUID id) {}

    private Mono<Optional<Instant>> validateBoardTime(
            boolean present, com.google.protobuf.Timestamp timestamp, String field) {
        if (!present) return Mono.just(Optional.empty());
        if (timestamp.getSeconds() < -62135596800L
                || timestamp.getSeconds() > 253402300799L
                || timestamp.getNanos() < 0
                || timestamp.getNanos() > 999999999)
            return Mono.error(
                    io.grpc.Status.INVALID_ARGUMENT
                            .withDescription("body." + field + " is invalid")
                            .asRuntimeException());
        return Mono.just(
                Optional.of(Instant.ofEpochSecond(timestamp.getSeconds(), timestamp.getNanos())));
    }

    private Mono<Optional<BoardCursor>> validateBoardCursor(ListIssuesForBoardRequestBody body) {
        boolean created = body.hasAfterCreatedAt(), updated = body.hasAfterUpdatedAt();
        var orderKeys =
                body.hasColumnOrdering()
                        ? body.getColumnOrdering().getUpdatedStatusKeysList()
                        : body.getDoneStatusKeysList();
        boolean descending = body.hasStatusKey() && orderKeys.contains(body.getStatusKey());
        if (created && updated
                || (created || updated) != body.hasAfterId()
                || (created || updated)
                        && (!body.hasStatusKey()
                                || body.getStatusKey().isBlank()
                                || descending != updated))
            return Mono.error(
                    io.grpc.Status.INVALID_ARGUMENT
                            .withDescription(
                                    "Use afterUpdatedAt/afterId for DONE and afterCreatedAt/afterId"
                                        + " otherwise, with statusKey")
                            .asRuntimeException());
        if (!created && !updated) return Mono.just(Optional.empty());
        return validateBoardTime(
                        true,
                        updated ? body.getAfterUpdatedAt() : body.getAfterCreatedAt(),
                        updated ? "afterUpdatedAt" : "afterCreatedAt")
                .zipWith(
                        GrpcRequestValidators.parseUuidOrInvalidArgument(
                                body.getAfterId(), "body.afterId"))
                .map(
                        pair ->
                                Optional.of(
                                        new BoardCursor(pair.getT1().orElseThrow(), pair.getT2())));
    }

    /**
     * Валидирует {@code body.labelIds}: каждый элемент должен быть валидным UUID.
     * Пустой список считается валидным (фильтр по меткам не задан).
     */
    private Mono<List<UUID>> validateLabelIds(List<String> rawLabelIds) {
        return Flux.fromIterable(rawLabelIds)
                .concatMap(raw -> GrpcRequestValidators.parseUuidOrInvalidArgument(raw, "body.labelIds"))
                .collectList();
    }
}
