package ru.taska.transport.grpc;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;
import ru.taska.api.common.v1.Header;
import ru.taska.api.issue.v1.AddIssueCommentRequest;
import ru.taska.api.issue.v1.AddIssueCommentRequestBody;
import ru.taska.api.issue.v1.DeleteIssueCommentRequest;
import ru.taska.api.issue.v1.DeleteIssueCommentRequestBody;
import ru.taska.api.issue.v1.ListIssueCommentsRequest;
import ru.taska.api.issue.v1.ListIssueCommentsRequestBody;
import ru.taska.api.issue.v1.ReactorIssueServiceGrpc;
import ru.taska.api.issue.v1.UpdateIssueCommentRequest;
import ru.taska.api.issue.v1.UpdateIssueCommentRequestBody;
import ru.taska.config.props.GrpcClientProperties;
import ru.taska.domain.GatewayContext;
import ru.taska.domain.dto.CommentResponseDto;
import ru.taska.domain.dto.CommentsListResponseDto;
import ru.taska.mapper.CommentRestMapper;

import java.util.UUID;
import java.util.concurrent.TimeUnit;

/**
 * gRPC-клиент для взаимодействия с комментариями в issue-service.
 * Формирует protobuf-запросы, вызывает gRPC-методы и преобразует ответы в REST DTO.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class GrpcCommentServiceClient {

    private final ReactorIssueServiceGrpc.ReactorIssueServiceStub issueServiceStub;
    private final CommentRestMapper commentRestMapper;
    private final GrpcClientProperties properties;

    /**
     * Получает список комментариев к задаче.
     */
    public Mono<CommentsListResponseDto> listComments(
            UUID issueId,
            UUID actorUserId,
            Integer page,
            Integer pageSize,
            GatewayContext context
    ) {
        return listComments(issueId, actorUserId, page, pageSize, context, null);
    }

    public Mono<CommentsListResponseDto> listComments(
            UUID issueId,
            UUID actorUserId,
            Integer page,
            Integer pageSize,
            GatewayContext context,
            IssueSubresourceScope scope
    ) {
        log.info("[{}] Calling listComments for issue: {}", context.requestId(), issueId);

        ListIssueCommentsRequest request = ListIssueCommentsRequest.newBuilder()
                .setHeader(buildGrpcHeader(context))
                .setBody(ListIssueCommentsRequestBody.newBuilder()
                        .setIssueId(issueId.toString())
                        .setActorUserId(actorUserId.toString())
                        .setPage(page != null ? page : 0)
                        .setPageSize(pageSize != null ? pageSize : 20)
                        .build())
                .build();

        return ru.taska.security.tenant.RpcContextBridge.outbound(() -> dynamicStub().listIssueComments(Mono.just(scope==null?request:scope.bind(request))))
                .map(commentRestMapper::toCommentsListResponseDto);
    }

    /**
     * Добавляет комментарий к задаче.
     */
    public Mono<CommentResponseDto> addComment(
            UUID issueId,
            UUID authorUserId,
            String body,
            GatewayContext context
    ) {
        return addComment(issueId, authorUserId, body, context, null);
    }

    public Mono<CommentResponseDto> addComment(
            UUID issueId,
            UUID authorUserId,
            String body,
            GatewayContext context,
            IssueSubresourceScope scope
    ) {
        log.info("[{}] Calling addComment for issue: {}", context.requestId(), issueId);

        AddIssueCommentRequest request = AddIssueCommentRequest.newBuilder()
                .setHeader(buildGrpcHeader(context))
                .setBody(AddIssueCommentRequestBody.newBuilder()
                        .setIssueId(issueId.toString())
                        .setAuthorUserId(authorUserId.toString())
                        .setBody(body)
                        .build())
                .build();

        return ru.taska.security.tenant.RpcContextBridge.outbound(() -> dynamicStub().addIssueComment(Mono.just(scope==null?request:scope.bind(request))))
                .map(commentRestMapper::toCommentResponseDto);
    }

    /**
     * Обновляет комментарий.
     */
    public Mono<CommentResponseDto> updateComment(
            UUID issueId,
            UUID commentId,
            UUID actorUserId,
            String body,
            GatewayContext context
    ) {
        return updateComment(issueId, commentId, actorUserId, body, context, null);
    }

    public Mono<CommentResponseDto> updateComment(
            UUID issueId,
            UUID commentId,
            UUID actorUserId,
            String body,
            GatewayContext context,
            IssueSubresourceScope scope
    ) {
        log.info("[{}] Calling updateComment: {}", context.requestId(), commentId);

        UpdateIssueCommentRequest request = UpdateIssueCommentRequest.newBuilder()
                .setHeader(buildGrpcHeader(context))
                .setBody(UpdateIssueCommentRequestBody.newBuilder()
                        .setIssueId(issueId.toString())
                        .setCommentId(commentId.toString())
                        .setActorUserId(actorUserId.toString())
                        .setBody(body)
                        .build())
                .build();

        return ru.taska.security.tenant.RpcContextBridge.outbound(() -> dynamicStub().updateIssueComment(Mono.just(scope==null?request:scope.bind(request))))
                .map(commentRestMapper::toCommentResponseDto);
    }

    /**
     * Удаляет комментарий.
     */
    public Mono<Void> deleteComment(
            UUID issueId,
            UUID commentId,
            UUID actorUserId,
            GatewayContext context
    ) {
        return deleteComment(issueId, commentId, actorUserId, context, null);
    }

    public Mono<Void> deleteComment(
            UUID issueId,
            UUID commentId,
            UUID actorUserId,
            GatewayContext context,
            IssueSubresourceScope scope
    ) {
        log.info("[{}] Calling deleteComment: {}", context.requestId(), commentId);

        DeleteIssueCommentRequest request = DeleteIssueCommentRequest.newBuilder()
                .setHeader(buildGrpcHeader(context))
                .setBody(DeleteIssueCommentRequestBody.newBuilder()
                        .setIssueId(issueId.toString())
                        .setCommentId(commentId.toString())
                        .setActorUserId(actorUserId.toString())
                        .build())
                .build();

        return ru.taska.security.tenant.RpcContextBridge.outbound(() -> dynamicStub().deleteIssueComment(Mono.just(scope==null?request:scope.bind(request))))
                .then();
    }

    /**
     * Возвращает gRPC stub с динамически настроенным временем ожидания (deadline).
     */
    private ReactorIssueServiceGrpc.ReactorIssueServiceStub dynamicStub() {
        return issueServiceStub.withDeadlineAfter(
                properties.issueService().deadlineDuration().toMillis(),
                TimeUnit.MILLISECONDS
        );
    }

    private Header buildGrpcHeader(GatewayContext context) {
        return ru.taska.mapper.MappingUtils.buildGrpcHeader(context);
    }
}