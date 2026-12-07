package ru.taska.controller;

import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;
import ru.taska.api.WorklogsApi;
import ru.taska.domain.EndpointSecurity;
import ru.taska.domain.dto.AddIssueWorklogRequestDto;
import ru.taska.domain.dto.IssueWorklogResponseDto;
import ru.taska.domain.dto.ListIssueWorklogsResponseDto;
import ru.taska.domain.dto.UpdateIssueWorklogRequestDto;
import ru.taska.filter.GatewayRequestExecutor;
import ru.taska.transport.grpc.GrpcIssueWorklogServiceClient;

import java.util.UUID;
import ru.taska.transport.grpc.IssueSubresourceScope;

/**
 * REST-контроллер для работы с worklog у задач.
 * Делегирует обработку запросов {@link GatewayRequestExecutor}
 * и взаимодействие с issue-сервисом через {@link GrpcIssueWorklogServiceClient}.
 *
 * projectId передаётся в подписанное тело RPC и проверяется вместе с issueId и ACL проекта.
 */
@RestController
@RequiredArgsConstructor
public class WorklogController implements WorklogsApi {
    private final GatewayRequestExecutor executor;
    private final GrpcIssueWorklogServiceClient worklogClient;

    /**
     * {@inheritDoc}
     */
    @Override
    public Mono<ResponseEntity<IssueWorklogResponseDto>> addIssueWorklog(
            UUID projectId,
            UUID issueId,
            Mono<AddIssueWorklogRequestDto> requestDto,
            String idempotencyKey,
            ServerWebExchange exchange
    ) {
        return executor.execute(exchange, EndpointSecurity.PROTECTED, context ->
                worklogClient.addIssueWorklog(
                        issueId.toString(),
                        requestDto,
                        context,
                        IssueSubresourceScope.from(projectId, exchange, context.requestId(), context.verified() != null)
                ).map(responseBody ->
                        ResponseEntity.status(HttpStatus.CREATED).body(responseBody)
                ));
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Mono<ResponseEntity<Void>> deleteIssueWorklog(
            UUID projectId,
            UUID issueId,
            UUID worklogId,
            String idempotencyKey,
            String ifMatch,
            ServerWebExchange exchange
    ) {
        return executor.execute(exchange, EndpointSecurity.PROTECTED, context ->
                worklogClient.deleteIssueWorklog(
                        issueId.toString(),
                        worklogId.toString(),
                        context,
                        IssueSubresourceScope.from(projectId, exchange, context.requestId(), context.verified() != null)
                ).thenReturn(ResponseEntity.noContent().build()));
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Mono<ResponseEntity<ListIssueWorklogsResponseDto>> listIssueWorklogs(
            UUID projectId,
            UUID issueId,
            Integer page,
            Integer pageSize,
            ServerWebExchange exchange
    ) {
        return executor.execute(exchange, EndpointSecurity.PROTECTED, context ->
                worklogClient.listIssueWorklogs(
                        issueId.toString(),
                        page,
                        pageSize,
                        context,
                        IssueSubresourceScope.from(projectId, exchange, context.requestId(), context.verified() != null)
                ).map(ResponseEntity::ok));
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Mono<ResponseEntity<IssueWorklogResponseDto>> updateIssueWorklog(
            UUID projectId,
            UUID issueId,
            UUID worklogId,
            Mono<UpdateIssueWorklogRequestDto> request,
            String idempotencyKey,
            String ifMatch,
            ServerWebExchange exchange
    ) {
        return executor.execute(exchange, EndpointSecurity.PROTECTED, context ->
                worklogClient.updateIssueWorklog(
                        issueId.toString(),
                        worklogId.toString(),
                        request,
                        context,
                        IssueSubresourceScope.from(projectId, exchange, context.requestId(), context.verified() != null)
                ).map(ResponseEntity::ok));
    }

}
