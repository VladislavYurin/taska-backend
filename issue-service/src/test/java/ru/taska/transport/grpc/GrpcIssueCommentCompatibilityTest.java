package ru.taska.transport.grpc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.util.List;
import java.util.UUID;
import mapper.GrpcErrorDetails;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;
import ru.taska.api.common.v1.Header;
import ru.taska.api.issue.v1.*;
import ru.taska.domain.entity.IssueComment;
import ru.taska.domain.util.PageResult;
import ru.taska.mapper.CommentMapper;
import ru.taska.security.tenant.VerifiedTenantContext;
import ru.taska.service.CommentService;

class GrpcIssueCommentCompatibilityTest {
    enum Mutation { ADD, UPDATE, DELETE }

    private static final UUID ISSUE = UUID.randomUUID();
    private static final UUID ACTOR = UUID.randomUUID();
    private static final UUID COMMENT = UUID.randomUUID();
    private static final Header HEADER = Header.newBuilder().setRequestId("compatibility")
            .setNodeId("test").build();
    private final CommentService domain = mock(CommentService.class);
    private final CommentMapper mapper = mock(CommentMapper.class);
    private final GrpcIssueCommentService rpc = new GrpcIssueCommentService(domain, mapper);

    @ParameterizedTest
    @EnumSource(Mutation.class)
    void classicMutationRefusesBeforeCallingDomain(Mutation mutation) {
        assertTenantRequired(invoke(mutation, ISSUE.toString()));
        verifyNoInteractions(domain, mapper);
    }

    @ParameterizedTest
    @EnumSource(Mutation.class)
    void globalVerifiedContextWithoutTenantCannotWrite(Mutation mutation) {
        var global = mock(VerifiedTenantContext.class);
        when(global.tenantId()).thenReturn("");
        assertTenantRequired(invoke(mutation, ISSUE.toString())
                .contextWrite(context -> context.put(VerifiedTenantContext.class, global)));
        verifyNoInteractions(domain, mapper);
    }

    @ParameterizedTest
    @EnumSource(Mutation.class)
    void invalidInputRetainsValidationError(Mutation mutation) {
        StepVerifier.create(invoke(mutation, "not-a-uuid"))
                .expectErrorSatisfies(error -> assertThat(Status.fromThrowable(error).getCode())
                        .isEqualTo(Status.Code.INVALID_ARGUMENT)).verify();
        verifyNoInteractions(domain, mapper);
    }

    @ParameterizedTest
    @EnumSource(Mutation.class)
    void verifiedTenantPreservesExistingDomainCall(Mutation mutation) {
        var verified = mock(VerifiedTenantContext.class);
        when(verified.tenantId()).thenReturn(UUID.randomUUID().toString());
        var comment = IssueComment.builder().id(COMMENT).build();
        switch (mutation) {
            case ADD -> {
                when(domain.addComment("compatibility", "test", ISSUE, ACTOR, "text"))
                        .thenReturn(Mono.just(comment));
                when(mapper.toAddCommentResponse(comment)).thenReturn(AddIssueCommentResponse.getDefaultInstance());
            }
            case UPDATE -> {
                when(domain.updateComment("compatibility", "test", ISSUE, COMMENT, ACTOR, "text"))
                        .thenReturn(Mono.just(comment));
                when(mapper.toUpdateCommentResponse(comment)).thenReturn(UpdateIssueCommentResponse.getDefaultInstance());
            }
            case DELETE -> {
                when(domain.deleteComment("compatibility", "test", ISSUE, COMMENT, ACTOR))
                        .thenReturn(Mono.just(comment));
                when(mapper.toDeleteCommentResponse(comment)).thenReturn(DeleteIssueCommentResponse.getDefaultInstance());
            }
        }
        StepVerifier.create(invoke(mutation, ISSUE.toString())
                .contextWrite(context -> context.put(VerifiedTenantContext.class, verified)))
                .expectNextCount(1).verifyComplete();
        switch (mutation) {
            case ADD -> verify(domain).addComment("compatibility", "test", ISSUE, ACTOR, "text");
            case UPDATE -> verify(domain).updateComment("compatibility", "test", ISSUE, COMMENT, ACTOR, "text");
            case DELETE -> verify(domain).deleteComment("compatibility", "test", ISSUE, COMMENT, ACTOR);
        }
        verifyNoMoreInteractions(domain);
    }

    @Test
    void classicReadDoesNotRequireTenantContext() {
        when(domain.listComments("compatibility", "test", ISSUE, ACTOR, null, null))
                .thenReturn(Mono.just(new PageResult<>(List.of(), 0)));
        when(mapper.toListCommentsResponse(any())).thenReturn(ListIssueCommentsResponse.getDefaultInstance());
        var request = ListIssueCommentsRequest.newBuilder().setHeader(HEADER)
                .setBody(ListIssueCommentsRequestBody.newBuilder().setIssueId(ISSUE.toString())
                        .setActorUserId(ACTOR.toString())).build();
        StepVerifier.create(rpc.listIssueComments(Mono.just(request))).expectNextCount(1).verifyComplete();
        verify(domain).listComments("compatibility", "test", ISSUE, ACTOR, null, null);
    }

    private static void assertTenantRequired(Mono<?> result) {
        StepVerifier.create(result).expectErrorSatisfies(error -> {
            assertThat(error).isInstanceOf(StatusRuntimeException.class);
            assertThat(Status.fromThrowable(error).getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION);
            assertThat(GrpcErrorDetails.decode(((StatusRuntimeException) error).getTrailers()))
                    .containsEntry("code", "TENANT_REQUIRED");
        }).verify();
    }

    private Mono<?> invoke(Mutation mutation, String issueId) {
        return switch (mutation) {
            case ADD -> rpc.addIssueComment(Mono.just(AddIssueCommentRequest.newBuilder().setHeader(HEADER)
                    .setBody(AddIssueCommentRequestBody.newBuilder().setIssueId(issueId)
                            .setAuthorUserId(ACTOR.toString()).setBody("text")).build()));
            case UPDATE -> rpc.updateIssueComment(Mono.just(UpdateIssueCommentRequest.newBuilder().setHeader(HEADER)
                    .setBody(UpdateIssueCommentRequestBody.newBuilder().setIssueId(issueId)
                            .setCommentId(COMMENT.toString()).setActorUserId(ACTOR.toString()).setBody("text")).build()));
            case DELETE -> rpc.deleteIssueComment(Mono.just(DeleteIssueCommentRequest.newBuilder().setHeader(HEADER)
                    .setBody(DeleteIssueCommentRequestBody.newBuilder().setIssueId(issueId)
                            .setCommentId(COMMENT.toString()).setActorUserId(ACTOR.toString())).build()));
        };
    }
}
