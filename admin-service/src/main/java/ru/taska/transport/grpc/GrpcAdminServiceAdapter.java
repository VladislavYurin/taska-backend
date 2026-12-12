package ru.taska.transport.grpc;

import exception.GrpcExceptionHandler;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.grpc.server.service.GrpcService;
import ru.taska.security.tenant.RpcContextBridge;
import reactor.core.publisher.Mono;
import ru.taska.api.admin.v1.GetCatalogRequest;
import ru.taska.api.admin.v1.GetCatalogResponse;
import ru.taska.api.admin.v1.GetProblematicOutboxEventsSummaryRequest;
import ru.taska.api.admin.v1.GetProblematicOutboxEventsSummaryResponse;
import ru.taska.api.admin.v1.GetTableRowByIdRequest;
import ru.taska.api.admin.v1.GetTableRowByIdResponse;
import ru.taska.api.admin.v1.ListAuditEntriesRequest;
import ru.taska.api.admin.v1.ListAuditEntriesResponse;
import ru.taska.api.admin.v1.ListTableRowsRequest;
import ru.taska.api.admin.v1.ListTableRowsResponse;
import ru.taska.api.admin.v1.ReactorAdminServiceGrpc;
import ru.taska.api.admin.v1.ResetCredentialLockoutRequest;
import ru.taska.api.admin.v1.BlockUserRequest;
import ru.taska.api.admin.v1.UnblockUserRequest;
import ru.taska.api.admin.v1.UserStatusResponse;
import ru.taska.api.admin.v1.RetryOutboxEventRequest;
import ru.taska.api.admin.v1.RetryOutboxEventResponse;

/**
 * gRPC-адаптер, который публикует {@link GrpcAdminReadonlyService} как protobuf endpoint.
 * и {@link GrpcAdminUserManagementService} как protobuf endpoint.
 */
@GrpcService
@RequiredArgsConstructor
public class GrpcAdminServiceAdapter extends ReactorAdminServiceGrpc.AdminServiceImplBase {

    @Value("${taska.rpc.context.enabled:false}")
    private boolean trustedEnabled;

    private <T> Mono<T> scoped(Mono<T> work) {
        return trustedEnabled ? RpcContextBridge.inbound(work) : work;
    }

    private final GrpcAdminReadonlyService grpcAdminReadonlyService;
    private final GrpcAdminUserManagementService grpcAdminUserManagementService;

    @Override
    public Mono<ru.taska.api.admin.v1.UpdateUserDisplayNameResponse> updateUserDisplayName(
            Mono<ru.taska.api.admin.v1.UpdateUserDisplayNameRequest> request) {
        return grpcAdminUserManagementService.updateUserDisplayName(request)
                .transform(GrpcExceptionHandler.withErrorHandling("updateUserDisplayName"));
    }

    @Override
    public Mono<GetCatalogResponse> getCatalog(Mono<GetCatalogRequest> request) {
        return scoped(grpcAdminReadonlyService.getCatalog(request))
                .transform(GrpcExceptionHandler.withErrorHandling("getCatalog"));
    }

    @Override
    public Mono<ListTableRowsResponse> listTableRows(Mono<ListTableRowsRequest> request) {
        return scoped(grpcAdminReadonlyService.listTableRows(request))
                .transform(GrpcExceptionHandler.withErrorHandling("listTableRows"));
    }

    @Override
    public Mono<GetTableRowByIdResponse> getTableRowById(Mono<GetTableRowByIdRequest> request) {
        return scoped(grpcAdminReadonlyService.getTableRowById(request))
                .transform(GrpcExceptionHandler.withErrorHandling("getTableRowById"));
    }

    /**
     * Публикует чтение журнала аудита (TAS-160) через gRPC.
     *
     * @param request запрос с фильтрами и пагинацией
     * @return страница записей аудита
     */
    @Override
    public Mono<ListAuditEntriesResponse> listAuditEntries(Mono<ListAuditEntriesRequest> request) {
        return scoped(grpcAdminReadonlyService.listAuditEntries(request))
                .transform(GrpcExceptionHandler.withErrorHandling("listAuditEntries"));
    }

    @Override
    public Mono<GetProblematicOutboxEventsSummaryResponse> getProblematicOutboxEventsSummary(Mono<GetProblematicOutboxEventsSummaryRequest> request) {
        return scoped(grpcAdminReadonlyService.getProblematicOutboxEventsSummary(request))
                .transform(GrpcExceptionHandler.withErrorHandling("getProblematicOutboxEventsSummary"));
    }

    /**
     * Публикует административную операцию retry outbox-события через gRPC.
     *
     * @param request запрос на ручной retry
     * @return результат retry
     */
    @Override
    public Mono<RetryOutboxEventResponse> retryOutboxEvent(Mono<RetryOutboxEventRequest> request) {
        return scoped(grpcAdminReadonlyService.retryOutboxEvent(request))
                .transform(GrpcExceptionHandler.withErrorHandling("retryOutboxEvent"));
    }

    @Override
    public Mono<UserStatusResponse> blockUser(Mono<BlockUserRequest> request) {
        return grpcAdminUserManagementService.blockUser(request)
                .transform(GrpcExceptionHandler.withErrorHandling("blockUser"));
    }

    @Override
    public Mono<UserStatusResponse> unblockUser(Mono<UnblockUserRequest> request) {
        return grpcAdminUserManagementService.unblockUser(request)
                .transform(GrpcExceptionHandler.withErrorHandling("unblockUser"));
    }

    @Override
    public Mono<UserStatusResponse> resetCredentialLockout(Mono<ResetCredentialLockoutRequest> request) {
        return grpcAdminUserManagementService.resetCredentialLockout(request)
                .transform(GrpcExceptionHandler.withErrorHandling("resetCredentialLockout"));
    }
}
