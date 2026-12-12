package ru.taska.transport.grpc;

import com.google.protobuf.Empty;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.grpc.server.service.GrpcService;
import reactor.core.publisher.Mono;
import ru.taska.annotation.TrackMetrics;
import ru.taska.api.auth.v1.LoginRequest;
import ru.taska.api.auth.v1.LoginResponse;
import ru.taska.api.auth.v1.SetPasswordByTokenRequest;
import ru.taska.api.auth.v1.RefreshRequest;
import ru.taska.api.auth.v1.RefreshResponse;
import ru.taska.api.auth.v1.ValidateAccessTokenRequest;
import ru.taska.api.auth.v1.ValidateAccessTokenResponse;
import ru.taska.service.AuthService;
import ru.taska.util.DataMaskingHelper;
import validator.GrpcRequestValidators;

@Slf4j
@GrpcService
@RequiredArgsConstructor
public class AuthGrpcService {

    private final AuthService authService;
    @org.springframework.beans.factory.annotation.Autowired(required=false)
    private ru.taska.security.oauth.AdminGrantAuthority adminGrants;
    @org.springframework.beans.factory.annotation.Autowired(required=false)
    private ru.taska.security.gateway.GatewayCredentialResolver gatewayCredentials;
    private final ru.taska.security.oauth.OAuthTokenService oauthTokens;

    public Mono<ru.taska.api.auth.v1.PreviewInvitationResponse> previewInvitation(
            Mono<ru.taska.api.auth.v1.PreviewInvitationRequest> request) {
        return request.flatMap(req -> Mono.when(
                        GrpcRequestValidators.requireNonBlankOrInvalidArgument(req.getHeader().getRequestId(), "header.requestId"),
                        GrpcRequestValidators.requireNonBlankOrInvalidArgument(req.getHeader().getNodeId(), "header.nodeId"))
                .then(Mono.defer(() -> authService.previewInvitation(req.getToken())))).map(preview ->
                ru.taska.api.auth.v1.PreviewInvitationResponse.newBuilder().setEmail(preview.email()).setDisplayName(preview.displayName())
                        .setKind(preview.kind()).setExpiresAt(com.google.protobuf.Timestamp.newBuilder()
                                .setSeconds(preview.expiresAt().getEpochSecond()).setNanos(preview.expiresAt().getNano())).build());
    }

    @TrackMetrics(counter = "auth-service_login_grpc_counter",
            timer = "auth-service_login_grpc_timer")
    public Mono<LoginResponse> login(Mono<LoginRequest> request) {
        return request
                .flatMap(req -> Mono.zip(
                        GrpcRequestValidators.requireNonBlankOrInvalidArgument(
                                req.getHeader().getRequestId(), "header.requestId"),
                        GrpcRequestValidators.requireNonBlankOrInvalidArgument(
                                req.getHeader().getNodeId(), "header.nodeId"),
                        GrpcRequestValidators.requireNonBlankOrInvalidArgument(
                                req.getBody().getEmail(), "body.email"),
                        GrpcRequestValidators.requireNonBlankOrInvalidArgument(
                                req.getBody().getPassword(), "body.password")
                ))
                .flatMap(t -> {
                    String requestId = t.getT1();
                    String nodeId = t.getT2();
                    String email = t.getT3();
                    String password = t.getT4();

                    log.info("[{}][{}] Login request for email: {}", requestId, nodeId, DataMaskingHelper.maskEmail(email));

                    return authService.login(email, password)
                            .doOnSuccess(response -> log.debug("[{}][{}] Login successful for email: {}",
                                    requestId, nodeId, DataMaskingHelper.maskEmail(email)))
                            .doOnError(error -> log.warn("[{}][{}] Login failed for email: {}; {}",
                                    requestId, nodeId, DataMaskingHelper.maskEmail(email), error.getMessage()));
                })
                .map(response -> LoginResponse.newBuilder()
                        .setAccessToken(response.getAccessToken())
                        .setRefreshToken(response.getRefreshToken())
                        .setExpiresIn(response.getExpiresIn())
                        .build());
    }

    @TrackMetrics(counter = "auth-service_refresh_grpc_counter",
            timer = "auth-service_refresh_grpc_timer")
    public Mono<RefreshResponse> refresh(Mono<RefreshRequest> request) {
        return request
                .flatMap(req -> Mono.zip(
                        GrpcRequestValidators.requireNonBlankOrInvalidArgument(
                                req.getHeader().getRequestId(), "header.requestId"),
                        GrpcRequestValidators.requireNonBlankOrInvalidArgument(
                                req.getHeader().getNodeId(), "header.nodeId"),
                        GrpcRequestValidators.requireNonBlankOrInvalidArgument(
                                req.getBody().getRefreshToken(), "body.refreshToken")
                ))
                .flatMap(t -> {
                    String requestId = t.getT1();
                    String nodeId = t.getT2();
                    String refreshToken = t.getT3();

                    log.info("[{}][{}] Refresh request", requestId, nodeId);

                    return authService.refresh(refreshToken)
                            .doOnSuccess(response -> log.debug("[{}][{}] Refresh successful", requestId, nodeId))
                            .doOnError(error -> log.warn("[{}][{}] Refresh failed: {}", requestId, nodeId, error.getMessage()));
                })
                .map(response -> RefreshResponse.newBuilder()
                        .setAccessToken(response.getAccessToken())
                        .setRefreshToken(response.getRefreshToken() != null ? response.getRefreshToken() : "")
                        .setExpiresIn(response.getExpiresIn())
                        .build());
    }

    @TrackMetrics(counter = "auth-service_setPassword-byToken_grpc_counter",
            timer = "auth-service_setPassword-byToken_grpc_timer")
    public Mono<Empty> setPasswordByToken(Mono<SetPasswordByTokenRequest> request) {
        return request.flatMap(req -> Mono.zip(
                        GrpcRequestValidators.requireNonBlankOrInvalidArgument(req.getHeader().getRequestId(), "header.requestId"),
                        GrpcRequestValidators.requireNonBlankOrInvalidArgument(req.getHeader().getNodeId(), "header.nodeId"),
                        GrpcRequestValidators.requireNonBlankOrInvalidArgument(req.getBody().getToken(), "body.token"),
                        GrpcRequestValidators.requireNonBlankOrInvalidArgument(req.getBody().getNewPassword(), "body.newPassword"))
                .flatMap(values -> req.getBody().hasDisplayName()
                        ? authService.setPasswordByToken(values.getT1(), values.getT3(), values.getT4(), req.getBody().getDisplayName())
                        : authService.setPasswordByToken(values.getT1(), values.getT3(), values.getT4())))
                .thenReturn(Empty.getDefaultInstance());
    }

    @TrackMetrics(counter = "auth-service_validate-accessToken_grpc_counter", timer = "auth-service_validate-accessToken_grpc_timer")
    public Mono<ValidateAccessTokenResponse> validateAccessToken(Mono<ValidateAccessTokenRequest> request) {
        // Capture the verified transport identity before Reactor can change threads.
        String peer = ru.taska.security.tenant.ManagedRpcPeerInterceptor.PEER.get();
        return request.flatMap(req -> {
            var body = req.getBody();
            String token = body.getAccessToken();
            return Mono.zip(
                    GrpcRequestValidators.requireNonBlankOrInvalidArgument(req.getHeader().getRequestId(), "header.requestId"),
                    GrpcRequestValidators.requireNonBlankOrInvalidArgument(req.getHeader().getNodeId(), "header.nodeId"),
                    GrpcRequestValidators.requireNonBlankOrInvalidArgument(token, "body.accessToken"))
                    .flatMap(ignored -> {
                        if (token.startsWith("tsk_oat_")) {
                            if (!body.getAllowOauthToken()) return Mono.error(ru.taska.security.oauth.OAuthIntrospectionClient.invalid());
                            return oauthTokens.validateOriginal(token);
                        }
                        if (ru.taska.security.oauth.OAuthTokenService.looksDelegated(token)) {
                            if (!body.getAllowDelegatedToken()) return Mono.error(ru.taska.security.oauth.OAuthIntrospectionClient.invalid());
                            return oauthTokens.validateDelegation(token);
                        }
                        if (token.startsWith("tsk_") && !body.getAllowPersonalToken())
                            return Mono.error(new ru.taska.exception.DomainException(ru.taska.exception.DomainStatus.UNAUTHENTICATED,
                                    "This client does not support personal access tokens"));
                        if (body.getMcpAdminPat() && body.getAllowPersonalToken()
                                && token.startsWith("tsk_pat_") && (adminGrants != null || gatewayCredentials != null)) {
                            if (!"mcp-server".equals(peer) || !peer.equals(req.getHeader().getNodeId())
                                    || adminGrants == null || gatewayCredentials == null)
                                return Mono.error(new ru.taska.exception.DomainException(
                                        ru.taska.exception.DomainStatus.UNAUTHENTICATED, "MCP peer required"));
                            return adminGrants.mcpPat(token)
                                    .switchIfEmpty(Mono.defer(() -> gatewayCredentials.mcpTenantPat(token)));
                        }
                        return authService.validateAccessToken(token);
                    });
        }).map(user -> ValidateAccessTokenResponse.newBuilder().setUserContext(user).build());
    }
}
