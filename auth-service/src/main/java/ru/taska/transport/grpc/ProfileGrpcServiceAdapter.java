package ru.taska.transport.grpc;

import com.google.protobuf.Empty;
import exception.GrpcExceptionHandler;
import lombok.RequiredArgsConstructor;
import org.springframework.grpc.server.service.GrpcService;
import reactor.core.publisher.Mono;
import ru.taska.api.auth.profile.v1.ConfirmAdminAvatarUploadRequest;
import ru.taska.api.auth.profile.v1.ConfirmAvatarUploadRequest;
import ru.taska.api.auth.profile.v1.ConfirmAvatarUploadResponse;
import ru.taska.api.auth.profile.v1.CreateAdminAvatarUploadUrlRequest;
import ru.taska.api.auth.profile.v1.CreateAvatarUploadUrlRequest;
import ru.taska.api.auth.profile.v1.CreateAvatarUploadUrlResponse;
import ru.taska.api.auth.profile.v1.DeleteMyAvatarRequest;
import ru.taska.api.auth.profile.v1.GetAvatarDownloadUrlRequest;
import ru.taska.api.auth.profile.v1.GetAvatarDownloadUrlResponse;
import ru.taska.api.auth.profile.v1.GetUserDetailsByIdsRequest;
import ru.taska.api.auth.profile.v1.GetUserDetailsByIdsResponse;
import ru.taska.api.auth.profile.v1.GetUserProfileRequest;
import ru.taska.api.auth.profile.v1.GetUserProfileResponse;
import ru.taska.api.auth.profile.v1.ReactorProfileServiceGrpc;
import ru.taska.avatar.AvatarLifecycle;
import ru.taska.mapper.ProfileMapper;
import validator.GrpcRequestValidators;

/**
 * Адаптер для проксирования ProfileGrpcService (для работы @TrackMetrics).
 */
@GrpcService
@RequiredArgsConstructor
public class ProfileGrpcServiceAdapter extends ReactorProfileServiceGrpc.ProfileServiceImplBase {

    private final ProfileGrpcService profileGrpcService;
    private final AvatarLifecycle avatarLifecycle;
    private final ProfileMapper profileMapper;

    @Override
    public Mono<CreateAvatarUploadUrlResponse> createAdminAvatarUploadUrl(Mono<CreateAdminAvatarUploadUrlRequest> request) {
        return request.flatMap(req -> GrpcRequestValidators.parseUuidOrInvalidArgument(req.getTargetAccountId(), "targetAccountId")
                        .flatMap(target -> avatarLifecycle.initiateAsAdmin(target, req.getContentType(), req.getSizeBytes())))
                .map(profileMapper::toCreateAvatarUploadUrlResponse)
                .transform(GrpcExceptionHandler.withErrorHandling("createAdminAvatarUploadUrl"));
    }

    @Override
    public Mono<Empty> confirmAdminAvatarUpload(Mono<ConfirmAdminAvatarUploadRequest> request) {
        return request.flatMap(req -> GrpcRequestValidators.parseUuidOrInvalidArgument(req.getTargetAccountId(), "targetAccountId")
                        .flatMap(target -> avatarLifecycle.confirmAsAdmin(target, req.getObjectKey(),
                                req.getFileName(), req.getContentType())))
                .thenReturn(Empty.getDefaultInstance())
                .transform(GrpcExceptionHandler.withErrorHandling("confirmAdminAvatarUpload"));
    }

    @Override
    public Mono<ru.taska.api.auth.profile.v1.UpdateMyProfileResponse> updateMyProfile(
            Mono<ru.taska.api.auth.profile.v1.UpdateMyProfileRequest> request) {
        return profileGrpcService.updateMyProfile(request).transform(GrpcExceptionHandler.withErrorHandling("updateMyProfile"));
    }

    @Override
    public Mono<ConfirmAvatarUploadResponse> confirmAvatarUpload(Mono<ConfirmAvatarUploadRequest> request) {
        return profileGrpcService.confirmAvatarUpload(request)
                .transform(GrpcExceptionHandler.withErrorHandling("confirmAvatarUpload"));
    }

    @Override
    public Mono<CreateAvatarUploadUrlResponse> createAvatarUploadUrl(Mono<CreateAvatarUploadUrlRequest> request) {
        return profileGrpcService.createAvatarUploadUrl(request)
                .transform(GrpcExceptionHandler.withErrorHandling("createAvatarUploadUrl"));
    }

    @Override
    public Mono<GetAvatarDownloadUrlResponse> getAvatarDownloadUrl(Mono<GetAvatarDownloadUrlRequest> request) {
        return profileGrpcService.getAvatarDownloadUrl(request)
                .transform(GrpcExceptionHandler.withErrorHandling("getAvatarDownloadUrl"));
    }

    @Override
    public Mono<Empty> deleteMyAvatar(Mono<DeleteMyAvatarRequest> request) {
        return profileGrpcService.deleteMyAvatar(request)
                .transform(GrpcExceptionHandler.withErrorHandling("deleteMyAvatar"));
    }

    @Override
    public Mono<GetUserProfileResponse> getUserProfile(Mono<GetUserProfileRequest> request) {
        return profileGrpcService.getUserProfile(request)
                .transform(GrpcExceptionHandler.withErrorHandling("getUserProfile"));
    }

    @Override
    public Mono<GetUserDetailsByIdsResponse> getUserDetailsByIds(Mono<GetUserDetailsByIdsRequest> request) {
        return profileGrpcService.getUserDetailsByIds(request)
                .transform(GrpcExceptionHandler.withErrorHandling("getUserDetailsByIds"));
    }
}
