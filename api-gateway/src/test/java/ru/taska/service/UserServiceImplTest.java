package ru.taska.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.argThat;

import com.google.protobuf.Timestamp;
import io.grpc.Status;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.Mockito;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;
import ru.taska.api.auth.profile.v1.AvatarResponse;
import ru.taska.api.auth.profile.v1.AvatarUploadAvailability;
import ru.taska.api.auth.profile.v1.GetUserProfileRequest;
import ru.taska.api.auth.profile.v1.GetUserProfileResponse;
import ru.taska.api.auth.profile.v1.ReactorProfileServiceGrpc;
import ru.taska.config.props.GrpcClientProperties;
import ru.taska.domain.ActionChannel;
import ru.taska.domain.GatewayContext;
import ru.taska.domain.GatewayTokenKind;
import ru.taska.domain.GatewayUserContext;
import ru.taska.domain.GatewayUserStatus;
import ru.taska.domain.GlobalRole;
import ru.taska.mapper.AuthMapper;
import ru.taska.mapper.UserProfileMapper;
import ru.taska.service.impl.UserServiceImpl;
import ru.taska.transport.grpc.GrpcUserProfileServiceClient;

class UserServiceImplTest {
    private final ReactorProfileServiceGrpc.ReactorProfileServiceStub stub = Mockito.mock(ReactorProfileServiceGrpc.ReactorProfileServiceStub.class);
  private final GatewayContext context =
      new GatewayContext(
          "request",
          "gateway",
          GatewayUserContext.builder()
              .userId(UUID.randomUUID().toString())
              .email("user@example.com")
              .displayName("User")
              .status(GatewayUserStatus.ACTIVE)
              .globalRole(GlobalRole.USER)
              .build());
    private final ru.taska.transport.grpc.GrpcNotificationSettingsClient notificationSettings = Mockito.mock(ru.taska.transport.grpc.GrpcNotificationSettingsClient.class);
    private UserServiceImpl service;

    @BeforeEach
    void setUp() {
        var properties = Mockito.mock(GrpcClientProperties.class);
        var authProperties = Mockito.mock(GrpcClientProperties.Service.class);
        Mockito.when(properties.authService()).thenReturn(authProperties);
        Mockito.when(authProperties.deadlineDuration()).thenReturn(Duration.ofSeconds(2));
        Mockito.when(stub.withDeadlineAfter(anyLong(), any(TimeUnit.class))).thenReturn(stub);
        service = new UserServiceImpl(new AuthMapper(), new GrpcUserProfileServiceClient(stub, new UserProfileMapper(), properties), new UserProfileMapper());
    }

    @Test
    void profileHasNoNotificationServiceDependency() {
        Mockito.when(stub.getUserProfile(any(GetUserProfileRequest.class)))
                .thenReturn(Mono.just(GetUserProfileResponse.getDefaultInstance()));
        StepVerifier.create(service.getMyInfo(context)).expectNextCount(1).verifyComplete();
        Mockito.verifyNoInteractions(notificationSettings);
    }

    @Test
    void currentUserProfile_includesAvatarAndSendsActorAndTrace() {
        var id = UUID.randomUUID().toString();
    var avatar =
        AvatarResponse.newBuilder()
            .setId(id)
            .setContentType("image/png")
            .setSizeBytes(100)
            .setCreatedAt(Timestamp.newBuilder().setSeconds(1000))
            .setDownloadUrl("https://storage/avatar")
            .build();
        Mockito.when(stub.getUserProfile(any(GetUserProfileRequest.class)))
                .thenReturn(Mono.just(GetUserProfileResponse.newBuilder().setAvatar(avatar).build()));
        StepVerifier.create(service.getMyInfo(context)).assertNext(result -> {
            assertThat(result.getId()).isEqualTo(context.userContext().userId());
            assertThat(result.getAvatar().getId()).isEqualTo(id);
            assertThat(result.getAvatar().getContentType()).isEqualTo("image/png");
            assertThat(result.getAvatar().getSizeBytes()).isEqualTo(100);
            assertThat(result.getAvatar().getCreatedAt().toInstant()).isEqualTo(Instant.ofEpochSecond(1000));
            assertThat(result.getAvatar().getDownloadUrl()).isEqualTo("https://storage/avatar");
            assertThat(result.getAvatarUnavailable()).isFalse();
        }).verifyComplete();
        Mockito.verify(stub).getUserProfile(argThat((GetUserProfileRequest request) ->
                request.getBody().getUserId().equals(context.userContext().userId())
                        && request.getHeader().getRequestId().equals("request")
                        && request.getHeader().getNodeId().equals("gateway")));
        Mockito.verify(stub).withDeadlineAfter(2000, TimeUnit.MILLISECONDS);
    }

    @Test
    void absentAvatar_keepsCoreUserData() {
        Mockito.when(stub.getUserProfile(any(GetUserProfileRequest.class)))
                .thenReturn(Mono.just(GetUserProfileResponse.getDefaultInstance()));
        assertCoreProfile(false);
    }

    @Test
    void avatarCapabilityKeepsExistingImageAndDoesNotAdvertisePatWrites() {
        var id = UUID.randomUUID().toString();
        var avatar = AvatarResponse.newBuilder().setId(id).setDownloadUrl("https://storage/avatar");
        var upload = AvatarUploadAvailability.newBuilder().setAllowed(true)
                .setMaxSizeBytes(2_000_000).addContentTypes("image/png");
        Mockito.when(stub.getUserProfile(any(GetUserProfileRequest.class)))
                .thenReturn(Mono.just(GetUserProfileResponse.newBuilder().setAvatar(avatar)
                        .setAvatarUpload(upload).build()));
        var actor = context.userContext();
        var pat = new GatewayContext("request", "gateway", GatewayUserContext.builder()
                .userId(actor.userId()).email(actor.email()).displayName(actor.displayName())
                .status(actor.status()).globalRole(actor.globalRole()).tokenKind(GatewayTokenKind.PAT).build());
        StepVerifier.create(service.getMyInfo(pat)).assertNext(result -> {
            assertThat(result.getAvatar().getId()).isEqualTo(id);
            assertThat(result.getAvatar().getDownloadUrl()).isEqualTo("https://storage/avatar");
            assertThat(result.getAvatarUpload().getAllowed()).isFalse();
            assertThat(result.getAvatarUpload().getMaxSizeBytes()).isEqualTo(2_000_000);
        }).verifyComplete();
    }

    @ParameterizedTest
    @EnumSource(value = Status.Code.class, names = {"UNAVAILABLE", "DEADLINE_EXCEEDED", "INTERNAL", "NOT_FOUND"})
    void profileFailure_keepsCoreUserData(Status.Code code) {
        Mockito.when(stub.getUserProfile(any(GetUserProfileRequest.class)))
                .thenReturn(Mono.error(Status.fromCode(code).asRuntimeException()));
        assertCoreProfile(true);
    }

    private void assertCoreProfile(boolean avatarUnavailable) {
        StepVerifier.create(service.getMyInfo(context)).assertNext(result -> {
            assertThat(result.getAvatar()).isNull();
            assertThat(result.getAvatarUnavailable()).isEqualTo(avatarUnavailable);
            assertThat(result.getId()).isEqualTo(context.userContext().userId());
            assertThat(result.getEmail()).isEqualTo("user@example.com");
            assertThat(result.getDisplayName()).isEqualTo("User");
        }).verifyComplete();
    }

  @Test
  void ownPasswordMarkerDistinguishesFalseFromUnavailable() {
    var profile = Mockito.mock(GrpcUserProfileServiceClient.class);
    Mockito.when(profile.getUserProfile(any())).thenReturn(Mono.empty());
    Mockito.when(profile.getMyPasswordState(any()))
        .thenReturn(Mono.just(false), Mono.error(Status.UNAVAILABLE.asRuntimeException()));
    var nativeContext =
        new GatewayContext(
            context.requestId(),
            context.nodeId(),
            context.userContext(),
            ActionChannel.UI,
            Mockito.mock(ru.taska.security.tenant.VerifiedTenantContext.class));
    var own = new UserServiceImpl(new AuthMapper(), profile, new UserProfileMapper());
    StepVerifier.create(own.getMyInfo(nativeContext))
        .assertNext(value -> assertThat(value.getPasswordSet()).isFalse())
        .verifyComplete();
    StepVerifier.create(own.getMyInfo(nativeContext))
        .assertNext(value -> assertThat(value.getPasswordSet()).isNull())
        .verifyComplete();
  }
}
