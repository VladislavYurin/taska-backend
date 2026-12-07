package ru.taska.transport.grpc;

import exception.GrpcExceptionHandler;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.springframework.grpc.server.service.GrpcService;
import reactor.core.publisher.Mono;
import ru.taska.api.notification.v1.*;
import ru.taska.service.NotificationSettingsService;
import ru.taska.service.TelegramUpdateService;
import validator.GrpcRequestValidators;

@GrpcService
@RequiredArgsConstructor
public class GrpcNotificationSettingsAdapter extends ReactorNotificationSettingsServiceGrpc.NotificationSettingsServiceImplBase {
    private final NotificationSettingsService settings;
    private final TelegramUpdateService updates;

  @org.springframework.beans.factory.annotation.Autowired(required = false)
  private ru.taska.notificationstorage.NativeNotificationSettings nativeSettings;

    @Override
    public Mono<NotificationPreferencesResponse> getPreferences(Mono<NotificationSettingsUserRequest> request) {
    if (nativeSettings != null)
      return request
          .flatMap(r -> user(r).flatMap(nativeSettings::get))
          .transform(safeErrors("getNotificationPreferences"));
        return request.flatMap(r -> user(r).flatMap(id -> settings.get(id,r.getEmail())))
                .map(this::map).transform(safeErrors("getNotificationPreferences"));
    }
    @Override
    public Mono<NotificationPreferencesResponse> updatePreferences(Mono<UpdateNotificationPreferencesRequest> request) {
    if (nativeSettings != null)
      return request
          .flatMap(
              r ->
                  user(r.getUser())
                      .flatMap(
                          id ->
                              nativeSettings.update(
                                  id,
                                  r.hasInAppEnabled() ? r.getInAppEnabled() : null,
                                  r.hasEmailEnabled() ? r.getEmailEnabled() : null,
                                  r.hasTelegramEnabled() ? r.getTelegramEnabled() : null)))
          .transform(safeErrors("updateNotificationPreferences"));
    return request
        .flatMap(
            r -> {
              if (r.hasInAppEnabled())
                return Mono.error(
                    new ru.taska.exception.DomainException(
                        ru.taska.exception.DomainStatus.INVALID_ARGUMENT,
                        "IN_APP_PREFERENCE_REQUIRES_NATIVE_STORAGE"));
              return user(r.getUser())
                  .flatMap(
                      id ->
                          settings.update(
                              id,
                              r.getUser().getEmail(),
                              r.hasEmailEnabled() ? r.getEmailEnabled() : null,
                              r.hasTelegramEnabled() ? r.getTelegramEnabled() : null));
            })
        .map(this::map)
        .transform(safeErrors("updateNotificationPreferences"));
    }
    @Override
    public Mono<TelegramLinkResponse> createTelegramLink(Mono<NotificationSettingsUserRequest> request) {
    if (nativeSettings != null)
      return request
          .flatMap(r -> user(r).flatMap(nativeSettings::link))
          .transform(safeErrors("createTelegramLink"));
        return request.flatMap(r -> user(r).flatMap(id -> settings.createLink(id,r.getEmail())))
                .map(link -> TelegramLinkResponse.newBuilder().setLinkId(link.linkId().toString()).setUrl(link.url())
                        .setExpiresAt(link.expiresAt().toString()).setPreferences(map(link.preferences())).build())
                .transform(safeErrors("createTelegramLink"));
    }
    @Override
    public Mono<NotificationPreferencesResponse> confirmTelegramLink(Mono<ConfirmTelegramLinkRequest> request) {
    if (nativeSettings != null)
      return request
          .flatMap(
              r ->
                  Mono.zip(
                          user(r.getUser()),
                          GrpcRequestValidators.parseUuidOrInvalidArgument(r.getLinkId(), "linkId"))
                      .flatMap(ids -> nativeSettings.confirm(ids.getT1(), ids.getT2())))
          .transform(safeErrors("confirmTelegramLink"));
    return request
        .flatMap(
            r ->
                Mono.zip(
                        user(r.getUser()),
                        GrpcRequestValidators.parseUuidOrInvalidArgument(r.getLinkId(), "linkId"))
                    .flatMap(
                        ids -> settings.confirm(ids.getT1(), r.getUser().getEmail(), ids.getT2())))
        .map(this::map)
        .transform(safeErrors("confirmTelegramLink"));
    }
    @Override
    public Mono<NotificationPreferencesResponse> disconnectTelegram(Mono<NotificationSettingsUserRequest> request) {
    if (nativeSettings != null)
      return request
          .flatMap(r -> user(r).flatMap(nativeSettings::disconnect))
          .transform(safeErrors("disconnectTelegram"));
        return request.flatMap(r -> user(r).flatMap(id -> settings.disconnect(id,r.getEmail())))
                .map(this::map).transform(safeErrors("disconnectTelegram"));
    }
    @Override
    public Mono<TelegramUpdateResponse> processTelegramUpdate(Mono<TelegramUpdateRequest> request) {
        return request.flatMap(r -> updates.process(r.getWebhookSecret(),r.getUpdateJson()))
                .thenReturn(TelegramUpdateResponse.getDefaultInstance())
                .transform(safeErrors("processTelegramUpdate"));
    }
    private Mono<UUID> user(NotificationSettingsUserRequest r) {
    return GrpcRequestValidators.requireNonBlankOrInvalidArgument(
            r.getHeader().getRequestId(), "header.requestId")
        .then(
            GrpcRequestValidators.requireNonBlankOrInvalidArgument(
                r.getHeader().getNodeId(), "header.nodeId"))
        .then(GrpcRequestValidators.parseUuidOrInvalidArgument(r.getUserId(), "userId"));
    }
    private <T> java.util.function.Function<Mono<T>,Mono<T>> safeErrors(String operation) {
    return mono ->
        ru.taska.security.tenant.RpcContextBridge.inboundIfPresent(mono)
            .onErrorMap(
                error -> {
                  if (error instanceof ru.taska.exception.DomainException
                      || error instanceof io.grpc.StatusRuntimeException) return error;
                  boolean database =
                      error instanceof org.springframework.dao.DataAccessException
                          || error instanceof org.springframework.transaction.TransactionException
                          || error instanceof io.r2dbc.spi.R2dbcException;
                  // PostgreSQL constraint diagnostics may include private chat IDs/hashes. Strip
                  // details before shared logging.
                  return new ru.taska.exception.DomainException(
                      database
                          ? ru.taska.exception.DomainStatus.UNAVAILABLE
                          : ru.taska.exception.DomainStatus.INTERNAL,
                      database
                          ? "Notification settings storage is temporarily unavailable"
                          : "Notification settings operation failed");
                })
            .transform(GrpcExceptionHandler.withErrorHandling(operation));
    }
    private NotificationPreferencesResponse map(NotificationSettingsService.Preferences p) {
        var b = NotificationPreferencesResponse.newBuilder().setEmailEnabled(p.emailEnabled()).setTelegramEnabled(p.telegramEnabled())
                .setEmail(p.email()).setTelegramAvailable(p.telegramAvailable()).setTelegramStatus(p.telegramStatus());
        if(p.telegramUsername()!=null) b.setTelegramUsername(p.telegramUsername());
        if(p.telegramName()!=null) b.setTelegramName(p.telegramName());
        if(p.telegramLinkId()!=null) b.setTelegramLinkId(p.telegramLinkId().toString());
        if(p.telegramLinkExpiresAt()!=null) b.setTelegramLinkExpiresAt(p.telegramLinkExpiresAt().toString());
        if(p.telegramError()!=null) b.setTelegramError(p.telegramError());
        return b.build();
    }
}
