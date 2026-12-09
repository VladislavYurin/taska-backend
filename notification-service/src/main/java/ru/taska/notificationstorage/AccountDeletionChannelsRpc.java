package ru.taska.notificationstorage;

import java.util.UUID;
import org.springframework.context.annotation.Profile;
import org.springframework.grpc.server.service.GrpcService;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.config.props.TelegramProperties;
import ru.taska.security.tenant.*;

@GrpcService
@Profile("tenant-storage")
public class AccountDeletionChannelsRpc
    extends ReactorAccountDeletionChannelsServiceGrpc.AccountDeletionChannelsServiceImplBase {
  private final NativeDeliveryStore store;
  private final TelegramProperties telegram;
  private final boolean emailReady;

  public AccountDeletionChannelsRpc(
      NativeDeliveryStore store,
      TelegramProperties telegram,
      @org.springframework.beans.factory.annotation.Value("${spring.mail.host:}") String host,
      @org.springframework.beans.factory.annotation.Value(
              "${notification.email.from:${spring.mail.username:}}")
          String from) {
    this.store = store;
    this.telegram = telegram;
    boolean valid = false;
    try {
      if (!host.isBlank() && !from.isBlank()) {
        new jakarta.mail.internet.InternetAddress(from, true).validate();
        valid = true;
      }
    } catch (jakarta.mail.internet.AddressException ignored) {
    }
    this.emailReady = valid;
  }

  public Mono<AccountDeletionChannels> read(Mono<AccountDeletionChannelsRequest> input) {
    return RpcContextBridge.inbound(
            input.flatMap(
                q ->
                    AccountSecurityAuthority.require(
                            "auth-service",
                            "getAccountDeletionChannels",
                            "account-security:channels")
                        .then(
                            Mono.defer(
                                () -> {
                                  UUID user = UUID.fromString(q.getUserId());
                                  if (!user.toString().equals(q.getUserId()))
                                    throw new IllegalArgumentException();
                                  return store
                                      .destination(user)
                                      .map(
                                          d -> {
                                            var b = AccountDeletionChannels.newBuilder();
                                            if (telegram.isEnabled()
                                                && d.ready()
                                                && d.chat() != null
                                                && d.bindingVersion() > 0
                                                && java.util.Objects.equals(
                                                    d.bot(), telegram.getBotUsername()))
                                              b.addChannels(
                                                  AccountDeletionChannel.newBuilder()
                                                      .setChannel("TELEGRAM")
                                                      .setBindingVersion(
                                                          Long.toString(d.bindingVersion())));
                                            return b.build();
                                          })
                                      .defaultIfEmpty(AccountDeletionChannels.getDefaultInstance())
                                      .map(
                                          r ->
                                              r.toBuilder()
                                                  .setEmailDeliveryReady(emailReady)
                                                  .setTelegramDeliveryReady(telegram.isEnabled())
                                                  .setValidUntil(
                                                      java.time.Instant.now()
                                                          .plusSeconds(5)
                                                          .toString())
                                                  .build());
                                }))))
        .onErrorMap(
            IllegalArgumentException.class,
            e ->
                new ru.taska.exception.DomainException(
                    ru.taska.exception.DomainStatus.INVALID_ARGUMENT, "VALIDATION_FAILED"))
        .onErrorMap(
            ru.taska.exception.DomainException.class,
            mapper.GrpcExceptionMapper::toStatusRuntimeException);
  }
}
