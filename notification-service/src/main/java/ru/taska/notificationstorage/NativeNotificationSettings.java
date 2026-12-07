package ru.taska.notificationstorage;

import java.util.UUID;
import java.util.function.Function;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;
import ru.taska.api.notification.v1.*;
import ru.taska.capability.CapabilityFacts.Flag;
import ru.taska.config.props.TelegramProperties;
import ru.taska.exception.*;
import ru.taska.service.NotificationSettingsService;

@Service
@Profile("tenant-storage")
public class NativeNotificationSettings {
  private final NativeNotificationStore store;
  private final NativeNotificationPolicy policy;
  private final NotificationSettingsService account;
  private final TelegramProperties telegram;

  public NativeNotificationSettings(
      NativeNotificationStore store,
      NativeNotificationPolicy policy,
      NotificationSettingsService account,
      TelegramProperties telegram) {
    this.store = store;
    this.policy = policy;
    this.account = account;
    this.telegram = telegram;
  }

  private Mono<String> contact(NativeNotificationPolicy.Principal p) {
    return policy
        .contact(p.user())
        .flatMap(
            c -> {
              if (!c.getFound() || !c.getActive())
                return Mono.error(
                    new DomainException(DomainStatus.UNAUTHENTICATED, "CURRENT_ACCOUNT_REQUIRED"));
              p.check();
              return store.ensureContact(c).thenReturn(c.getEmail());
            });
  }

  public Mono<NotificationPreferencesResponse> get(UUID user) {
    return policy
        .self(user, "read", true)
        .flatMap(
            p ->
                contact(p)
                    .flatMap(
                        email ->
                            account
                                .get(user, email)
                                .flatMap(
                                    global ->
                                        store
                                            .preferences(p.tenant(), user)
                                            .flatMap(pref -> response(p, global, pref)))))
        .onErrorMap(NativeNotificationErrors::safe);
  }

  public Mono<NotificationPreferencesResponse> update(
      UUID user, Boolean inApp, Boolean email, Boolean tg) {
    if (inApp == null && email == null && tg == null)
      return Mono.error(
          new DomainException(DomainStatus.INVALID_ARGUMENT, "EMPTY_PREFERENCES_UPDATE"));
    return policy
        .self(user, "write", true)
        .flatMap(
            p ->
                contact(p)
                    .flatMap(
                        address ->
                            account
                                .get(user, address)
                                .flatMap(
                                    global -> {
                                      if (Boolean.TRUE.equals(tg)
                                          && (!telegram.isEnabled()
                                              || !"CONNECTED".equals(global.telegramStatus())))
                                        return Mono.error(
                                            new DomainException(
                                                DomainStatus.ALREADY_EXISTS,
                                                "TELEGRAM_BINDING_REQUIRED"));
                                      p.check();
                                      return store
                                          .update(p, inApp, email, tg)
                                          .flatMap(pref -> response(p, global, pref));
                                    })))
        .onErrorMap(NativeNotificationErrors::safe);
  }

  public Mono<TelegramLinkResponse> link(UUID user) {
    return policy
        .self(user, "write", false)
        .flatMap(
            p ->
                contact(p)
                    .flatMap(email -> account.createLink(user, email))
                    .contextWrite(
                        context -> context.put(NativeNotificationPolicy.Principal.class, p)))
        .map(
            link ->
                TelegramLinkResponse.newBuilder()
                    .setLinkId(link.linkId().toString())
                    .setUrl(link.url())
                    .setExpiresAt(link.expiresAt().toString())
                    .setPreferences(globalResponse(link.preferences()))
                    .build())
        .onErrorMap(NativeNotificationErrors::safe);
  }

  public Mono<NotificationPreferencesResponse> confirm(UUID user, UUID link) {
    return globalCommand(user, email -> account.confirm(user, email, link));
  }

  public Mono<NotificationPreferencesResponse> disconnect(UUID user) {
    return globalCommand(user, email -> account.disconnect(user, email));
  }

  private Mono<NotificationPreferencesResponse> globalCommand(
      UUID user, Function<String, Mono<NotificationSettingsService.Preferences>> command) {
    return policy
        .self(user, "write", false)
        .flatMap(
            p ->
                contact(p)
                    .flatMap(command)
                    .contextWrite(
                        context -> context.put(NativeNotificationPolicy.Principal.class, p)))
        .map(NativeNotificationSettings::globalResponse)
        .onErrorMap(NativeNotificationErrors::safe);
  }

  private Mono<NotificationPreferencesResponse> response(
      NativeNotificationPolicy.Principal p,
      NotificationSettingsService.Preferences global,
      NativeNotificationStore.Preferences prefs) {
    return policy
        .flags()
        .map(
            flags -> {
              p.check();
              return base(global)
                  .setEmailEnabled(prefs.email())
                  .setTelegramEnabled(prefs.telegram())
                  .setInAppEnabled(prefs.inApp())
                  .setInAppAvailable(Boolean.TRUE.equals(flags.flags().get(Flag.INBOX)))
                  .setEmailAvailable(Boolean.TRUE.equals(flags.flags().get(Flag.EMAIL)))
                  .setTelegramNotificationsAvailable(
                      telegram.isEnabled() && Boolean.TRUE.equals(flags.flags().get(Flag.TELEGRAM)))
                  .setPolicyVersion(flags.snapshot().getVersion())
                  .build();
            });
  }

  private static NotificationPreferencesResponse globalResponse(
      NotificationSettingsService.Preferences global) {
    // A global binding command never selects a company or implicitly changes any ordinary opt-in.
    return base(global)
        .setEmailEnabled(false)
        .setTelegramEnabled(false)
        .setInAppEnabled(false)
        .build();
  }

  private static NotificationPreferencesResponse.Builder base(
      NotificationSettingsService.Preferences p) {
    var b =
        NotificationPreferencesResponse.newBuilder()
            .setEmail(p.email())
            .setTelegramAvailable(p.telegramAvailable())
            .setTelegramStatus(p.telegramStatus());
    if (p.telegramUsername() != null) b.setTelegramUsername(p.telegramUsername());
    if (p.telegramName() != null) b.setTelegramName(p.telegramName());
    if (p.telegramLinkId() != null) b.setTelegramLinkId(p.telegramLinkId().toString());
    if (p.telegramLinkExpiresAt() != null)
      b.setTelegramLinkExpiresAt(p.telegramLinkExpiresAt().toString());
    if (p.telegramError() != null) b.setTelegramError(p.telegramError());
    return b;
  }
}
