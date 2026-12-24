package ru.taska.notificationstorage;

import ru.taska.brand.ProductBrand;

import ru.taska.jobs.TenantWorkMetrics;
import ru.taska.jobs.TenantWorkMetrics.Lane;
import ru.taska.jobs.TenantWorkMetrics.Failure;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.net.URI;
import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import mapper.GrpcErrorDetails;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.CredentialKind;
import ru.taska.api.b2b.v1.PreparedPrivateDelivery;
import ru.taska.api.b2b.v1.PrivateDeliveryPurpose;
import ru.taska.capability.CapabilityFacts.Flag;
import ru.taska.config.props.TelegramProperties;
import ru.taska.service.DeliveryFailure;
import ru.taska.service.NativeEmail;
import ru.taska.service.NativeEmail.Notice;
import ru.taska.service.EmailMessageFactory.Registration;
import ru.taska.security.tenant.InvitationTokenAddress;
import ru.taska.security.tenant.RpcContextBridge;
import ru.taska.security.tenant.VerifiedTenantContext;

/** Current authority before every attempt. External sends are outside all database transactions. */
@Service
@Profile("tenant-storage")
public class NativeDeliveryWorker {
  private final NativeDeliveryStore store;
  private final NativeNotificationStore inbox;
  private final NativeNotificationPolicy policy;
  private final NativeDeliveryTransport transport;
  private final NativePrivateDeliverySource privateSource;
  private final TelegramProperties telegram;
  private final URI invitationJoinUrl;
  private final ProductBrand brand;

  public NativeDeliveryWorker(
      NativeDeliveryStore store,
      NativeNotificationStore inbox,
      NativeNotificationPolicy policy,
      NativeDeliveryTransport transport,
      NativePrivateDeliverySource privateSource,
      TelegramProperties telegram,
      String invitationJoinUrl) {
    this(store, inbox, policy, transport, privateSource, telegram, invitationJoinUrl, new ProductBrand(null));
  }

  @org.springframework.beans.factory.annotation.Autowired
  public NativeDeliveryWorker(
      NativeDeliveryStore store, NativeNotificationStore inbox, NativeNotificationPolicy policy,
      NativeDeliveryTransport transport, NativePrivateDeliverySource privateSource,
      TelegramProperties telegram,
      @Value("${notification.native-delivery.invitation-join-url:}") String invitationJoinUrl,
      ProductBrand brand) {
    this.brand = brand;
    this.store = store;
    this.inbox = inbox;
    this.policy = policy;
    this.transport = transport;
    this.privateSource = privateSource;
    this.telegram = telegram;
    this.invitationJoinUrl = joinUrl(invitationJoinUrl);
  }

  Mono<Integer> run(ru.taska.jobs.TenantWorkScheduler.Lease lease) {
    return run(true)
        .flatMap(n -> store.nextWake(lease).thenReturn(n))
        .contextWrite(context -> context.put(ru.taska.jobs.TenantWorkScheduler.Lease.class, lease));
  }

  public Mono<Integer> run(boolean tenant) {
    return authority(
            tenant,
            "notification-service",
            tenant ? "runTenantNotificationDelivery" : "runAccountNotificationDelivery",
            "NOTIFICATION_DELIVERY",
            Set.of("notifications:deliver"))
        .flatMap(
            scope ->
                Flux.fromIterable(
                        tenant
                            ? List.of(
                                NativeDeliveryStore.Queue.TENANT,
                                NativeDeliveryStore.Queue.INVITATION)
                            : List.of(
                                NativeDeliveryStore.Queue.ACCOUNT,
                                NativeDeliveryStore.Queue.PRIVATE_ACCOUNT))
                    .concatMap(
                        q ->
                            store
                                .claim(q, scope.tenant())
                                .flatMap(
                                    jobs ->
                                        Flux.fromIterable(jobs)
                                            .concatMap(
                                                j ->
                                                    authority(
                                                            tenant,
                                                            "notification-service",
                                                            tenant
                                                                ? "runTenantNotificationDelivery"
                                                                : "runAccountNotificationDelivery",
                                                            "NOTIFICATION_DELIVERY",
                                                            Set.of("notifications:deliver"))
                                                        .then(attempt(j)))
                                            .then(Mono.just(jobs.size()))))
                    .reduce(0, Integer::sum));
  }

  // Package-visible for real PostgreSQL/fake transport tests under an explicitly minted test
  // context.
  Mono<Void> attempt(NativeDeliveryStore.Job j) {
    return Mono.defer(
        () -> {
          if (j.expires() != null && !Instant.now().isBefore(j.expires()))
            return cancel(j, "EXPIRED");
          return message(j)
              .flatMap(m -> nameProjectMail(j, m))
              .flatMap(
                  m -> {
                    if (!Instant.now().isBefore(m.until()))
                      return Mono.error(NativeNotificationPolicy.unavailable());
                    return store
                        .accept(j, m.until())
                        .flatMap(
                            accepted -> {
                              if (!accepted) return Mono.empty();
                              Mono<Boolean> slot =
                                  j.channel().equals("TELEGRAM")
                                      ? store.telegramSlot()
                                      : Mono.just(true);
                              return slot.flatMap(
                                  ready -> {
                                    if (!ready) return store.postponeTelegram(j);
                                    return store
                                        .beginSend(j)
                                        .flatMap(
                                            started -> {
                                              if (!started) return Mono.empty();
                                              if (!Instant.now().isBefore(m.until()))
                                                return store.finish(j, "RETRY", "TEMPORARY").then();
                                              return Mono.defer(() -> transport.send(m))
                                                  .timeout(java.time.Duration.ofSeconds(18))
                                                  .then(store.finish(j, "DELIVERED", null))
                                                  .then()
                                                  .onErrorResume(
                                                      error -> {
                                                        if (j.tenant() != null
                                                            && "EMAIL".equals(j.channel())
                                                            && !(error
                                                                instanceof DeliveryFailure)) {
                                                          // Keep sending_at for reconciliation;
                                                          // never blindly retry an unknown SMTP
                                                          // result.
                                                          TenantWorkMetrics.current().failed(
                                                              Lane.EMAIL, Failure.AMBIGUOUS, j.tenant(), j.id());
                                                          return Mono.empty();
                                                        }
                                                        return Mono.error(error);
                                                      });
                                            });
                                  });
                            });
                  })
              .onErrorResume(Suppressed.class, e -> cancel(j, e.code))
              .onErrorResume(
                  DeliveryFailure.class,
                  e -> {
                    Mono<Void> throttle =
                        j.channel().equals("TELEGRAM")
                            ? store.telegramBackoff(e.retryAfter())
                            : Mono.empty();
                    return throttle
                        .then(
                            store.finish(
                                j,
                                e.permanent() ? "FAILED" : "RETRY",
                                e.permanent() ? "PERMANENT" : "TEMPORARY"))
                        .then();
                  })
              .onErrorResume(e -> store.finish(j, "RETRY", "TEMPORARY").then());
        });
  }

  private Mono<NativeDeliveryTransport.Message> nameProjectMail(
      NativeDeliveryStore.Job job, NativeDeliveryTransport.Message message) {
    if (job.queue() != NativeDeliveryStore.Queue.TENANT
        || !"ORDINARY".equals(job.purpose()) || message.letter() == null) {
      return Mono.just(message);
    }
    return policy.projectMailCompany(job.tenant(), job.user())
        .switchIfEmpty(Mono.error(suppressed("ACCESS_REVOKED")))
        .map(name -> NativeDeliveryTransport.Message.email(
            message.delivery(), message.tenant(), message.email(), message.until(),
            message.letter().withCompany(name)));
  }

  private Mono<Void> cancel(NativeDeliveryStore.Job j, String code) {
    return store.finish(j, "CANCELLED", code).then();
  }

  private Mono<NativeDeliveryTransport.Message> message(NativeDeliveryStore.Job j) {
    Instant until = Instant.now().plusSeconds(5);
    if (j.queue().privateSource) return privateMessage(j, until);
    if (j.purpose().equals("TELEGRAM_CONTROL")) {
      if (!telegram.isEnabled()
          || !Objects.equals(j.bot(), telegram.getBotUsername())
          || j.replyChat() == null) return Mono.error(suppressed("DESTINATION_CHANGED"));
      return Mono.just(
          new NativeDeliveryTransport.Message(
              j.id(),
              null,
              "TELEGRAM",
              null,
              j.replyChat(),
              brand.name(),
              Objects.toString(j.replyText(), ""),
              until));
    }
    Mono<String> company =
        j.queue() == NativeDeliveryStore.Queue.ACCOUNT
            ? Mono.just("")
            : j.purpose().equals("MANDATORY")
                ? policy.ownerCompany(j.tenant(), j.user())
                : policy
                    .recipients(j.tenant(), j.project(), List.of(j.user()))
                    .filter(users -> users.contains(j.user()))
                    .map(users -> "");
    return company
        .switchIfEmpty(Mono.error(suppressed("ACCESS_REVOKED")))
        .flatMap(name -> policy
              .contact(j.user())
              .flatMap(
                  c -> {
                    if (!c.getFound()
                        || j.queue() != NativeDeliveryStore.Queue.ACCOUNT && !c.getActive())
                      return Mono.error(suppressed("ACCESS_REVOKED"));
                    if (!NativeNotificationPolicy.positive(c.getContactVersion())
                        || Long.parseLong(c.getContactVersion()) != j.contactVersion())
                      return Mono.error(suppressed("DESTINATION_CHANGED"));
                    return inbox
                        .ensureContact(c)
                        .then(store.destination(j.user()))
                        .switchIfEmpty(Mono.error(NativeNotificationPolicy.unavailable()))
                        .flatMap(
                            d -> {
                              if (j.channel().equals("TELEGRAM")
                                  && (!telegram.isEnabled()
                                      || !d.ready()
                                      || d.chat() == null
                                      || !Objects.equals(j.bindingVersion(), d.bindingVersion())
                                      || !Objects.equals(d.bot(), telegram.getBotUsername())))
                                return Mono.error(suppressed("DESTINATION_CHANGED"));
                              if (j.queue() == NativeDeliveryStore.Queue.TENANT
                                  && "ORDINARY".equals(j.purpose())) {
                                return ordinaryEnabled(j).thenReturn(projectActivity(j, c.getEmail(), d.chat(), until));
                              }
                              return ordinaryEnabled(j)
                                  .thenReturn(
                                      "EMAIL".equals(j.channel())
                                          ? NativeDeliveryTransport.Message.email(j.id(), j.tenant(), c.getEmail(),
                                              until, notice(j).content(name))
                                          : new NativeDeliveryTransport.Message(
                                          j.id(),
                                          j.tenant(),
                                          j.channel(),
                                          c.getEmail(),
                                          d.chat(),
                                          j.purpose().equals("MANDATORY")
                                              ? brand.text("%s billing notification")
                                              : j.queue() == NativeDeliveryStore.Queue.ACCOUNT
                                                  ? brand.text("%s account security")
                                                  : brand.text("New %s notification"),
                                          j.tenant() == null
                                              ? "USER_PASSWORD_CHANGED".equals(j.notificationType())
                                                  ? brand.text("Your %s password was changed. If you did not make this change, recover your account and review your security settings.")
                                                  : brand.text("Open your %s account security settings to review the changes.")
                                              : brand.text("Open your notifications in %s. Company: ") + j.tenant() + ".",
                                          until));
                            });
                  }));
  }

  private static NativeDeliveryTransport.Message projectActivity(
      NativeDeliveryStore.Job job, String email, Long chat, Instant until) {
    String activity = switch (Objects.toString(job.notificationType(), "")) {
      case "ISSUE_ASSIGNED" -> "An issue assignment changed.";
      case "ISSUE_TRANSITIONED" -> "An issue status changed.";
      case "ISSUE_COMMENT_CREATED" -> "An issue received a new comment.";
      case "MEMBER_ADDED" -> "You were added to a project.";
      default -> "You have new activity.";
    };
    if ("EMAIL".equals(job.channel())) {
      return NativeDeliveryTransport.Message.email(
          job.id(), job.tenant(), email, until, ru.taska.service.NativeEmail.activity(activity));
    }
    return new NativeDeliveryTransport.Message(job.id(), job.tenant(), job.channel(), null, chat,
        "New notification", activity + " Open your notifications for details.", until);
  }

  private Mono<Void> ordinaryEnabled(NativeDeliveryStore.Job j) {
    if (j.accepted() || !j.purpose().equals("ORDINARY")) return Mono.empty();
    return policy
        .flags()
        .flatMap(
            flags ->
                store
                    .preferences(j)
                    .flatMap(
                        p -> {
                          boolean on =
                              j.channel().equals("EMAIL")
                                  ? Boolean.TRUE.equals(flags.flags().get(Flag.EMAIL)) && p.email()
                                  : Boolean.TRUE.equals(flags.flags().get(Flag.TELEGRAM))
                                      && p.telegram();
                          if (!Instant.now().isBefore(flags.validUntil()))
                            return Mono.error(NativeNotificationPolicy.unavailable());
                          return on ? Mono.empty() : Mono.error(suppressed("CHANNEL_DISABLED"));
                        }));
  }

  private Mono<NativeDeliveryTransport.Message> privateMessage(
      NativeDeliveryStore.Job j, Instant until) {
    if ("TENANT_INVITATION".equals(j.purpose()) && invitationJoinUrl == null) {
      return Mono.error(NativeNotificationPolicy.unavailable());
    }
    return privateSource
        .prepare(j)
        .onErrorMap(
            error -> j.purpose().equals("TENANT_INVITATION")
                && error instanceof StatusRuntimeException status
                && status.getStatus().getCode() == Status.Code.FAILED_PRECONDITION
                && "INVITATION_KEY_MISMATCH".equals(GrpcErrorDetails.decode(status.getTrailers()).get("code")),
            error -> new DeliveryFailure("INVITATION_KEY_MISMATCH", true, false, 0))
        .switchIfEmpty(Mono.error(NativeNotificationPolicy.unavailable()))
        .flatMap(
            p -> {
              if (!p.getDeliveryId().equals(j.id().toString())
                  || !p.getEventId().equals(j.event().toString())
                  || !p.getIdentityId().equals(j.identity().toString())
                  || !p.getSecretRef().equals(j.secretRef().toString())
                  || !p.getPurpose().name().equals(j.purpose())
                  || !Objects.equals(
                      p.hasTenantId() ? p.getTenantId() : null,
                      j.tenant() == null ? null : j.tenant().toString()))
                return Mono.error(NativeNotificationPolicy.unavailable());
              if (!p.getActive()) return Mono.error(suppressed("SOURCE_REVOKED"));
              Instant expiry = Instant.parse(p.getExpiresAt()),
                  lease = Instant.parse(p.getValidUntil());
              Instant deadline = Collections.min(List.of(until, expiry, j.expires(), lease));
              if (!Instant.now().isBefore(expiry) || !Instant.now().isBefore(j.expires()))
                return Mono.error(suppressed("EXPIRED"));
              String channel = p.getChannel().isEmpty() ? "EMAIL" : p.getChannel();
              boolean telegramPrivate = channel.equals("TELEGRAM");
              if (!channel.equals(j.channel())
                  || telegramPrivate && p.getPurpose() != PrivateDeliveryPurpose.DELETE_ACCOUNT && p.getPurpose()!=PrivateDeliveryPurpose.DELETE_TENANT
                  || !Instant.now().isBefore(deadline)
                  || lease.isAfter(Instant.now().plusSeconds(5))
                  || !telegramPrivate && p.getEmail().isBlank()
                  || p.getEmail().length() > 320
                  || p.getEmail().contains("\r")
                  || p.getEmail().contains("\n")
                  || (p.getSecret().isBlank()
                      && p.getPurpose() != PrivateDeliveryPurpose.ACCOUNT_CONFIRMATION
                      && p.getPurpose() != PrivateDeliveryPurpose.EMAIL_CHANGE_SECURITY)
                  || (p.getPurpose() == PrivateDeliveryPurpose.EMAIL_CHANGE_SECURITY
                      && (!p.getSecret().isEmpty() || !p.getActionUrl().isEmpty()))
                  || p.getSecret().length() > 4096)
                return Mono.error(NativeNotificationPolicy.unavailable());
              if (p.getPurpose() == PrivateDeliveryPurpose.ACCOUNT_CONFIRMATION)
                return Mono.just(registration(j, p, expiry, deadline));
              if (telegramPrivate) {
                String title = p.getPurpose() == PrivateDeliveryPurpose.DELETE_TENANT
                    ? brand.text("Confirm company deletion in %s") : brand.text("Confirm account deletion in %s");
                UUID user;
                try {
                  user = UUID.fromString(p.getUserId());
                  if (!user.toString().equals(p.getUserId())
                      || !p.getBindingVersion().matches("[1-9][0-9]*")
                      || !p.getEmail().isEmpty()) throw new IllegalArgumentException();
                } catch (RuntimeException e) {
                  return Mono.error(NativeNotificationPolicy.unavailable());
                }
                return store
                    .destination(user)
                    .switchIfEmpty(Mono.error(suppressed("DESTINATION_CHANGED")))
                    .flatMap(
                        d -> {
                          if (!telegram.isEnabled()
                              || !d.ready()
                              || d.chat() == null
                              || !Long.toString(d.bindingVersion()).equals(p.getBindingVersion())
                              || !Objects.equals(d.bot(), telegram.getBotUsername()))
                            return Mono.error(suppressed("DESTINATION_CHANGED"));
                          return Mono.just(
                              new NativeDeliveryTransport.Message(
                                  j.id(),
                                  null,
                                  "TELEGRAM",
                                  null,
                                  d.chat(),
                                  title,
                                  (p.getPurpose()==PrivateDeliveryPurpose.DELETE_TENANT ? "Company deletion confirmation code: " : "Account deletion confirmation code: ")
                                      + p.getSecret()
                                      + "\nExpires: "
                                      + expiry,
                                  deadline));
                        });
              }
              return Mono.just(NativeDeliveryTransport.Message.email(
                  j.id(), j.tenant(), p.getEmail(), deadline, privateEmail(p, expiry)));
            });
  }

  static Notice notice(NativeDeliveryStore.Job job) {
    if ("MANDATORY".equals(job.purpose())) return Notice.BILLING;
    if (job.queue() != NativeDeliveryStore.Queue.ACCOUNT) return Notice.ACTIVITY;
    return "USER_PASSWORD_CHANGED".equals(job.notificationType()) ? Notice.PASSWORD_CHANGED : Notice.SECURITY;
  }

  private NativeDeliveryTransport.Message registration(
      NativeDeliveryStore.Job job, PreparedPrivateDelivery p, Instant expiry, Instant deadline) {
    // Use the verified UI origin. A root query is captured by Taska before hash routing.
    if (invitationJoinUrl == null || job.tenant() != null || !"EMAIL".equals(job.channel())
        || !p.getActionUrl().isEmpty() || !expiry.equals(job.expires()))
      throw NativeNotificationPolicy.unavailable();
    Registration kind = switch (p.getConfirmationKind()) {
      case SIGNUP -> Registration.SIGNUP;
      case INVITATION -> Registration.INVITATION;
      case EXISTING_ACCOUNT -> Registration.EXISTING_ACCOUNT;
      default -> throw NativeNotificationPolicy.unavailable();
    };
    String root = invitationJoinUrl.resolve("/").toString();
    String link;
    if (kind == Registration.EXISTING_ACCOUNT) {
      if (!p.getSecret().isEmpty()) throw NativeNotificationPolicy.unavailable();
      link = root + "#/login";
    } else {
      if (!p.getSecret().matches("[A-Za-z0-9_-]{43}")) throw NativeNotificationPolicy.unavailable();
      link = root + "?token=" + p.getSecret();
    }
    return NativeDeliveryTransport.Message.registration(
        job.id(), p.getEmail(), deadline, new NativeDeliveryTransport.RegistrationMail(kind, link, expiry));
  }

  private NativeEmail privateEmail(PreparedPrivateDelivery delivery, Instant expiry) {
    if (!delivery.getActionUrl().isBlank())
      return NativeEmail.recovery(recoveryUrl(delivery), expiry);
    if (delivery.getPurpose() == PrivateDeliveryPurpose.EMAIL_CHANGE_SECURITY)
      return Notice.EMAIL_CHANGED.content();
    if (delivery.getPurpose() == PrivateDeliveryPurpose.TENANT_INVITATION) {
      try {
        InvitationTokenAddress.parse(delivery.getSecret());
      } catch (IllegalArgumentException error) {
        throw NativeNotificationPolicy.unavailable();
      }
      return NativeEmail.invitation(delivery.getTenantName(),
          invitationJoinUrl + "?token=" + delivery.getSecret(), expiry);
    }
    return NativeEmail.confirmation(delivery.getPurpose(), delivery.getSecret(), expiry,
        delivery.getTenantName());
  }

  private static URI joinUrl(String configured) {
    if (configured.isBlank()) return null;
    try {
      URI uri = URI.create(configured);
      if ("https".equals(uri.getScheme()) && uri.getHost() != null
          && "/join".equals(uri.getRawPath()) && uri.getRawUserInfo() == null
          && uri.getRawQuery() == null && uri.getRawFragment() == null) return uri;
    } catch (IllegalArgumentException error) {
      throw new IllegalArgumentException("Некорректный адрес принятия приглашения");
    }
    throw new IllegalArgumentException("Некорректный адрес принятия приглашения");
  }

  private static String recoveryUrl(PreparedPrivateDelivery p) {
    try {
      var uri = java.net.URI.create(p.getActionUrl());
      if (p.getPurpose() != PrivateDeliveryPurpose.ACCOUNT_RECOVERY
          || !"https".equals(uri.getScheme())
          || uri.getHost() == null
          || uri.getRawUserInfo() != null
          || uri.getRawFragment() != null
          || p.getActionUrl().length() > 4096
          || !Objects.equals(uri.getRawQuery(), "token=" + p.getSecret()))
        throw new IllegalArgumentException();
      return p.getActionUrl();
    } catch (RuntimeException error) {
      throw NativeNotificationPolicy.unavailable();
    }
  }

  static record Scope(UUID tenant, Instant until) {}

  static Mono<Scope> authority(
      boolean tenant, String issuer, String action, String purpose, Set<String> scopes) {
    return VerifiedTenantContext.current()
        .onErrorMap(e -> NativeDeliveryStore.denied())
        .map(
            c -> {
              var claims = RpcContextBridge.details(c).getContext();
              if (c.actorId() != null
                  || tenant != (c.tenantId() != null)
                  || !c.action().equals(action)
                  || !c.scopes().equals(scopes)
                  || claims.getCredentialKind() != CredentialKind.CREDENTIAL_KIND_SERVICE
                  || !claims.getIssuerService().equals(issuer)
                  || !claims.getServiceIdentity().equals(issuer)
                  || !claims.getServicePurpose().equals(purpose))
                throw NativeDeliveryStore.denied();
              Instant until = Instant.parse(claims.getExpiresAt());
              if (!Instant.now().isBefore(until)) throw NativeDeliveryStore.denied();
              return new Scope(tenant ? UUID.fromString(c.tenantId()) : null, until);
            });
  }

  private static final class Suppressed extends RuntimeException {
    final String code;

    Suppressed(String code) {
      super(code, null, false, false);
      this.code = code;
    }
  }

  private static Suppressed suppressed(String code) {
    return new Suppressed(code);
  }
}
