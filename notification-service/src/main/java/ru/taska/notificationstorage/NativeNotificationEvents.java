package ru.taska.notificationstorage;

import ru.taska.brand.ProductBrand;

import java.security.MessageDigest;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.CreateOwnerNoticeRequest;
import ru.taska.api.b2b.v1.CredentialKind;
import ru.taska.api.b2b.v1.NotificationAdmission;
import ru.taska.capability.CapabilityFacts.Flag;
import ru.taska.config.props.TelegramProperties;
import ru.taska.configuration.PlatformConfigurationSnapshotCache;
import ru.taska.domain.Notification;
import ru.taska.domain.NotificationType;
import ru.taska.event.EventScopeKind;
import ru.taska.event.EventType;
import ru.taska.event.TaskaEvent;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.security.tenant.RpcContextBridge;
import ru.taska.security.tenant.VerifiedTenantContext;
import ru.taska.service.NotificationEventHandler;
import ru.taska.service.NotificationFactory;
import ru.taska.transport.kafka.TaskaEventRegistry;
import tools.jackson.databind.ObjectMapper;

/**
 * Admission only. Dispatch, delivery retries and authenticated broker bridging belong to TAS-326.
 */
@Service
@Profile("tenant-storage")
public class NativeNotificationEvents implements NotificationEventHandler {
  private final NativeNotificationStore store;
  private final NativeNotificationPolicy policy;
  private final NotificationFactory factory;
  private final ObjectMapper json;
  private final TelegramProperties telegram;
  private final ProductBrand brand;

  public NativeNotificationEvents(
      NativeNotificationStore store,
      NativeNotificationPolicy policy,
      NotificationFactory factory,
      ObjectMapper json,
      TelegramProperties telegram) {
    this(store, policy, factory, json, telegram, new ProductBrand(null));
  }

  @org.springframework.beans.factory.annotation.Autowired
  public NativeNotificationEvents(NativeNotificationStore store, NativeNotificationPolicy policy,
      NotificationFactory factory, ObjectMapper json, TelegramProperties telegram, ProductBrand brand) {
    this.brand = brand;
    this.store = store;
    this.policy = policy;
    this.factory = factory;
    this.json = json;
    this.telegram = telegram;
  }

  @Override
  public Mono<Void> handle(TaskaEvent event) {
    // The native Kafka listener is disabled. A payload producer string cannot mint source
    // authority.
    return Mono.error(
        new DomainException(
            DomainStatus.PERMISSION_DENIED, "SIGNED_NOTIFICATION_INGRESS_REQUIRED"));
  }

  public Mono<NotificationAdmission> publish(String body, boolean tenant) {
    return Mono.defer(
            () -> {
              TaskaEvent event;
              try {
                if (body == null || body.length() > 1_048_576) throw new IllegalArgumentException();
                event = TaskaEventRegistry.validateSource(json.readValue(body, TaskaEvent.class));
                if (event.payload() == null
                    || (event.scopeKind() == EventScopeKind.TENANT) != tenant)
                  throw new IllegalArgumentException();
              } catch (RuntimeException error) {
                return Mono.error(invalid("INVALID_NOTIFICATION_EVENT"));
              }
              String hash = hash(event);
              return source(
                      event.producerService(),
                      event.tenantId(),
                      tenant ? "publishTenantNotificationEvent" : "publishAccountNotificationEvent")
                  .flatMap(
                      until -> tenant ? ordinary(event, hash, until) : account(event, hash, until));
            })
        .onErrorMap(NativeNotificationErrors::safe);
  }

  Mono<Instant> source(String producer, UUID tenant, String action) {
    return VerifiedTenantContext.current()
        .onErrorMap(IllegalStateException.class, e -> denied())
        .map(
            c -> {
              var claim = RpcContextBridge.details(c).getContext();
              if (c.actorId() != null
                  || !Objects.equals(c.tenantId(), tenant == null ? null : tenant.toString())
                  || !c.action().equals(action)
                  || !c.scopes().equals(Set.of("notifications:publish"))
                  || claim.getCredentialKind() != CredentialKind.CREDENTIAL_KIND_SERVICE
                  || !claim.getIssuerService().equals(producer)
                  || !claim.getServiceIdentity().equals(producer)
                  || !claim.getServicePurpose().equals("NOTIFICATION_INGEST")) throw denied();
              Instant expires = Instant.parse(claim.getExpiresAt()),
                  shortLease = Instant.now().plusSeconds(5);
              Instant until = expires.isBefore(shortLease) ? expires : shortLease;
              live(until);
              return until;
            });
  }

  private record Recipient(
      Notification notification, long contactVersion, NativeNotificationStore.Binding binding) {}

  private Mono<NotificationAdmission> ordinary(TaskaEvent event, String hash, Instant until) {
    return store
        .receipt(event.tenantId(), event.producerService(), event.id(), hash)
        .switchIfEmpty(
            Mono.defer(
                () ->
                    prepareRecipients(event)
                        .flatMap(
                            recipients ->
                                policy
                                    .flags()
                                    .flatMap(
                                        flags ->
                                            admitRecipients(
                                                event, hash, until, recipients, flags)))));
  }

  private Mono<List<Recipient>> prepareRecipients(TaskaEvent event) {
    List<Notification> candidates = factory.createTenant(event);
    if (candidates.size() > 1000
        || candidates.stream().anyMatch(n -> n.getProjectId() == null || n.getUserId() == null))
      return Mono.error(invalid("INVALID_NOTIFICATION_RECIPIENTS"));
    var projects = new TreeMap<UUID, List<Notification>>();
    candidates.forEach(
        n -> projects.computeIfAbsent(n.getProjectId(), x -> new ArrayList<>()).add(n));
    return Flux.fromIterable(projects.entrySet())
        .concatMap(
            entry ->
                policy
                    .recipients(
                        event.tenantId(),
                        entry.getKey(),
                        entry.getValue().stream().map(Notification::getUserId).toList())
                    .flatMapMany(
                        allowed ->
                            Flux.fromIterable(entry.getValue())
                                .filter(n -> allowed.contains(n.getUserId()))))
        .concatMap(n -> currentRecipient(n))
        .collectList();
  }

  private Mono<Recipient> currentRecipient(Notification notification) {
    return policy
        .contact(notification.getUserId())
        .filter(contact -> contact.getFound() && contact.getActive())
        .flatMap(
            contact ->
                store
                    .ensureContact(contact)
                    .then(store.binding(notification.getUserId(), telegram.getBotUsername()))
                    .map(
                        binding ->
                            new Recipient(
                                notification,
                                Long.parseLong(contact.getContactVersion()),
                                binding)));
  }

  private Mono<NotificationAdmission> admitRecipients(
      TaskaEvent event,
      String hash,
      Instant until,
      List<Recipient> recipients,
      PlatformConfigurationSnapshotCache.Lease flags) {
    Instant deadline = flags.validUntil().isBefore(until) ? flags.validUntil() : until;
    // Consistent lock order also covers events that name several recipients.
    recipients.sort(Comparator.comparing(recipient -> recipient.notification().getUserId()));
    return store.admit(
        event.tenantId(),
        event.producerService(),
        event.id(),
        hash,
        event.eventType(),
        deadline,
        db ->
            Flux.fromIterable(recipients)
                .concatMap(recipient -> admitRecipient(db, event, recipient, flags, deadline))
                .reduce(
                    new NativeNotificationStore.Counts(0, 0),
                    NativeNotificationStore.Counts::plus));
  }

  private Mono<NativeNotificationStore.Counts> admitRecipient(
      org.springframework.r2dbc.core.DatabaseClient db,
      TaskaEvent event,
      Recipient recipient,
      PlatformConfigurationSnapshotCache.Lease flags,
      Instant until) {
    return store
        .userLock(db, event.tenantId(), recipient.notification().getUserId())
        .then(
            Mono.defer(
                () -> {
                  live(until);
                  return store
                      .preferences(db, event.tenantId(), recipient.notification().getUserId())
                      .flatMap(
                          preferences -> {
                            var channels =
                                new NativeNotificationStore.Channels(
                                    enabled(flags, Flag.INBOX) && preferences.inApp(),
                                    enabled(flags, Flag.EMAIL) && preferences.email(),
                                    enabled(flags, Flag.TELEGRAM)
                                        && telegram.isEnabled()
                                        && preferences.telegram()
                                        && recipient.binding().ready(),
                                    flags.snapshot().getVersion(),
                                    recipient.contactVersion(),
                                    recipient.binding().version());
                            return store.insert(
                                db,
                                event.tenantId(),
                                event.producerService(),
                                event.id(),
                                recipient.notification(),
                                "ORDINARY",
                                channels);
                          });
                }));
  }

  public Mono<NotificationAdmission> owner(CreateOwnerNoticeRequest request) {
    return Mono.defer(
            () -> {
              UUID tenant = uuid(request.getTenantId()), event = uuid(request.getNoticeId());
              boolean automatic = request.getResolveCurrentOwner();
              if (automatic
                  && (!request.getOwnerUserId().isEmpty()
                      || request.getPurpose()!=CreateOwnerNoticeRequest.PurposeValue.PURPOSE_PLAN_TERMS
                           && request.getPurpose()!=CreateOwnerNoticeRequest.PurposeValue.PURPOSE_BANK_RENEWAL))
                throw invalid("INVALID_NOTICE_OWNER_MODE");
              UUID owner = automatic ? null : uuid(request.getOwnerUserId());
              String title =
                  switch (request.getPurpose()) {
                    case PURPOSE_PLAN_TERMS -> "Your plan terms are changing soon";
                    case PURPOSE_BANK_RENEWAL -> "Plan renewal required";
                    case PURPOSE_PAYMENT_STATUS -> "Payment status updated";
                    default -> throw invalid("INVALID_NOTICE_PURPOSE");
                  };
              String hash =
                  hash(
                      List.of(
                          tenant.toString(),
                          event.toString(),
                          automatic ? "CURRENT_OWNER" : owner.toString(),
                          request.getPurpose().name()));
              return source("billing-service", tenant, "createOwnerNotificationNotice")
                  .flatMap(
                      until ->
                          store
                              .receipt(tenant, "billing-service", event, hash)
                              .switchIfEmpty(
                                  Mono.defer(
                                      () -> {
                                        Mono<NativeNotificationPolicy.CurrentOwner> current =
                                            automatic
                                                ? policy.currentTermsOwner(tenant)
                                                : Mono.just(
                                                    new NativeNotificationPolicy.CurrentOwner(
                                                        owner, until));
                                        return current.flatMap(
                                            recipient ->
                                                admitOwner(
                                                    request,
                                                    tenant,
                                                    event,
                                                    recipient.user(),
                                                    title,
                                                    hash,
                                                    recipient.until().isBefore(until)
                                                        ? recipient.until()
                                                        : until));
                                      })));
            })
        .onErrorMap(NativeNotificationErrors::safe);
  }

  private Mono<NotificationAdmission> admitOwner(
      CreateOwnerNoticeRequest request,
      UUID tenant,
      UUID event,
      UUID owner,
      String title,
      String hash,
      Instant until) {
    return policy
        .owner(tenant, owner)
        .flatMap(
            current -> {
              if (!current) return Mono.error(denied());
              return policy
                  .contact(owner)
                  .flatMap(
                      contact -> {
                        if (!contact.getFound() || !contact.getActive())
                          return Mono.error(NativeNotificationPolicy.unavailable());
                        Notification notification =
                            Notification.builder()
                                .userId(owner)
                                .tenantId(tenant)
                                .sourceEventId(event)
                                .notificationType(
                                    request.getPurpose()
                                            == CreateOwnerNoticeRequest.PurposeValue
                                                .PURPOSE_PLAN_TERMS
                                        ? NotificationType.PLAN_TERMS_NOTICE
                                        : NotificationType.BILLING_NOTICE)
                                .title(title)
                                .body("Open billing settings for this company.")
                                .build();
                        var channels =
                            new NativeNotificationStore.Channels(
                                true,
                                true,
                                false,
                                "MANDATORY_V1",
                                Long.parseLong(contact.getContactVersion()),
                                0);
                        return store
                            .ensureContact(contact)
                            .then(
                                store.admit(
                                    tenant,
                                    "billing-service",
                                    event,
                                    hash,
                                    request.getPurpose().name(),
                                    until,
                                    db ->
                                        store
                                            .userLock(db, tenant, owner)
                                            .then(
                                                Mono.defer(
                                                    () -> {
                                                      live(until);
                                                      return store.insert(
                                                          db,
                                                          tenant,
                                                          "billing-service",
                                                          event,
                                                          notification,
                                                          "MANDATORY",
                                                          channels);
                                                    }))));
                      });
            });
  }

  private Mono<NotificationAdmission> account(TaskaEvent event, String hash, Instant until) {
    EventType type = EventType.fromValue(event.eventType());
    // Do not ACK invitation credentials before their own purpose contract exists.
    if (type == EventType.USER_INVITED)
      return Mono.error(invalid("INVITATION_PURPOSE_NOT_SUPPORTED"));
    return store
        .accountReceipt(event.producerService(), event.id(), hash)
        .switchIfEmpty(
            Mono.defer(
                () -> {
                  UUID user = event.scopeId();
                  if (!user.equals(event.aggregateId()))
                    return Mono.error(invalid("ACCOUNT_SCOPE_MISMATCH"));
                  NotificationType kind =
                      switch (type) {
                        case USER_ACTIVATED, USER_EMAIL_CHANGED, USER_SIGNUP_EXISTING_ACCOUNT ->
                            NotificationType.USER_ACTIVATED;
                        case USER_PASSWORD_CHANGED -> NotificationType.USER_PASSWORD_CHANGED;
                        case USER_BLOCKED -> NotificationType.USER_BLOCKED;
                        case USER_UNBLOCKED -> NotificationType.USER_UNBLOCKED;
                        case PERSONAL_ACCESS_TOKEN_CREATED ->
                            NotificationType.PERSONAL_ACCESS_TOKEN_CREATED;
                        case PERSONAL_ACCESS_TOKEN_REVOKED ->
                            NotificationType.PERSONAL_ACCESS_TOKEN_REVOKED;
                        default -> throw invalid("INVALID_ACCOUNT_EVENT");
                      };
                  Notification notification =
                      Notification.builder()
                          .userId(user)
                          .notificationType(kind)
                          .title("Account security update")
                          .body(
                              type == EventType.USER_PASSWORD_CHANGED
                                  ? brand.text("Your %s password was changed. If you did not make this change, recover your account and review your security settings.")
                                  : "Open your account security settings to review the changes.")
                          .build();
                  return policy
                      .contact(user)
                      .flatMap(
                          contact ->
                              (contact.getFound()
                                      ? store.ensureContact(contact)
                                      : Mono.<Void>empty())
                                  .then(
                                      store.admitAccount(
                                          event.producerService(),
                                          event.id(),
                                          hash,
                                          contact,
                                          type == EventType.USER_EMAIL_CHANGED
                                              ? null
                                              : notification,
                                          until)));
                }));
  }

  String hash(Object value) {
    try {
      return HexFormat.of()
          .formatHex(
              MessageDigest.getInstance("SHA-256")
                  .digest(json.writeValueAsBytes(sorted(json.valueToTree(value)))));
    } catch (Exception error) {
      throw invalid("INVALID_NOTIFICATION_EVENT");
    }
  }

  private Object sorted(tools.jackson.databind.JsonNode value) {
    if (value.isObject()) {
      var result = new TreeMap<String, Object>();
      for (var entry : value.properties()) result.put(entry.getKey(), sorted(entry.getValue()));
      return result;
    }
    if (value.isArray()) {
      var result = new ArrayList<Object>();
      for (var item : value) result.add(sorted(item));
      return result;
    }
    // Keep exact decimal/integer nodes instead of converting them through double precision.
    return value;
  }

  private static boolean enabled(PlatformConfigurationSnapshotCache.Lease lease, Flag flag) {
    return Boolean.TRUE.equals(lease.flags().get(flag));
  }

  private static UUID uuid(String text) {
    try {
      UUID value = UUID.fromString(text);
      if (!value.toString().equals(text)) throw new IllegalArgumentException();
      return value;
    } catch (RuntimeException error) {
      throw invalid("INVALID_NOTICE_ID");
    }
  }

  private static void live(Instant until) {
    if (!Instant.now().isBefore(until)) throw NativeNotificationPolicy.unavailable();
  }

  private static DomainException invalid(String code) {
    return new DomainException(DomainStatus.INVALID_ARGUMENT, code);
  }

  private static DomainException denied() {
    return new DomainException(DomainStatus.PERMISSION_DENIED, "NOTIFICATION_SOURCE_DENIED");
  }
}
