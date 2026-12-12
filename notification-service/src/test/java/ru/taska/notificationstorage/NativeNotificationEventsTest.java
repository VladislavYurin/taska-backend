package ru.taska.notificationstorage;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import java.time.Instant;
import java.util.*;
import org.junit.jupiter.api.*;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.config.props.TelegramProperties;
import ru.taska.event.*;
import ru.taska.exception.DomainException;
import ru.taska.security.tenant.NotificationTestContext;
import ru.taska.service.NotificationFactory;
import tools.jackson.databind.ObjectMapper;

class NativeNotificationEventsTest {
  private final NativeNotificationStore store = mock(NativeNotificationStore.class);
  private final NativeNotificationPolicy policy = mock(NativeNotificationPolicy.class);
  private final NotificationFactory factory = mock(NotificationFactory.class);
  private final ObjectMapper json = new ObjectMapper();
  private final NativeNotificationEvents events =
      new NativeNotificationEvents(store, policy, factory, json, new TelegramProperties());
  private final UUID tenant = UUID.randomUUID(), user = UUID.randomUUID(), id = UUID.randomUUID();

  private TaskaEvent event() {
    return TaskaEvent.builder()
        .id(id)
        .scopeKind(EventScopeKind.TENANT)
        .tenantId(tenant)
        .scopeId(tenant)
        .aggregateType("ISSUE")
        .aggregateId(UUID.randomUUID())
        .eventType(EventType.ISSUE_CREATED.getValue())
        .payload(json.createObjectNode())
        .producerService("issue-service")
        .schemaVersion("2")
        .occurredAt(Instant.now())
        .build();
  }

  private <T> Mono<T> service(String producer, String action, String purpose, Mono<T> work) {
    return NotificationTestContext.service(
        tenant, producer, action, Set.of("notifications:publish"), purpose, work);
  }

  @Test
  void unsignedBrokerPayloadCannotBecomeProducerAuthority() {
    assertThrows(DomainException.class, () -> events.handle(event()).block());
    assertThrows(
        DomainException.class,
        () -> events.publish(json.writeValueAsString(event()), true).block());
    verifyNoInteractions(store, policy, factory);
  }

  @Test
  void producerIdentityPurposeAndTenantMustMatchBeforeEnrichment() {
    String body = json.writeValueAsString(event());
    assertThrows(
        DomainException.class,
        () ->
            service(
                    "project-service",
                    "publishTenantNotificationEvent",
                    "NOTIFICATION_INGEST",
                    events.publish(body, true))
                .block());
    assertThrows(
        DomainException.class,
        () ->
            service(
                    "issue-service",
                    "publishTenantNotificationEvent",
                    "outbox",
                    events.publish(body, true))
                .block());
    assertThrows(
        DomainException.class,
        () ->
            NotificationTestContext.service(
                    UUID.randomUUID(),
                    "issue-service",
                    "publishTenantNotificationEvent",
                    Set.of("notifications:publish"),
                    "NOTIFICATION_INGEST",
                    events.publish(body, true))
                .block());
    assertThrows(
        DomainException.class,
        () ->
            service(
                    "issue-service",
                    "otherAction",
                    "NOTIFICATION_INGEST",
                    events.publish(body, true))
                .block());
    verifyNoInteractions(store, policy, factory);
  }

  @Test
  void userContextCannotUsePrivateServiceAdmission() {
    String body = json.writeValueAsString(event());
    assertThrows(
        DomainException.class,
        () -> NotificationTestContext.as(tenant, user, events.publish(body, true)).block());
    verifyNoInteractions(store, policy, factory);
  }

  @Test
  void frozenTenantReplayDoesNotReadRecipientsContactsOrFlagsAgain() {
    var event = event();
    String hash = events.hash(event);
    var receipt =
        NotificationAdmission.newBuilder()
            .setEventId(id.toString())
            .setInboxCreated(1)
            .setAcceptedAt(Instant.now().toString())
            .build();
    when(store.receipt(tenant, "issue-service", id, hash)).thenReturn(Mono.just(receipt));
    assertEquals(
        receipt,
        service(
                "issue-service",
                "publishTenantNotificationEvent",
                "NOTIFICATION_INGEST",
                events.publish(json.writeValueAsString(event), true))
            .block());
    verifyNoInteractions(policy, factory);
    verify(store).receipt(tenant, "issue-service", id, hash);
    verifyNoMoreInteractions(store);
  }

  @Test
  void ownerReplayIsFrozenAndNewFormerOwnerNoticeIsRejected() {
    var request =
        CreateOwnerNoticeRequest.newBuilder()
            .setTenantId(tenant.toString())
            .setOwnerUserId(user.toString())
            .setNoticeId(id.toString())
            .setPurpose(CreateOwnerNoticeRequest.PurposeValue.PURPOSE_BANK_RENEWAL)
            .build();
    var receipt =
        NotificationAdmission.newBuilder()
            .setEventId(id.toString())
            .setInboxCreated(1)
            .setDeliveryRequestsCreated(1)
            .build();
    when(store.receipt(eq(tenant), eq("billing-service"), eq(id), anyString()))
        .thenReturn(Mono.just(receipt));
    assertEquals(
        receipt,
        service(
                "billing-service",
                "createOwnerNotificationNotice",
                "NOTIFICATION_INGEST",
                events.owner(request))
            .block());
    verifyNoInteractions(policy);
    when(store.receipt(eq(tenant), eq("billing-service"), eq(id), anyString()))
        .thenReturn(Mono.empty());
    when(policy.owner(tenant, user)).thenReturn(Mono.just(false));
    assertThrows(
        DomainException.class,
        () ->
            service(
                    "billing-service",
                    "createOwnerNotificationNotice",
                    "NOTIFICATION_INGEST",
                    events.owner(request))
                .block());
    verify(policy).owner(tenant, user);
    verifyNoMoreInteractions(policy);
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.EnumSource(value=CreateOwnerNoticeRequest.PurposeValue.class,
      names={"PURPOSE_PLAN_TERMS","PURPOSE_BANK_RENEWAL"})
  void currentOwnerReceiptSurvivesLostResponseAndOwnerTransferWithoutAnotherLookup(CreateOwnerNoticeRequest.PurposeValue purpose) {
    var request =
        CreateOwnerNoticeRequest.newBuilder()
            .setTenantId(tenant.toString())
            .setNoticeId(id.toString())
            .setResolveCurrentOwner(true)
            .setPurpose(purpose)
            .build();
    String hash =
        events.hash(
            List.of(
                tenant.toString(), id.toString(), "CURRENT_OWNER", request.getPurpose().name()));
    var receipt =
        NotificationAdmission.newBuilder()
            .setEventId(id.toString())
            .setInboxCreated(1)
            .setDeliveryRequestsCreated(1)
            .setMandatoryInboxId(UUID.randomUUID().toString())
            .setInboxCreatedAt(Instant.now().minusSeconds(10).toString())
            .build();
    when(store.receipt(tenant, "billing-service", id, hash)).thenReturn(Mono.just(receipt));
    assertEquals(
        receipt,
        service(
                "billing-service",
                "createOwnerNotificationNotice",
                "NOTIFICATION_INGEST",
                events.owner(request))
            .block());
    assertEquals(
        receipt,
        service(
                "billing-service",
                "createOwnerNotificationNotice",
                "NOTIFICATION_INGEST",
                events.owner(request))
            .block());
    verifyNoInteractions(policy, factory);
    verify(store, times(2)).receipt(tenant, "billing-service", id, hash);
    verifyNoMoreInteractions(store);
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.EnumSource(value=CreateOwnerNoticeRequest.PurposeValue.class,
      names={"PURPOSE_PLAN_TERMS","PURPOSE_BANK_RENEWAL"})
  void currentOwnerMustStillPassAuthoritativeOwnerFenceBeforeContactOrInbox(CreateOwnerNoticeRequest.PurposeValue purpose) {
    var current = UUID.randomUUID();
    var request =
        CreateOwnerNoticeRequest.newBuilder()
            .setTenantId(tenant.toString())
            .setNoticeId(id.toString())
            .setResolveCurrentOwner(true)
            .setPurpose(purpose)
            .build();
    when(store.receipt(eq(tenant), eq("billing-service"), eq(id), anyString()))
        .thenReturn(Mono.empty());
    when(policy.currentTermsOwner(tenant))
        .thenReturn(
            Mono.just(
                new NativeNotificationPolicy.CurrentOwner(current, Instant.now().plusSeconds(5))));
    when(policy.owner(tenant, current)).thenReturn(Mono.just(false));
    assertThrows(
        DomainException.class,
        () ->
            service(
                    "billing-service",
                    "createOwnerNotificationNotice",
                    "NOTIFICATION_INGEST",
                    events.owner(request))
                .block());
    verify(policy).currentTermsOwner(tenant);
    verify(policy).owner(tenant, current);
    verifyNoMoreInteractions(policy);
    verifyNoInteractions(factory);
    verify(store, never()).admit(any(), anyString(), any(), anyString(), anyString(), any(), any());
  }

  @Test
  void automaticOwnerModeRejectsCallerTargetAndUnrelatedPurpose() {
    var request =
        CreateOwnerNoticeRequest.newBuilder()
            .setTenantId(tenant.toString())
            .setNoticeId(id.toString())
            .setResolveCurrentOwner(true)
            .setPurpose(CreateOwnerNoticeRequest.PurposeValue.PURPOSE_PLAN_TERMS);
    assertThrows(
        DomainException.class,
        () ->
            service(
                    "billing-service",
                    "createOwnerNotificationNotice",
                    "NOTIFICATION_INGEST",
                    events.owner(request.clone().setOwnerUserId(user.toString()).build()))
                .block());
    assertThrows(
        DomainException.class,
        () ->
            service(
                    "billing-service",
                    "createOwnerNotificationNotice",
                    "NOTIFICATION_INGEST",
                    events.owner(
                        request
                            .setPurpose(CreateOwnerNoticeRequest.PurposeValue.PURPOSE_PAYMENT_STATUS)
                            .build()))
                .block());
    verifyNoInteractions(store, policy, factory);
  }

  @Test
  void canonicalHashIgnoresObjectPropertyOrderAndBindsSemanticChanges() {
    assertEquals(
        events.hash(Map.of("a", Map.of("x", 1, "y", 2), "b", 3)),
        events.hash(new LinkedHashMap<>(Map.of("b", 3, "a", Map.of("y", 2, "x", 1)))));
    assertNotEquals(events.hash(Map.of("body", "before")), events.hash(Map.of("body", "after")));
  }

  @Test
  void canonicalHashPreservesHighPrecisionPayloadNumbers() {
    var a =
        json.createObjectNode().put("value", new java.math.BigDecimal("1.123456789012345678901"));
    var b =
        json.createObjectNode().put("value", new java.math.BigDecimal("1.123456789012345678902"));
    assertNotEquals(events.hash(a), events.hash(b));
  }

  @Test
  void accountInvitationIsRejectedWithoutReceiptOrPayloadEnrichment() {
    var event =
        TaskaEvent.builder()
            .id(id)
            .scopeKind(EventScopeKind.GLOBAL_USER)
            .scopeId(user)
            .aggregateType("USER")
            .aggregateId(user)
            .eventType(EventType.USER_INVITED.getValue())
            .payload(json.createObjectNode().put("token", "private-token"))
            .producerService("auth-service")
            .schemaVersion("2")
            .occurredAt(Instant.now())
            .build();
    assertThrows(
        DomainException.class,
        () ->
            NotificationTestContext.service(
                    null,
                    "auth-service",
                    "publishAccountNotificationEvent",
                    Set.of("notifications:publish"),
                    "NOTIFICATION_INGEST",
                    events.publish(json.writeValueAsString(event), false))
                .block());
    verifyNoInteractions(store, policy, factory);
  }
}
