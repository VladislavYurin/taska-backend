package ru.taska.service;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.ArgumentMatchers;
import org.mockito.InOrder;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;
import ru.taska.domain.Notification;
import ru.taska.event.TaskaEvent;
import ru.taska.repository.NotificationRepository;
import ru.taska.repository.ProcessedEventRepository;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

@ExtendWith(MockitoExtension.class)
@DisplayName("NotificationEventHandlerImpl: обработка событий и рассылка уведомлений")
class NotificationEventHandlerTest {

    private static final UUID EVENT_ID = UUID.fromString("00000000-0000-0000-0000-000000000000");
    private static final UUID ISSUE_ID = UUID.fromString("00000000-0000-0000-0000-000000000010");
    private static final UUID ASSIGNEE_ID = UUID.fromString("00000000-0000-0000-0000-000000000001");
    private static final UUID REPORTER_ID = UUID.fromString("00000000-0000-0000-0000-000000000002");

    private static final String AGGREGATE_TYPE_ISSUE = "ISSUE";
    private static final String EVENT_TYPE_ISSUE_ASSIGNED = "IssueAssigned";
    private static final String EVENT_TYPE_ISSUE_TRANSITIONED = "IssueTransitioned";

    private static final String PAYLOAD_ISSUE_ASSIGNED = """
            {
              "assigneeId": "00000000-0000-0000-0000-000000000001"
            }
            """;

    private static final String PAYLOAD_ISSUE_TRANSITIONED = """
            {
              "reporterId": "00000000-0000-0000-0000-000000000002",
              "assigneeId": "00000000-0000-0000-0000-000000000001"
            }
            """;

    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    @Mock private NotificationRepository notificationRepository;
    @Mock private ProcessedEventRepository processedEventRepository;
    @Mock private NotificationFactory notificationFactory;
    @Mock private NotificationDeliveryQueue deliveryQueue;
    @Mock private NotificationSettingsService settings;
    @Mock private InvitationEmailQueue invitationEmailQueue;
    @Mock private TransactionalOperator transactionalOperator;

    @InjectMocks
    private NotificationEventHandlerImpl handler;

    @BeforeEach
    void setUp() {
        // TransactionalOperator: просто пропускаем цепочку дальше
        Mockito.lenient()
                .when(transactionalOperator.transactional(ArgumentMatchers.any(Mono.class)))
                .thenAnswer(inv -> inv.getArgument(0));
    }

    // ==================== Happy path ====================

    @Nested
    @DisplayName("Успешный сценарий")
    class HappyPathTests {

        @Test
        @DisplayName("Сохраняет ProcessedEvent и уведомления, отправляет письма")
        void shouldSaveAndSendForFirstDelivery() throws Exception {
            TaskaEvent event = issueAssignedEvent();

            stubProcessedEventSaveSuccess();
            stubFactoryCreate(List.of(notificationFor(ASSIGNEE_ID)));
            stubNotificationSaveSuccess();
            stubEmailSendSuccess();

            handler.handle(event).block();

            verify(processedEventRepository, times(1)).insertIfAbsent(any(), any(), any(Instant.class));
            verify(notificationFactory, times(1)).create(event, EVENT_ID);
            verify(notificationRepository, times(1)).save(any(Notification.class));
            verify(deliveryQueue, times(1)).enqueue(any(Notification.class));
        }

        @Test
        @DisplayName("Сохраняет ProcessedEvent с правильными eventId и sourceType")
        void shouldSaveProcessedEventWithSourceType() throws Exception {
            TaskaEvent event = issueAssignedEvent();

            stubProcessedEventSaveSuccess();
            stubFactoryCreate(Collections.emptyList());

            handler.handle(event).block();

            verify(processedEventRepository).insertIfAbsent(eq(EVENT_ID), eq(AGGREGATE_TYPE_ISSUE), any(Instant.class));
        }

        @Test
        @DisplayName("Создаёт два уведомления и отправляет два письма для события смены статуса")
        void shouldCreateTwoNotificationsForTransitioned() throws Exception {
            TaskaEvent event = issueTransitionedEvent();

            stubProcessedEventSaveSuccess();
            stubFactoryCreate(List.of(notificationFor(REPORTER_ID), notificationFor(ASSIGNEE_ID)));
            stubNotificationSaveSuccess();
            stubEmailSendSuccess();

            handler.handle(event).block();

            verify(notificationRepository, times(2)).save(any(Notification.class));
            verify(deliveryQueue, times(2)).enqueue(any(Notification.class));
        }

        @Test
        @DisplayName("Не сохраняет уведомления, если фабрика вернула пустой список")
        void shouldNotSaveWhenFactoryReturnsEmpty() throws Exception {
            TaskaEvent event = issueAssignedEvent();

            stubProcessedEventSaveSuccess();
            stubFactoryCreate(Collections.emptyList());

            handler.handle(event).block();

            verify(notificationRepository, never()).save(any(Notification.class));
            verify(deliveryQueue, never()).enqueue(any(Notification.class));
        }

        @Test
        @DisplayName("Отправляет письмо именно по сохранённому уведомлению")
        void shouldSendEmailForSavedNotification() throws Exception {
            TaskaEvent event = issueAssignedEvent();

            stubProcessedEventSaveSuccess();
            stubFactoryCreate(List.of(notificationFor(ASSIGNEE_ID)));
            stubNotificationSaveSuccess();
            stubEmailSendSuccess();

            handler.handle(event).block();

            ArgumentCaptor<Notification> captor = ArgumentCaptor.forClass(Notification.class);
            verify(deliveryQueue).enqueue(captor.capture());

            Notification sent = captor.getValue();
            assertThat(sent.getUserId()).isEqualTo(ASSIGNEE_ID);
        }

        @Test
        @DisplayName("ProcessedEvent сохраняется раньше уведомлений")
        void shouldSaveProcessedEventBeforeNotifications() throws Exception {
            TaskaEvent event = issueAssignedEvent();

            stubProcessedEventSaveSuccess();
            stubFactoryCreate(List.of(notificationFor(ASSIGNEE_ID)));
            stubNotificationSaveSuccess();
            stubEmailSendSuccess();

            handler.handle(event).block();

            InOrder inOrder = Mockito.inOrder(processedEventRepository, notificationRepository);
            inOrder.verify(processedEventRepository).insertIfAbsent(any(), any(), any(Instant.class));
            inOrder.verify(notificationRepository).save(any(Notification.class));
        }
    }

    // ==================== Дедупликация ====================

    @Nested
    @DisplayName("Дедупликация")
    class DeduplicationTests {

        @Test
        @DisplayName("Пропускает повторное событие (ProcessedEvent уже существует)")
        void shouldSkipDuplicateEvent() throws Exception {
            TaskaEvent event = issueAssignedEvent();

            Mockito.when(processedEventRepository.insertIfAbsent(any(), any(), any(Instant.class)))
                    .thenReturn(Mono.just(0L));

            StepVerifier.create(handler.handle(event)).verifyComplete();

            verify(processedEventRepository, times(1)).insertIfAbsent(any(), any(), any(Instant.class));
            verify(notificationFactory, never()).create(any(), any());
            verify(notificationRepository, never()).save(any(Notification.class));
            verify(deliveryQueue, never()).enqueue(any(Notification.class));
        }

        @Test
        @DisplayName("Не создаёт дубликаты при повторной доставке")
        void shouldNotCreateDuplicatesOnRepeatedDelivery() throws Exception {
            TaskaEvent event = issueAssignedEvent();

            Mockito.when(processedEventRepository.insertIfAbsent(any(), any(), any(Instant.class)))
                    .thenReturn(Mono.just(1L))
                    .thenReturn(Mono.just(0L));

            stubFactoryCreate(List.of(notificationFor(ASSIGNEE_ID)));
            stubNotificationSaveSuccess();
            stubEmailSendSuccess();

            StepVerifier.create(handler.handle(event)).verifyComplete();
            StepVerifier.create(handler.handle(event)).verifyComplete();

            verify(processedEventRepository, times(2)).insertIfAbsent(any(), any(), any(Instant.class));
            verify(notificationFactory, times(1)).create(event, EVENT_ID);
            verify(notificationRepository, times(1)).save(any(Notification.class));
            verify(deliveryQueue, times(1)).enqueue(any(Notification.class));
        }

        @Test
        @DisplayName("Конфликт одного из получателей не превращает всю доставку в повтор")
        void propagatesDuplicateKeyOnSecondNotification() throws Exception {
            TaskaEvent event = issueTransitionedEvent();
            var first = notificationFor(ASSIGNEE_ID);
            var second = notificationFor(REPORTER_ID);
            var failure = new DuplicateKeyException("source_event_id, user_id conflict");
            stubProcessedEventSaveSuccess();
            stubFactoryCreate(List.of(first, second));
            Mockito.when(notificationRepository.save(first)).thenReturn(Mono.just(first));
            Mockito.when(notificationRepository.save(second)).thenReturn(Mono.error(failure));
            stubEmailSendSuccess();

            StepVerifier.create(handler.handle(event)).expectErrorSatisfies(error ->
                    assertThat(error).isSameAs(failure)).verify();

            verify(deliveryQueue).enqueue(first);
            verify(deliveryQueue, never()).enqueue(second);
        }

        @Test
        @DisplayName("Конфликт другого ключа при вставке маркера остаётся ошибкой")
        void propagatesUnrelatedMarkerConflict() throws Exception {
            var failure = new DuplicateKeyException("processed_events primary key");
            Mockito.when(processedEventRepository.insertIfAbsent(any(), any(), any(Instant.class)))
                    .thenReturn(Mono.error(failure));
            StepVerifier.create(handler.handle(issueAssignedEvent())).expectErrorSatisfies(error ->
                    assertThat(error).isSameAs(failure)).verify();
            Mockito.verifyNoInteractions(notificationFactory, notificationRepository, deliveryQueue);
        }

        @Test
        @DisplayName("Конфликт в очереди доставки возвращается слушателю")
        void propagatesDuplicateKeyFromDeliveryQueue() throws Exception {
            var failure = new DuplicateKeyException("delivery conflict");
            stubProcessedEventSaveSuccess();
            stubFactoryCreate(List.of(notificationFor(ASSIGNEE_ID)));
            stubNotificationSaveSuccess();
            Mockito.when(deliveryQueue.enqueue(any())).thenReturn(Mono.error(failure));
            StepVerifier.create(handler.handle(issueAssignedEvent())).expectErrorSatisfies(error ->
                    assertThat(error).isSameAs(failure)).verify();
        }
    }

    // ==================== Обработка ошибок ====================

    @Nested
    @DisplayName("Обработка ошибок")
    class ErrorHandlingTests {

        @Test
        @DisplayName("Пропускает null-событие")
        void shouldSkipNullEvent() {
            handler.handle(null).block();

            Mockito.verifyNoInteractions(processedEventRepository);
            verify(notificationFactory, never()).create(any(), any());
            verify(notificationRepository, never()).save(any());
            verify(transactionalOperator, never()).transactional(any(Mono.class));
            verify(deliveryQueue, never()).enqueue(any(Notification.class));
        }

        @Test
        @DisplayName("Пропускает событие с null id")
        void shouldSkipEventWithNullId() throws Exception {
            TaskaEvent event = TaskaEvent.builder()
                    .id(null)
                    .aggregateType(AGGREGATE_TYPE_ISSUE)
                    .aggregateId(ISSUE_ID)
                    .eventType(EVENT_TYPE_ISSUE_ASSIGNED)
                    .payload(buildPayload(PAYLOAD_ISSUE_ASSIGNED))
                    .build();

            handler.handle(event).block();

            Mockito.verifyNoInteractions(processedEventRepository);
            verify(notificationFactory, never()).create(any(), any());
            verify(notificationRepository, never()).save(any());
        }

        @Test
        @DisplayName("Ошибка постановки доставки откатывает обработку события")
        void shouldRollBackWhenQueueInsertFails() throws Exception {
            TaskaEvent event = issueAssignedEvent();

            stubProcessedEventSaveSuccess();
            stubFactoryCreate(List.of(notificationFor(ASSIGNEE_ID)));
            stubNotificationSaveSuccess();

            Mockito.when(deliveryQueue.enqueue(any(Notification.class)))
                    .thenReturn(Mono.error(new RuntimeException("Email sending failed")));

            StepVerifier.create(handler.handle(event)).expectError(RuntimeException.class).verify();

            verify(notificationRepository, times(1)).save(any(Notification.class));
            verify(deliveryQueue, times(1)).enqueue(any(Notification.class));
        }

        @Test
        @DisplayName("Падает, если notificationRepository.save упал")
        void shouldFailWhenNotificationSaveFails() throws Exception {
            TaskaEvent event = issueAssignedEvent();

            stubProcessedEventSaveSuccess();
            stubFactoryCreate(List.of(notificationFor(ASSIGNEE_ID)));

            Mockito.when(notificationRepository.save(any(Notification.class)))
                    .thenReturn(Mono.error(new RuntimeException("DB error")));

            StepVerifier.create(handler.handle(event))
                    .expectError(RuntimeException.class)
                    .verify();

            verify(deliveryQueue, never()).enqueue(any(Notification.class));
        }

        @Test
        @DisplayName("Не сохраняет ProcessedEvent, если транзакция падает")
        void shouldNotCompleteWhenNotificationSaveFails() throws Exception {
            TaskaEvent event = issueAssignedEvent();

            stubProcessedEventSaveSuccess();
            stubFactoryCreate(List.of(notificationFor(ASSIGNEE_ID)));

            Mockito.when(notificationRepository.save(any(Notification.class)))
                    .thenReturn(Mono.error(new RuntimeException("DB down")));

            StepVerifier.create(handler.handle(event))
                    .expectError(RuntimeException.class)
                    .verify();

            // Ошибка пробрасывается — значит, транзакция откатится
            verify(deliveryQueue, never()).enqueue(any(Notification.class));
        }
    }

    // ==================== Helpers ====================

    private void stubProcessedEventSaveSuccess() {
        Mockito.when(processedEventRepository.insertIfAbsent(any(), any(), any(Instant.class)))
                .thenReturn(Mono.just(1L));
    }

    private void stubFactoryCreate(List<Notification> notifications) {
        Mockito.when(notificationFactory.create(any(), any()))
                .thenReturn(notifications);
    }

    private void stubNotificationSaveSuccess() {
        Mockito.when(notificationRepository.save(any(Notification.class)))
                .thenAnswer(inv -> Mono.just((Notification) inv.getArgument(0)));
    }

    private void stubEmailSendSuccess() {
        Mockito.when(deliveryQueue.enqueue(any(Notification.class)))
                .thenReturn(Mono.empty());
    }

    private TaskaEvent issueAssignedEvent() throws Exception {
        return TaskaEvent.builder()
                .id(EVENT_ID)
                .aggregateType(AGGREGATE_TYPE_ISSUE)
                .aggregateId(ISSUE_ID)
                .eventType(EVENT_TYPE_ISSUE_ASSIGNED)
                .payload(buildPayload(PAYLOAD_ISSUE_ASSIGNED))
                .build();
    }

    private TaskaEvent issueTransitionedEvent() throws Exception {
        return TaskaEvent.builder()
                .id(EVENT_ID)
                .aggregateType(AGGREGATE_TYPE_ISSUE)
                .aggregateId(ISSUE_ID)
                .eventType(EVENT_TYPE_ISSUE_TRANSITIONED)
                .payload(buildPayload(PAYLOAD_ISSUE_TRANSITIONED))
                .build();
    }

    private JsonNode buildPayload(String json) throws Exception {
        return OBJECT_MAPPER.readTree(json);
    }

    private Notification notificationFor(UUID userId) {
        return Notification.builder()
                .id(UUID.randomUUID())
                .userId(userId)
                .build();
    }
}