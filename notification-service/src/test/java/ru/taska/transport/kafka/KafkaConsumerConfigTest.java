package ru.taska.transport.kafka;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.core.NestedRuntimeException;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.SendResult;
import org.springframework.test.util.ReflectionTestUtils;
import reactor.core.publisher.Mono;
import ru.taska.event.EventScopeKind;
import ru.taska.event.TaskaEvent;
import ru.taska.event.TaskaEventContract;
import ru.taska.service.NotificationEventHandler;
import tools.jackson.databind.ObjectMapper;

@ExtendWith(MockitoExtension.class)
class KafkaConsumerConfigTest {
    private static final String TOPIC = "issue.events";
    private static final String DLT = "issue.events-dlt";
    private static final TopicPartition SOURCE = new TopicPartition(TOPIC, 2);
    private static final TopicPartition OTHER = new TopicPartition(TOPIC, 1);
    private static final Duration COMMIT_TIMEOUT = Duration.ofSeconds(2);

    @Mock ConsumerFactory<String, String> factory;
    @Mock Consumer<String, String> consumer;
    @Mock KafkaTemplate<String, String> template;
    @Mock Acknowledgment ack;
    @Mock NotificationEventHandler events;
    @Mock SendResult<String, String> confirmed;
    @Captor ArgumentCaptor<ProducerRecord<String, String>> published;

    private DefaultErrorHandler errors;
    private MessageListenerContainer container;
    private TaskaEventsKafkaListener listener;
    private List<ConsumerRecord<?, ?>> remaining;

    @BeforeEach
    void configure() {
        var config = new KafkaConsumerConfig();
        ReflectionTestUtils.setField(config, "maxAttempts", 1L);
        ReflectionTestUtils.setField(config, "retryInterval", Duration.ZERO);
        var actual = config.kafkaListenerContainerFactory(factory, template).createContainer(TOPIC);
        container = actual;
        assertEquals(ContainerProperties.AckMode.MANUAL_IMMEDIATE, actual.getContainerProperties().getAckMode());
        actual.getContainerProperties().setSyncCommitTimeout(COMMIT_TIMEOUT);
        errors = assertInstanceOf(DefaultErrorHandler.class, actual.getCommonErrorHandler());
        assertTrue(errors.seeksAfterHandling());

        var json = new ObjectMapper();
        listener = new TaskaEventsKafkaListener(json, events,
                config.taskaEventRegistry(TOPIC, "project.events", "user.events"));
        UUID tenant = UUID.randomUUID();
        var event = TaskaEvent.builder().id(UUID.randomUUID()).producerService("issue-service")
                .scopeKind(EventScopeKind.TENANT).scopeId(tenant).tenantId(tenant)
                .aggregateType("ISSUE").aggregateId(UUID.randomUUID()).eventType("IssueCreated")
                .schemaVersion(TaskaEventContract.SCHEMA_VERSION).build();
        remaining = List.of(
                new ConsumerRecord<>(TOPIC, 2, 12L, "key", json.writeValueAsString(event)),
                new ConsumerRecord<>(TOPIC, 2, 13L, "key", "next"),
                new ConsumerRecord<>(TOPIC, 2, 14L, "key", "last"),
                new ConsumerRecord<>(TOPIC, 1, 34L, "key", "other"),
                new ConsumerRecord<>(TOPIC, 1, 35L, "key", "other-last"));
    }

    @AfterEach
    void clearTracker() {
        errors.clearThreadState();
    }

    private IllegalStateException failDelivery() {
        var error = assertThrows(IllegalStateException.class,
                () -> listener.onMessage((String) remaining.getFirst().value(), ack, TOPIC));
        verifyNoInteractions(ack);
        return error;
    }

    private void expectRetry() {
        var error = failDelivery();
        var retry = assertThrows(NestedRuntimeException.class,
                () -> errors.handleRemaining(error, remaining, consumer, container));
        assertSame(error, retry.getCause());
        verify(consumer).seek(SOURCE, 12L);
        verify(consumer).seek(OTHER, 34L);
        verifyNoMoreInteractions(consumer);
        verify(template, never()).send(any(ProducerRecord.class));
        clearInvocations(consumer);
    }

    private void publishWith(CompletableFuture<SendResult<String, String>> result) {
        when(consumer.partitionsFor(eq(DLT), any(Duration.class)))
                .thenReturn(List.of(new PartitionInfo(DLT, 2, null, null, null)));
        when(template.send(any(ProducerRecord.class))).thenReturn(result);
    }

    @Test
    void aSuccessfulRetryIsAcknowledgedByTheListenerWithoutPublishingToDlt() {
        when(events.handle(any())).thenReturn(Mono.error(new IllegalStateException()), Mono.empty());
        expectRetry();
        listener.onMessage((String) remaining.getFirst().value(), ack, TOPIC);
        verify(events, times(2)).handle(any());
        verify(ack).acknowledge();
        verify(template, never()).send(any(ProducerRecord.class));
    }

    @Test
    void confirmedDltCommitsOnlyTheFailedSourcePartitionAndPreservesTheRestOfThePoll() {
        when(events.handle(any())).thenReturn(Mono.error(new IllegalStateException()));
        expectRetry();
        publishWith(CompletableFuture.completedFuture(confirmed));

        errors.handleRemaining(failDelivery(), remaining, consumer, container);

        verify(events, times(2)).handle(any());
        verifyNoInteractions(ack);
        var order = inOrder(template, consumer);
        order.verify(template).send(published.capture());
        var record = published.getValue();
        assertEquals(DLT, record.topic());
        assertEquals(SOURCE.partition(), record.partition());
        assertEquals(remaining.getFirst().key(), record.key());
        assertEquals(remaining.getFirst().value(), record.value());
        verify(consumer).partitionsFor(eq(DLT), any(Duration.class));
        verify(consumer).seek(SOURCE, 13L);
        verify(consumer).seek(OTHER, 34L);
        order.verify(consumer).commitSync(Map.of(SOURCE, new OffsetAndMetadata(13L)), COMMIT_TIMEOUT);
        verifyNoMoreInteractions(consumer);
    }

    @Test
    void rejectedDltSendRewindsBothPartitionsWithoutCommitting() {
        when(events.handle(any())).thenReturn(Mono.error(new IllegalStateException()));
        expectRetry();
        publishWith(CompletableFuture.failedFuture(new IllegalStateException("DLT unavailable")));

        var error = failDelivery();
        assertThrows(NestedRuntimeException.class,
                () -> errors.handleRemaining(error, remaining, consumer, container));

        verify(events, times(2)).handle(any());
        verifyNoInteractions(ack);
        verify(template).send(any(ProducerRecord.class));
        verify(consumer).partitionsFor(eq(DLT), any(Duration.class));
        verify(consumer).seek(SOURCE, 12L);
        verify(consumer).seek(OTHER, 34L);
        verifyNoMoreInteractions(consumer);
    }
}
