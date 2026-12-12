package ru.taska.transport.kafka;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

import java.time.Duration;

/**
 * Конфигурация Kafka-консьюмера.
 *
 * <p>Включает ручное подтверждение offset (MANUAL_IMMEDIATE) и ограниченный
 * retry через {@link DefaultErrorHandler}. Параметры retry задаются через
 * {@code kafka.consumer.retry.max-attempts} и {@code kafka.consumer.retry.interval}.</p>
 *
 * <p>После исчерпания повторов обработчик ждёт подтверждения публикации в
 * {@code <source-topic>-dlt} (например, {@code issue.events-dlt}). Только после
 * этого он фиксирует {@code offset + 1} исходной партиции. Сбой между публикацией
 * и фиксацией позиции допускает повторную доставку в DLT.</p>
 */
@Configuration
public class KafkaConsumerConfig {
    @Bean
    TaskaEventRegistry taskaEventRegistry(@Value("${kafka.topics.issue-events}") String issue,
            @Value("${kafka.topics.project-events}") String project,@Value("${kafka.topics.user-events}") String user){
        return new TaskaEventRegistry(issue,project,user);
    }


    @Value("${kafka.consumer.retry.max-attempts}")
    private long maxAttempts;

    @Value("${kafka.consumer.retry.interval}")
    private Duration retryInterval;

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, String> kafkaListenerContainerFactory(
            ConsumerFactory<String, String> consumerFactory,
            KafkaTemplate<String, String> kafkaTemplate) {

        var recoverer = new DeadLetterPublishingRecoverer(kafkaTemplate);
        recoverer.setFailIfSendResultIsError(true);
        var errorHandler = new DefaultErrorHandler(recoverer, new FixedBackOff(retryInterval.toMillis(), maxAttempts));
        errorHandler.setCommitRecovered(true);

        var factory = new ConcurrentKafkaListenerContainerFactory<String, String>();
        factory.setConsumerFactory(consumerFactory);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        factory.setCommonErrorHandler(errorHandler);

        return factory;
    }
}
