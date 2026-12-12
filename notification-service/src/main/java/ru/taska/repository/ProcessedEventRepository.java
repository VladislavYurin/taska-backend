package ru.taska.repository;

import org.springframework.data.r2dbc.repository.Modifying;
import org.springframework.data.r2dbc.repository.Query;
import org.springframework.data.repository.reactive.ReactiveCrudRepository;
import reactor.core.publisher.Mono;
import ru.taska.domain.ProcessedEvent;

import java.time.Instant;
import java.util.UUID;

/**
 * Репозиторий для хранения обработанных событий Kafka.
 *
 * <p>Используется для дедупликации по {@code eventId}, чтобы повторная
 * доставка одного и того же события не приводила к созданию дублей
 * уведомлений.</p>
 */
public interface ProcessedEventRepository extends ReactiveCrudRepository<ProcessedEvent, UUID> {
    /** Только конфликт event_id даёт ноль строк. Любая другая ошибка должна прервать транзакцию. */
    @Modifying
    @Query("""
            INSERT INTO taska.processed_events (event_id, source_type, processed_at)
            VALUES (:eventId, :sourceType, :processedAt)
            ON CONFLICT (event_id) DO NOTHING
            """)
    Mono<Long> insertIfAbsent(UUID eventId, String sourceType, Instant processedAt);
}

