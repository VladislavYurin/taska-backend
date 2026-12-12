package ru.taska.transport.kafka;

import org.springframework.stereotype.Service;
import ru.taska.config.OutboxConfig;
import ru.taska.domain.entity.OutboxEvent;
import ru.taska.processor.AbstractOutboxEventProcessor;
import ru.taska.publisher.AbstractOutboxEventPublisher;
import ru.taska.repository.CommonOutboxEventRepository;

import java.util.UUID;

@Service
public class OutboxEventProcessor extends AbstractOutboxEventProcessor<OutboxEvent> {

    public OutboxEventProcessor(
            AbstractOutboxEventPublisher<OutboxEvent> publisher,
            OutboxConfig config,
            CommonOutboxEventRepository<OutboxEvent> repository
    ) {
        super(publisher, config, repository);
    }

    private ru.taska.jobs.TenantOutboxWorker<OutboxEvent> scoped;

    @org.springframework.beans.factory.annotation.Autowired
    void configureQueue(org.springframework.data.r2dbc.core.R2dbcEntityTemplate template) {
        this.scoped = new ru.taska.jobs.TenantOutboxWorker<>(template.getDatabaseClient(),
            (row, metadata) -> template.getConverter().read(OutboxEvent.class, row, metadata),
            publisher::publish, false);
    }

    @Override
    public reactor.core.publisher.Mono<Void> processOutboxEvents() {
        return scoped == null ? super.processOutboxEvents()
                : scoped.run(Math.min(8, config.getBatchSize())).then();
    }

    @Override
    public reactor.core.publisher.Mono<Void> processStuckEvents() {
        // Expired leases are recovered at the next claim. Never reset a newer holder by age.
        return scoped == null ? super.processStuckEvents() : reactor.core.publisher.Mono.empty();
    }

    @Override
    protected UUID getEventId(OutboxEvent event) {
        return event.getId();
    }

    @Override
    protected UUID getAggregateId(OutboxEvent event) {
        return event.getAggregateId();
    }

    @Override
    protected String getEventType(OutboxEvent event) {
        return event.getEventType();
    }

    @Override
    protected int getAttempts(OutboxEvent event) {
        return event.getAttempts() == null ? 0 : event.getAttempts();
    }
}
