package ru.taska.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;
import ru.taska.domain.entity.OutboxEvent;
import ru.taska.event.AggregateType;
import ru.taska.event.EventType;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.repository.OutboxEventRepository;
import ru.taska.security.tenant.VerifiedTenantContext;
import ru.taska.service.impl.OutboxEventServiceImpl;
import ru.taska.util.PayloadSerializer;
import tools.jackson.databind.node.JsonNodeFactory;

class OutboxEventServiceImplTest {

    private final OutboxEventRepository repository = mock(OutboxEventRepository.class);
    private final PayloadSerializer serializer = mock(PayloadSerializer.class);
    private final VerifiedTenantContext tenantContext = mock(VerifiedTenantContext.class);
    private OutboxEventServiceImpl service;

    @BeforeEach
    void setUp() {
        service = new OutboxEventServiceImpl(repository, serializer);
    }

    @Test
    void rejectsEventBeforeSaveWhenVerifiedTenantIsMissing() {
        assertTenantRequired(saveEvent());
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "1-1-1-1-1",
        "0123456789abcdef0123456789abcdef",
        "01234567-89ab-cdef-0123-456789abcdeg"
    })
    void rejectsMalformedOrAbbreviatedTenantBeforeSave(String value) {
        when(tenantContext.tenantId()).thenReturn(value);
        assertTenantRequired(saveEvent().contextWrite(context ->
                context.put(VerifiedTenantContext.class, tenantContext)));
    }

    private void assertTenantRequired(Mono<OutboxEvent> operation) {
        StepVerifier.create(operation)
                .expectErrorSatisfies(error -> {
                    assertThat(error).isInstanceOf(DomainException.class);
                    var failure = (DomainException) error;
                    assertThat(failure.getStatus()).isEqualTo(DomainStatus.FAILED_PRECONDITION);
                    assertThat(failure.getDetails()).containsEntry("code", "TENANT_REQUIRED");
                })
                .verify();

        verifyNoInteractions(repository);
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "01234567-89ab-cdef-0123-456789abcdef",
        "01234567-89AB-CDEF-0123-456789ABCDEF"
    })
    void storesVerifiedTenantWithEvent(String value) {
        var tenantId = UUID.fromString(value);
        when(tenantContext.tenantId()).thenReturn(value);
        when(repository.save(any())).thenAnswer(invocation -> Mono.just(invocation.getArgument(0)));

        var saved = saveEvent()
                .contextWrite(context -> context.put(VerifiedTenantContext.class, tenantContext))
                .block();

        assertThat(saved).isNotNull();
        assertThat(saved.getTenantId()).isEqualTo(tenantId);
        verify(repository).save(any(OutboxEvent.class));
    }

    private Mono<OutboxEvent> saveEvent() {
        return service.saveOutboxEvent(
                "request-id",
                "node-id",
                AggregateType.ISSUE,
                UUID.randomUUID(),
                EventType.ISSUE_UPDATED,
                JsonNodeFactory.instance.objectNode());
    }
}
