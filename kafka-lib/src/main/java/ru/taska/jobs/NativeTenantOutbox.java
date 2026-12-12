package ru.taska.jobs;

import io.r2dbc.spi.*;
import java.time.*;
import java.util.*;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;
import org.springframework.core.env.Profiles;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.scheduling.annotation.*;
import reactor.core.publisher.Mono;
import reactor.kafka.sender.*;
import ru.taska.event.*;
import tools.jackson.databind.ObjectMapper;

/**
 * Opt-in sender for RLS databases. Dedicated native topics carry event references only. Consumers
 * must resolve current data through their authorized service interfaces.
 */
@EnableScheduling
@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(name = "taska.tenant-work.outbox.enabled", havingValue = "true")
public class NativeTenantOutbox implements org.springframework.beans.factory.DisposableBean {
  private final DatabaseClient db;
  private final KafkaSender<String, String> kafka;
  private final String service, role, topic;
  private final TenantOutboxWorker<TaskaEvent> worker;
  private final ObjectMapper json = new ObjectMapper();
  private static final org.slf4j.Logger LOG =
      org.slf4j.LoggerFactory.getLogger(NativeTenantOutbox.class);

  public NativeTenantOutbox(
      @Value("${spring.application.name}") String service,
      @Value("${spring.r2dbc.url}") String url,
      @Value("${taska.tenant-work.outbox.job-password}") String password,
      KafkaProperties properties,
      Environment environment) {
    this.service = service;
    if (!Set.of("project-service", "issue-service", "tenant-service", "billing-service")
            .contains(service)
        || password.isBlank()
        || (Set.of("project-service", "issue-service").contains(service)
            && !environment.acceptsProfiles(Profiles.of("tenant-storage"))))
      throw new IllegalStateException("Native work queue configuration required");
    var owner = service.substring(0, service.indexOf('-'));
    this.role = "taska_" + owner + "_job";
    this.topic = "native." + owner + ".events";
    var source = ConnectionFactoryOptions.parse(url);
    if (!"postgresql".equals(source.getValue(ConnectionFactoryOptions.DRIVER)))
      throw new IllegalStateException("Dedicated PostgreSQL work connection required");
    this.db =
        DatabaseClient.create(
            ConnectionFactories.get(
                source
                    .mutate()
                    .option(ConnectionFactoryOptions.USER, role)
                    .option(ConnectionFactoryOptions.PASSWORD, password)
                    .option(ConnectionFactoryOptions.CONNECT_TIMEOUT, Duration.ofSeconds(5))
                    .build()));
    var config = properties.buildProducerProperties();
    config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
    config.put(ProducerConfig.ACKS_CONFIG, "all");
    config.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 5000);
    config.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 10000);
    config.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 25000);
    config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
    config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
    this.kafka =
        KafkaSender.create(
            SenderOptions.<String, String>create(config).maxInFlight(8).stopOnError(false));
    this.worker =
        new TenantOutboxWorker<>(
            db,
            this::event,
            this::publish,
            Set.of("billing-service", "tenant-service").contains(service));
  }

  TaskaEvent event(Row row, RowMetadata metadata) {
    var tenant = row.get("tenant_id", UUID.class);
    var id = row.get("id", UUID.class);
    var body = json.createObjectNode().put("purpose", "OUTBOX").put("eventId", id.toString());
    if (metadata.contains("aggregate_version"))
      body.put("aggregateVersion", row.get("aggregate_version", Long.class));
    if (metadata.contains("operation_id") && row.get("operation_id", UUID.class) != null)
      body.put("operationId", row.get("operation_id", UUID.class).toString());
    return new TaskaEvent(
        id,
        EventScopeKind.TENANT,
        tenant,
        tenant,
        row.get("aggregate_type", String.class),
        row.get("aggregate_id", UUID.class),
        row.get("event_type", String.class),
        body,
        null,
        row.get("created_at", OffsetDateTime.class).toInstant(),
        service,
        TaskaEventContract.SCHEMA_VERSION);
  }

  private Mono<Void> publish(TaskaEvent item) {
    if (!item.aggregateType().matches("[A-Za-z0-9_]{1,80}")
        || !item.eventType().matches("[A-Za-z0-9_]{1,80}"))
      return Mono.error(new IllegalArgumentException("Invalid envelope"));
    var record =
        new ProducerRecord<>(
            topic, TaskaEventContract.partitionKey(item), json.writeValueAsString(item));
    return kafka
        .send(Mono.just(SenderRecord.create(record, item.id())))
        .single()
        .subscribeOn(reactor.core.scheduler.Schedulers.boundedElastic())
        .flatMap(
            result ->
                result.exception() == null
                        && result.recordMetadata() != null
                        && item.id().equals(result.correlationMetadata())
                    ? Mono.<Void>empty()
                    : Mono.error(new IllegalStateException("Unconfirmed publication")));
  }

  @Scheduled(fixedDelayString = "${taska.tenant-work.outbox.interval:2s}")
  public Mono<Void> poll() {
    return Mono.defer(
        () ->
            db.sql(
                    """
                    SELECT current_user=:role AND NOT (rolsuper OR rolbypassrls OR rolinherit OR rolcreaterole OR rolcreatedb)
                     AND (SELECT relrowsecurity AND relforcerowsecurity FROM pg_class WHERE oid='taska.outbox_events'::regclass)
                     AS safe FROM pg_roles WHERE rolname=current_user
                    """)
                .bind("role", role)
                .map((r, m) -> Boolean.TRUE.equals(r.get("safe", Boolean.class)))
                .one()
                .filter(Boolean::booleanValue)
                .switchIfEmpty(Mono.error(new IllegalStateException("Invalid work identity")))
                .flatMap(ignored -> worker.run(4))
                .then()
                .onErrorResume(
                    error -> {
                      LOG.warn("Native outbox worker temporarily unavailable");
                      return Mono.empty();
                    }));
  }

  @Override
  public void destroy() {
    kafka.close();
  }
}
