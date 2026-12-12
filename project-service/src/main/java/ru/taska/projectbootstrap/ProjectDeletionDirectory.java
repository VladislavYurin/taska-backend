package ru.taska.projectbootstrap;

import io.r2dbc.spi.ConnectionFactory;
import java.util.List;
import java.util.UUID;
import org.springframework.context.annotation.Profile;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

/** Доступны только идентификаторы компаний с незавершёнными удалениями. */
@Component
@Profile("tenant-storage")
public final class ProjectDeletionDirectory {
  private final DatabaseClient db;

  public ProjectDeletionDirectory(ConnectionFactory factory) {
    db = DatabaseClient.create(factory);
  }

  public Mono<List<UUID>> page(UUID after) {
    var query = db.sql("SELECT id FROM taska.project_deletion_tenants(:cursor) AS t(id) ORDER BY id");
    return (after == null ? query.bindNull("cursor", UUID.class) : query.bind("cursor", after))
        .map((r, m) -> r.get("id", UUID.class))
        .all()
        .collectList();
  }
}
