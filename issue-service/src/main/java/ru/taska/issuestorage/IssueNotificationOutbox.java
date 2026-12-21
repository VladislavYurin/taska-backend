package ru.taska.issuestorage;

import java.util.UUID;
import org.springframework.r2dbc.core.DatabaseClient;
import reactor.core.publisher.Mono;
import ru.taska.jobs.TenantNotificationTransport;
import ru.taska.event.EventType;

final class IssueNotificationOutbox {
  private IssueNotificationOutbox() {}

  /** Снимок получателей хранится вместе с изменением задачи и используется при каждом повторе. */
  static Mono<Void> append(DatabaseClient db, UUID tenant, UUID issue, UUID actor,
      EventType type, String requestId) {
    return db.sql("""
        WITH target AS (
          SELECT id,tenant_id,project_id,issue_key,assignee_id,version
          FROM taska.issues WHERE tenant_id=:tenant AND id=:issue
        ), recipients AS (
          SELECT assignee_id AS user_id FROM target WHERE assignee_id IS NOT NULL
          UNION
          SELECT w.user_id FROM taska.issue_watchers w JOIN target t
            ON w.tenant_id=t.tenant_id AND w.project_id=t.project_id AND w.issue_id=t.id
        ), batches AS (
          SELECT user_id, (row_number() OVER (ORDER BY user_id)-1)/100 AS batch
          FROM recipients WHERE user_id<>:actor
        ), snapshots AS (
          SELECT jsonb_agg(user_id ORDER BY user_id) AS users FROM batches GROUP BY batch
        )
        INSERT INTO taska.outbox_events(tenant_id,aggregate_type,aggregate_id,event_type,payload,
            scope_kind,aggregate_version,schema_version,request_id)
        SELECT t.tenant_id,'ISSUE',t.id,:type,
          jsonb_build_object('issueId',t.id,'projectId',t.project_id,'issueKey',t.issue_key,
                             'actorUserId',CAST(:actor AS uuid),'assigneeId',t.assignee_id,
                             'recipientIds',s.users),
          'TENANT',t.version,1,:request
        FROM target t CROSS JOIN snapshots s
        """)
        .bind("tenant", tenant).bind("issue", issue).bind("actor", actor)
        .bind("type", TenantNotificationTransport.outboxType(type)).bind("request", requestId)
        .fetch().rowsUpdated().then();
  }
}
