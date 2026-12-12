"""TAS-489. Owner outbox fairness, PostgreSQL FORCE RLS, real Kafka and current REST session."""
import time
import uuid

import e2e as e
import trusted_rpc_e2e as t
from tenant_rename_e2e import CommercialRenameLocal


class TenantWorkLocal(CommercialRenameLocal):
    def configure_service(self, name, env, props):
        super().configure_service(name, env, props)
        if name == 'tenant-service':
            props.update({'taska.tenant-work.outbox.enabled': 'true',
                          'taska.tenant-work.outbox.job-password': self.password,
                          'taska.tenant-work.outbox.interval': '200ms',
                          'spring.kafka.bootstrap-servers': 'kafka:9092'})

    def prepare_extra_databases(self):
        super().prepare_extra_databases()
        self.sql('tenant_db', "ALTER ROLE taska_tenant_job PASSWORD '%s';" % self.password)

    def eventually(self, sql, failure):
        end = time.monotonic() + 55
        while time.monotonic() < end:
            if self.sql('tenant_db', sql).strip() == 't':
                return
            time.sleep(0.35)
        raise e.Blocked(failure)

    def broker_outage(self, tenant):
        # Only pause this run's private Kafka. A late broker acknowledgement and a retry
        # can both reach the topic, but they must refer to the same immutable event.
        event = str(uuid.uuid4())
        self.compose('pause', 'kafka', timeout=30)
        try:
            self.sql('tenant_db', f"""
                INSERT INTO taska.outbox_events(id,tenant_id,aggregate_id,aggregate_type,
                       aggregate_version,event_type,schema_version,payload,operation_id,status,created_at)
                VALUES ('{event}','{tenant}','{tenant}','tenant',5001,'BrokerInterrupted',
                        2,'{{}}'::jsonb,gen_random_uuid(),'NEW',clock_timestamp())
            """)
            self.eventually(f"""SELECT attempts>=1 AND status IN ('NEW','PROCESSING')
                              FROM taska.outbox_events WHERE id='{event}' AND tenant_id='{tenant}'""",
                            'Publication was lost or acknowledged without a broker')
        finally:
            self.compose('unpause', 'kafka', timeout=30)
        self.eventually(f"""SELECT attempts>=1 AND status='PUBLISHED' AND published_at IS NOT NULL
                         FROM taska.outbox_events WHERE id='{event}' AND tenant_id='{tenant}'""",
                        'Original publication did not recover')
        records = self.kafka_created_events('native.tenant.events', 'BrokerInterrupted')
        e.require({row['id'] for row in records} == {event}
                  and all(row['tenantId'] == tenant and row['payload']['eventId'] == event
                          for row in records), 'Recovery changed the tenant or event identity')

    def scenarios(self):
        _, ((first, owner), (second, other)) = self.seed()
        path = '/api/v1/tenants/' + second
        t.wait_protected_read(other, path, 200)
        owner.expect('GET', path, 403)
        original = other.expect('GET', path, 200).json()
        oldest = str(uuid.uuid4())
        self.sql('tenant_db', f"""
            BEGIN;
            INSERT INTO taska.outbox_events(id,tenant_id,aggregate_id,aggregate_type,
                       aggregate_version,event_type,schema_version,payload,operation_id,status,created_at)
              SELECT CASE WHEN n=1 THEN '{oldest}'::uuid ELSE gen_random_uuid() END,
                     '{first}','{first}','tenant',n+1000,'OwnedWork',2,
                     '{{"private":"owned-never-export"}}'::jsonb,gen_random_uuid(),'NEW',
                     now()-interval '1 day'+n*interval '1 second'
              FROM generate_series(1,32) AS n;
            UPDATE taska.tenant_work_partitions SET lease_owner='OUTBOX/previous',
              lease_expires_at=clock_timestamp()-interval '1 second',version=40
              WHERE tenant_id='{first}';
            UPDATE taska.outbox_events SET status='PROCESSING',work_epoch=40,
              processing_started_at=clock_timestamp()-interval '65 seconds'
              WHERE id='{oldest}';
            COMMIT;
        """)
        headers = self.headers(original['version'])
        changed = other.expect('PATCH', path, 200, {'name': 'Owned renamed'}, headers).json()
        repeat = other.expect('PATCH', path, 200, {'name': 'Owned renamed'}, headers).json()
        e.require(changed == repeat, 'Command replay diverged')
        self.eventually(f"""SELECT count(*)=1 FROM taska.outbox_events
                     WHERE tenant_id='{second}' AND event_type='TenantRenamed' AND status='PUBLISHED'""",
                        'Second tenant did not make progress')
        self.eventually(f"""SELECT status='PUBLISHED' AND work_epoch>40 FROM taska.outbox_events
                      WHERE id='{oldest}' AND tenant_id='{first}'""", 'Expired lease did not recover')
        e.require(self.sql('tenant_db', f"""
            SELECT count(*)<32 FROM taska.outbox_events WHERE tenant_id='{first}'
              AND published_at<=(SELECT published_at FROM taska.outbox_events WHERE tenant_id='{second}'
                                  AND event_type='TenantRenamed')
        """).strip() == 't', 'Second tenant starved behind the entire backlog')
        events = self.kafka_created_events('native.tenant.events', 'OwnedWork')
        recovered = [row for row in events if row['id'] == oldest]
        e.require(recovered and all(row['tenantId'] == first and row['scopeId'] == first
                  and row['producerService'] == 'tenant-service' and row['payload']['purpose'] == 'OUTBOX'
                  and row['payload']['eventId'] == row['id'] and 'owned-never-export' not in str(row)
                  for row in events), 'Kafka event reference lost origin or leaked source data')
        renamed = self.kafka_created_events('native.tenant.events', 'TenantRenamed')
        e.require(len({row['id'] for row in renamed if row['tenantId'] == second}) == 1,
                  'Replay introduced another event ID')
        self.broker_outage(second)
        return {'brokerRecovery': 'PASS', 'fairOutbox': 'PASS', 'expiredLeaseRecovery': 'PASS', 'tenantIdentity': 'PASS',
                'oneLogicalEffect': 'PASS', 'referencePrivacy': 'PASS'}


if __name__ == '__main__':
    t.main(scenario='tenant-work-fairness', local_cls=TenantWorkLocal)
