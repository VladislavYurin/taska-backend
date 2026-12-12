"""TAS-520. Isolated signed retention path with an owned closed offboarding fixture."""
import time
import uuid

import e2e as e
import trusted_rpc_e2e as t
from admin_read_scope_e2e import AdminReadLocal


class RetentionLocal(AdminReadLocal):
    def configure_service(self, name, env, props):
        super().configure_service(name, env, props)
        props['taska.retention.poll-interval'] = 'PT2S'
        for service in ('auth-service', 'admin-service', 'tenant-service'):
            props['taska.domain.' + service + '.port'] = '9090'

    def prepare_extra_databases(self):
        super().prepare_extra_databases()
        for issuer, audience, method, action, scope in (
                ('auth-service', 'tenant-service', 'RetentionControlService/Process',
                 'processRetentionStep', 'retention:process'),
                ('tenant-service', 'admin-service', 'RetentionAuditService/Append',
                 'appendRetentionReceipt', 'retention:audit')):
            self.edge(issuer, audience, 'ru.taska.b2b.v1.' + method, action,
                      ['SERVICE'], [scope], 'RETENTION', 'NONE')
            self.snapshot['edges'][-1]['serviceIdentities'] = [issuer]
        self.refresh()

    def await_condition(self, db, sql, scope):
        deadline = time.monotonic() + 70
        while time.monotonic() < deadline:
            if self.sql(db, sql).strip() == 't':
                return
            time.sleep(2)
        raise e.Blocked(scope + ' did not converge')

    def scenarios(self):
        self.seed()
        actor = self.user('retention-admin@harness.invalid', 'GLOBAL_ADMIN')
        admin = self.web_client(actor, assurance='ADMIN_EMAIL_MFA')
        t.wait_protected_read(admin, '/api/v1/tenants', 200)
        subject = self.user('retention-subject@harness.invalid')
        other = self.user('retention-other@harness.invalid')
        operation, hold = str(uuid.uuid4()), str(uuid.uuid4())
        self.sql('tenant_db', f"""
            INSERT INTO taska.account_offboarding(user_id,operation_id,state)
                VALUES ('{subject}','{operation}','COMPLETED');
            INSERT INTO taska.retention_holds(id,subject_kind,subject_id,owner_service,reason_code,policy_version,
                    created_by,case_id,record_refs,legal_basis,case_owner_ref,review_at)
                VALUES ('{hold}','ACCOUNT','{subject}','auth-service','CLAIM',1,'{actor}','{operation}',
                    '[{{"dataset":"deleted_account_profile","recordId":"{subject}"}}]',ARRAY['GDPR_17'],
                    'owned-case',now()+interval '1 day');
            """)
        self.sql('auth_db', f"""
            UPDATE taska.users SET status='BLOCKED',account_deleted_at=now()-interval '31 days'
                WHERE id='{subject}';
            INSERT INTO taska.account_deletion_operations(id,user_id,session_id,challenge_id,state,steps,
                   key_id,created_at,updated_at,access_closed_at,proof_expires_at)
                SELECT '{operation}',id,gen_random_uuid(),gen_random_uuid(),'ANONYMIZING','{{"access":"CLOSED"}}',
                   'owned',now(),now(),account_deleted_at,now() FROM taska.users WHERE id='{subject}';
            """)
        self.await_condition('auth_db', f"""
            SELECT retention_snapshot->>'reason'='LEGAL_HOLD' AND retention_applied_at IS NULL
            FROM taska.account_deletion_operations WHERE id='{operation}';
            """, 'Scoped hold')
        headers = {'X-Admin-Scope': 'PLATFORM'}
        admin.expect('GET', '/api/v1/readonly/auth/users/' + subject, 404, headers=headers)
        self.sql('tenant_db', f"""
            UPDATE taska.retention_holds SET state='RESOLVED',resolved_by='{actor}' WHERE id='{hold}';
            """)
        # Advance only this owned local worker lease. Do not shift the original deadline.
        self.sql('auth_db', f"""
            UPDATE taska.account_deletion_operations SET retention_next_at=now() WHERE id='{operation}';
            """)
        self.await_condition('auth_db', f"""
            SELECT retention_confirmed_at IS NOT NULL AND retention_applied_at IS NOT NULL
            FROM taska.account_deletion_operations WHERE id='{operation}';
            """, 'Profile anonymization and confirmation')
        self.await_condition('admin_db', f"""
            SELECT count(*)=4 AND count(DISTINCT action)=4 AND bool_and(details_json::text NOT LIKE '%@%')
            FROM taska.admin_audit_log WHERE case_id='{operation}' AND action IN
             ('RETENTION_HOLD','RETENTION_RELEASE','RETENTION_DECISION','RETENTION_APPLIED');
            """, 'Audit receipts')
        result = self.sql('auth_db', f"""
            SELECT count(*)=2 FROM taska.users WHERE (id='{subject}' AND account_deleted_at IS NOT NULL
              AND status='BLOCKED' AND profile_version=2 AND email LIKE '%@deleted.invalid')
              OR (id='{other}' AND status='ACTIVE' AND profile_version=1);
            """)
        e.require(result.strip() == 't', 'Wrong profile or duplicate update')
        return {'holdAndRelease': 'PASS', 'privacy': 'PASS', 'ownerCheckpoint': 'PASS',
                'immutableReceipts': 'PASS', 'scope': 'Owned local tombstone, completed offboarding fixture. No archive delivery.'}


if __name__ == '__main__':
    t.main(scenario='retention-policy', local_cls=RetentionLocal)
