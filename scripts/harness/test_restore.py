import copy
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from cutover import signed
from cutover_data import ROOT, Unsafe, digest
from operator_session import Local, atomic
import restore
from restore_drill import fixture, identity
from test_cutover import LostAcknowledgement


class RestoreTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.args, self.state, self.doc = fixture(Path(directory.name), 'a' * 40)
        self.primary = Local(self.args.lab_state)
        self.live = self.state['tenants'][self.args.target_tenant]
        self.neighbor = next(k for k in self.state['tenants'] if k != self.args.target_tenant)

    def resign(self):
        doc, a = self.doc, self.args
        self.state['backupCatalog'][doc['id']] = digest(doc)
        atomic(self.primary.path, self.state)
        atomic(a.backup, dict(payload=doc, signature=signed(doc, a.backup_key_file.read_bytes())))

    def assert_closed(self):
        report, code = restore.handle(self.args)
        self.assertEqual('BLOCKED', report['status'])
        self.assertEqual(3, code)
        state = self.primary.read()
        target = state['tenants'][self.args.target_tenant]
        self.assertTrue(target['maintenance'])
        self.assertEqual({}, target['rows'])
        self.assertEqual(self.state['tenants'][self.neighbor], state['tenants'][self.neighbor])
        self.assertEqual(self.state['identities'], state['identities'])

    def cli(self, phase):
        a = self.args
        cmd = [sys.executable, '-B', str(ROOT/'scripts/harness.py'), 'b2b-restore', phase,
               '--lab-state', str(a.lab_state), '--environment', a.environment, '--operator', a.operator,
               '--sha', a.sha, '--run-id', a.run_id, '--backup', str(a.backup),
               '--backup-key-file', str(a.backup_key_file), '--target-tenant', a.target_tenant,
               '--backup-manifest-id', a.backup_manifest_id, '--expected-security-version', '2',
               '--expected-tombstone-version', '1']
        output = subprocess.run(cmd, capture_output=True, text=True, timeout=30)
        self.assertEqual(0, output.returncode, output.stdout[:200])
        return json.loads(output.stdout)

    def test_command_preserves_current_security_ledger_and_floor(self):
        result = self.cli('apply')
        self.assertEqual(result, self.cli('verify'))
        self.assertEqual(result, self.cli('resume'))
        self.assertEqual(result['neighborBefore'], result['neighborAfter'])
        self.assertEqual(result['identitiesBefore'], result['identitiesAfter'])
        for field in ('rpoSeconds', 'rtoSeconds'):
            self.assertGreater(result[field], 0)
        final = self.primary.read()['tenants'][self.args.target_tenant]
        self.assertEqual(self.live['security'], final['security'])
        self.assertNotEqual(self.doc['previousOwner'], final['security']['owner'])
        self.assertEqual(self.live['ledger'], final['ledger'])
        self.assertEqual(9, final['usage']['coverageUnits'])
        self.assertEqual(17, final['usage']['lifetime'])
        self.assertEqual(1, final['usage']['issues'])
        self.assertFalse(final['maintenance'])
        self.assertEqual(124, final['usage']['storageBytes'])
        self.assertEqual(self.doc['rows'], final['rows'])
        self.assertNotIn(self.doc['rows']['issues'][0]['content'], json.dumps(result))

    def test_lost_response_at_each_boundary(self):
        for step in restore.PHASES:
            with self.subTest(step=step):
                self.args.phase = 'apply'
                atomic(self.primary.path, self.state)
                with self.assertRaises(TimeoutError):
                    restore.run(LostAcknowledgement(self.primary.path, 'restore-' + step), self.args)
                self.args.phase = 'resume'
                result = restore.run(self.primary, self.args)
                self.assertEqual(result, restore.run(self.primary, self.args))
                self.assertEqual(1 + len(restore.PHASES), self.primary.read()['revision'])

    def test_missing_and_modified_object(self):
        path = self.primary.path.parent / self.doc['objects'][0]['version']
        path.unlink()
        self.assert_closed()
        path.write_bytes(b'changed')
        path.chmod(0o600)
        self.args.phase = 'resume'
        self.assert_closed()

    def test_live_guards_fail_closed(self):
        for patch in [dict(deleted=True), dict(holds=[identity()]), dict(policyVerified=False),
                      dict(restoreAllowed=False), dict(retentionPolicy='UNKNOWN'), dict(tombstoneVersion=2),
                      dict(providerReconciled=False), dict(unknownAttempts=[identity()]), dict(floorVerified=False),
                      dict(lifetimeFloor=None), dict(ledger=[]), dict(securityVerified=False),
                      dict(deletedResources=[self.doc['rows']['issues'][0]['id']]),
                      dict(security=dict(self.live['security'], activeMembers=[]))]:
            with self.subTest(fields=list(patch)):
                state = copy.deepcopy(self.state)
                state['tenants'][self.args.target_tenant].update(patch)
                atomic(self.primary.path, state)
                self.assert_closed()

    def test_missing_chunk_or_invalid_checksum(self):
        self.doc['rows']['issues'][0]['content'] = 'corrupt'
        self.resign()
        self.assert_closed()
        self.doc['rows'].pop('issue_comments')
        self.resign()
        self.assert_closed()

    def test_untrusted_or_unscoped_manifest(self):
        atomic(self.args.backup, dict(payload=self.doc, signature='forged'))
        self.assert_closed()
        self.doc['tenant'] = self.neighbor
        self.resign()
        self.assert_closed()

    def test_validly_signed_cross_tenant_and_broken_foreign_keys(self):
        row = self.doc['rows']['issues'][0]
        for tenant, parent in [(self.neighbor, row['parent']), (self.args.target_tenant, identity())]:
            row.update(tenant=tenant, parent=parent)
            self.doc['checksums']['issues'] = digest([row])
            self.resign()
            self.assert_closed()

    def test_scope_and_journal_tampering(self):
        with self.assertRaises(TimeoutError):
            restore.run(LostAcknowledgement(self.primary.path, 'restore-stage'), self.args)
        self.args.phase = 'resume'
        state = self.primary.read()
        self.args.expected_security_version = 3
        self.assert_closed()
        self.args.expected_security_version = 2
        state['restores'][self.args.run_id]['stage']['rows'].clear()
        atomic(self.primary.path, state)
        self.assert_closed()

    def test_late_provider_event_before_publish_cannot_cross_cas(self):
        tenant = self.args.target_tenant

        class ConcurrentRefund(Local):
            def commit(self, before, state, operation, step, payload):
                if step == 'restore-publish':
                    changed = self.read()
                    live = changed['tenants'][tenant]
                    live['ledger'].append(dict(live['ledger'][1], sequence=3, id=identity()))
                    live['ledgerWatermark'] += 1
                    changed['revision'] += 1
                    atomic(self.path, changed)
                super().commit(before, state, operation, step, payload)

        with self.assertRaises(Unsafe):
            restore.run(ConcurrentRefund(self.primary.path), self.args)
        self.args.phase = 'resume'
        self.assert_closed()
        self.assertEqual(3, len(self.primary.read()['tenants'][tenant]['ledger']))

    def test_late_security_change_cannot_reopen(self):
        with self.assertRaises(TimeoutError):
            restore.run(LostAcknowledgement(self.primary.path, 'restore-readiness'), self.args)
        changed = self.primary.read()
        changed['tenants'][self.args.target_tenant]['security']['version'] += 1
        atomic(self.primary.path, changed)
        self.args.phase = 'resume'
        self.assert_closed()
