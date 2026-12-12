import copy
import hashlib
import json
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile
import time
from types import SimpleNamespace
import unittest
import unittest.mock

import cutover
from cutover_data import ROOT, Unsafe, digest, schema_manifest, selected_data
from operator_session import Local, atomic
from test_cutover_data import identity
from test_cutover_resources import resources


class LostAcknowledgement(Local):
    def __init__(self, path, fail_after):
        super().__init__(path)
        self.fail_after = fail_after

    def commit(self, before, state, operation, step, payload):
        super().commit(before, state, operation, step, payload)
        if self.fail_after == step:
            raise TimeoutError('Lost receipt')


class CutoverTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        base = Path(directory.name)
        state, selected, ns = resources()
        state["stopped"] = dict.fromkeys(state["stopped"], False)
        self.key = secrets.token_bytes(32)
        state.update(revision=1, lab=True, environment='lab-owned', authorizedOperator=identity(), sha='5' * 40,
                     inventoryComplete=True, traffic=0, maintenance=False, selectors=selected,
                     schemas={n: v['schemaHash'] for n, v in schema_manifest().items()},
                     protectedHash=digest(selected_data(state, selected, ns)['protected']),
                     backupKeyHash=hashlib.sha256(self.key).hexdigest())
        self.original = state
        self.args = SimpleNamespace(phase='plan', run_id=ns, sha=state['sha'], operator=state['authorizedOperator'],
                                    environment=state['environment'], lab_state=base / 'lab.json',
                                    backup=base / 'backup.json', backup_key_file=base / 'key',
                                    plan_hash=None, adapter=None)
        self.lab = Local(self.args.lab_state)
        atomic(self.lab.path, state)
        self.args.backup_key_file.write_bytes(self.key)
        self.args.backup_key_file.chmod(0o600)
        plan = cutover.build(state, self.args)
        self.args.plan_hash = digest(plan)
        receipt = dict(backupId=identity(), runId=ns, sha=state['sha'], environment=state['environment'],
                       planHash=digest(plan), inventoryHash=digest(state), resourcesHash=digest(plan['manifest']['resources']),
                       schemaHash=digest(state['schemas']), readProbe=True, capturedAt=time.time()-1,
                       validUntil=time.time()+1800, databaseChecksum=digest(state['records']),
                       objectChecksum=digest(state['resources']), positionsChecksum=digest(state['generation']))
        atomic(self.args.backup, {'payload': receipt, 'signature': cutover.signed(receipt, self.key)})

    def cli(self, phase):
        a = self.args
        cmd = [sys.executable, '-B', str(ROOT/'scripts/harness.py'), 'b2b-cutover', phase,
               '--lab-state', str(a.lab_state), '--environment', a.environment, '--operator', a.operator,
               '--sha', a.sha, '--run-id', a.run_id, '--backup', str(a.backup),
               '--backup-key-file', str(a.backup_key_file), '--plan-hash', a.plan_hash]
        result = subprocess.run(cmd, capture_output=True, text=True, timeout=30)
        self.assertEqual(0, result.returncode, result.stdout[:200])
        return json.loads(result.stdout)

    def test_command_dry_run_and_repeated_apply(self):
        before = {p.name: (p.stat().st_mtime_ns, p.read_bytes()) for p in self.lab.path.parent.iterdir()}
        self.assertEqual(self.cli('plan'), self.cli('dry-run'))
        self.assertEqual(before, {p.name: (p.stat().st_mtime_ns, p.read_bytes()) for p in self.lab.path.parent.iterdir()})
        result = self.cli('apply')
        self.assertEqual(result, self.cli('verify'))
        self.assertEqual(result, self.cli('apply'))
        final = self.lab.read()
        self.assertFalse(final['maintenance'])
        self.assertEqual({'CONFIG', 'GLOBAL_ADMIN'}, {r['kind'] for r in final['records']})
        self.assertEqual(2, len(final['fixtures']))
        self.assertEqual(len(cutover.PHASES), len(result['steps']))

    def test_recover_after_every_checkpoint(self):
        for step in cutover.PHASES:
            with self.subTest(step=step):
                atomic(self.lab.path, self.original)
                self.args.phase = 'apply'
                run = cutover.run(LostAcknowledgement(self.lab.path, step), self.args)
                self.assertEqual('BLOCKED', run['status'])
                self.args.phase = 'resume'
                run = cutover.run(self.lab, self.args)
                self.assertEqual('PASS', run['status'])
                self.assertEqual([x['name'] for x in run['steps']], list(cutover.PHASES))
                self.assertEqual(self.original['revision'] + len(cutover.PHASES), self.lab.read()['revision'])

    def test_operator_inventory_signature_and_approval_drift_are_blocking(self):
        for field, value in {'operator': identity(), 'plan_hash': '0'*64, 'sha': '0'*40,
                             'environment': 'other', 'backup': None, 'run_id': identity()}.items():
            args = copy.copy(self.args)
            args.phase = 'apply'
            setattr(args, field, value)
            self.assertEqual(3, cutover.handle(args)[1])
            self.assertEqual(self.original, self.lab.read())
        self.args.phase = 'apply'
        receipt = json.loads(self.args.backup.read_bytes())
        receipt['payload']['readProbe'] = False
        atomic(self.args.backup, receipt)
        self.assertEqual(3, cutover.handle(self.args)[1])
        self.assertEqual(self.original, self.lab.read())

    def test_reject_changed_resource_and_concurrent_commit(self):
        changed = copy.deepcopy(self.original)
        changed['resources'][0]['version'] += 1
        atomic(self.lab.path, changed)
        self.args.phase = 'apply'
        self.assertEqual(3, cutover.handle(self.args)[1])
        with self.assertRaises(Unsafe):
            self.lab.commit(self.original, changed, self.args.run_id, 'maintenance', {})
        self.assertEqual(changed, self.lab.read())

    def test_failed_probe_and_tampered_checkpoint_remain_in_maintenance(self):
        self.args.phase = 'apply'
        with unittest.mock.patch.object(cutover, 'verify_live', side_effect=Unsafe('Blocked')):
            self.assertEqual(3, cutover.handle(self.args)[1])
        blocked = self.lab.read()
        self.assertTrue(blocked['maintenance'])
        self.assertTrue(all(blocked['stopped'].values()))
        blocked['cutover']['steps'][-1]['status'] = 'REWRITTEN'
        atomic(self.lab.path, blocked)
        self.args.phase = 'resume'
        self.assertEqual(3, cutover.handle(self.args)[1])
        self.assertTrue(self.lab.read()['maintenance'])
