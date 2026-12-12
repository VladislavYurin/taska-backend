"""TAS-377. Inventory completeness and fresh evidence from the existing per-module CI matrix."""
import importlib.util
import json
from pathlib import Path
import re
import tempfile
import unittest

SPEC = importlib.util.spec_from_file_location('taska_gate', Path(__file__).resolve().parents[1] / 'harness.py')
h = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(h)


def operation_key(entry):
    kind = entry['kind']
    if kind == 'GRPC':
        value = entry['rpc']
    elif kind == 'REST_OPENAPI':
        value = entry['operationId']
    elif kind == 'MCP_TOOL':
        value = entry['tool']
    else:
        value = entry['method'] + ' ' + entry['path']
    return kind + ' ' + value


class TenantIsolationGate(unittest.TestCase):
    def test_inventory_and_scenarios_require_each_other(self):
        root = h.ROOT
        inventory = root / 'docs/b2b/inventory'
        groups = json.loads((root / 'scripts/harness/tenant_isolation.json').read_text())
        registry = json.loads((inventory / 'api-operations.json').read_text())
        policy = json.loads((inventory / 'access-matrix.json').read_text())
        jobs = json.loads((inventory / 'async-paths.json').read_text())
        expected = {
            'operations': [operation_key(i) for i in registry['operations']
                           if i['targetPolicy'].startswith(('TENANT', 'ADMIN_'))],
            'actions': [i['action'] for i in policy['actions']],
            'workers': [i['purpose'] for i in policy['workerPurposes']],
            'events': [i['enum'] for i in jobs['eventRegistry'] if i['scopeKind'] == 'TENANT'],
        }
        for field, selectors in expected.items():
            self.assertTrue(selectors, field)
            self.assertCountEqual(selectors, [key for domain in groups.values() for key in domain.get(field, [])], field)
        action = root / 'grpc-common-lib/src/main/java/ru/taska/capability/Action.java'
        self.assertCountEqual(expected['actions'], re.findall(r'^\s+[A-Z_]+\("([^"]+)"\)', action.read_text(), re.M))
        required = {}
        for check in h.load_manifest(root)['checks']:
            reports = check.get('reports') or {}
            for suite, methods in reports.get('requiredCases', {}).items():
                self.assertNotIn(suite, required)
                required[suite] = methods
                self.assertIn(suite, reports['selectors'])
                if suite.endswith('IT'):
                    self.assertIn('-Dtest=' + ','.join(reports['selectors']), check['argv'])
                files = list((root / check['module'] / 'src/test').rglob(suite + '.java'))
                self.assertEqual(len(files), 1, suite)
                source = files[0].read_text()
                for method in methods:
                    self.assertIn('void ' + method + '(', source, suite)
        self.assertTrue(all(g['suites'] for g in groups.values()))
        self.assertEqual({s for domain in groups.values() for s in domain['suites']}, set(required))
        self.assertIn('everyProtectedRouteChecksItsBindingAndRevocationBeforeDispatch',
                      required['TrustedGatewayContextTest'])
        self.assertIn('everyRegisteredTenantRouteRequiresCurrentAuthorityAndCompanyBeforeDispatch',
                      required['RpcContextSecurityTest'])
        self.assertIn('everyCatalogToolChecksCurrentScopeBeforeDispatch',
                      required['McpToolPolicyTest'])
        self.assertIn('everyTenantContentActionRejectsForeignAndStaleContextWithoutChangingTheOwnerView',
                      required['CapabilityEvaluatorTest'])
        self.assertIn('overlappingCompaniesUseDistinctConnectionsWithoutMixingRows',
                      required['TenantIsolationContractIntegrationTest'])

    def test_absence_failure_skip_and_stale_evidence_are_not_success(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            selections = {'directory': '.', 'selectors': ['CaseTest'], 'requiredCases': {'CaseTest': ['protectedCase']}}
            report = root / 'TEST-CaseTest.xml'

            def result(name, child=''):
                report.write_text('<testsuite name="example.CaseTest" tests="1"><testcase name="' +
                                  name + '" classname="Example">' + child + '</testcase></testsuite>')
                return h.test_reports(root, selections, {})['status']

            self.assertEqual(result('otherCase'), 'FAIL')
            # Display labels cannot certify the identity of a mandatory Java method.
            self.assertEqual(result('Friendly test label'), 'FAIL')
            self.assertEqual(result('protectedCase()'), 'PASS')
            wrong = dict(selections, selectors=['*'])
            self.assertEqual(h.test_reports(root, wrong, {})['status'], 'FAIL')
            for problem in ('skipped', 'failure', 'error'):
                self.assertEqual(result('protectedCase', '<' + problem + '/>'), 'FAIL')
            self.assertEqual(result('protectedCase(String)[1]'), 'PASS')
            before = h.snapshots(root, selections)
            self.assertEqual(h.test_reports(root, selections, before)['status'], 'FAIL')
