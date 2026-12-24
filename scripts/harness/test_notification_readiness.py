"""Адреса read-only прогрева сверяются с каноническим REST, а не с копией URL."""
import re
from pathlib import Path
from types import SimpleNamespace
import unittest

from notification_inbox_e2e import wait_notification_dependencies
from mcp_native_e2e import wait_issue_readiness


class NotificationReadinessContractTest(unittest.TestCase):
    def assert_preflight_routes(self, prepare, expected):
        spec = Path(__file__).resolve().parents[2] / 'api-gateway/src/main/resources/static/openapi.yml'
        routes, current = {}, None
        for line in spec.read_text().splitlines():
            if line.startswith('  /') and line.endswith(':'):
                current = line.strip()[:-1]
                routes[current] = set()
            elif line and not line.startswith(' '):
                current = None
            elif current and line.startswith('    ') and not line.startswith('     '):
                method = line.strip().removesuffix(':')
                if method in ('get', 'post', 'put', 'patch', 'delete'):
                    routes[current].add(method.upper())
        self.assertTrue(routes)
        observed = []

        def request(method, path):
            observed.append((method, path))
            self.assertEqual('GET', method)
            matched = []
            for template, methods in routes.items():
                parts = re.split(r'(\{[^}]+\})', template)
                pattern = ''.join('[^/]+' if part.startswith('{') else re.escape(part) for part in parts)
                if method in methods and re.fullmatch(pattern, path):
                    matched.append(template)
            self.assertEqual(1, len(matched), 'Preflight route is absent or ambiguous in OpenAPI: ' + path)
            return SimpleNamespace(status=200)

        prepare(SimpleNamespace(request=request))
        self.assertEqual(expected, len(observed))

    def test_notification_preflight_gets_match_the_gateway_contract(self):
        self.assert_preflight_routes(lambda client: wait_notification_dependencies(client,
            '11111111-1111-4111-8111-111111111111', '22222222-2222-4222-8222-222222222222'), 2)

    def test_mcp_issue_preflight_get_matches_the_gateway_contract(self):
        self.assert_preflight_routes(lambda client: wait_issue_readiness(client,
            '22222222-2222-4222-8222-222222222222'), 1)


if __name__ == '__main__':
    unittest.main()
