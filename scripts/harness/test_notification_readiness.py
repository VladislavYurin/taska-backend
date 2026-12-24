"""Адреса read-only прогрева сверяются с каноническим REST, а не с копией URL."""
import re
from pathlib import Path
from types import SimpleNamespace
import unittest

from notification_inbox_e2e import wait_notification_dependencies


class NotificationReadinessContractTest(unittest.TestCase):
    def test_preflight_gets_match_the_gateway_contract(self):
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

        wait_notification_dependencies(SimpleNamespace(request=request),
            '11111111-1111-4111-8111-111111111111', '22222222-2222-4222-8222-222222222222')
        self.assertEqual(2, len(observed))


if __name__ == '__main__':
    unittest.main()
