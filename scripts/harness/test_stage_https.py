import contextlib
import io
import ssl
import unittest
from unittest.mock import patch

import stage_https as stage


class StageHttpsTest(unittest.TestCase):
    def setUp(self):
        client = patch.object(stage.http.client, 'HTTPSConnection')
        self.addCleanup(client.stop)
        self.client = client.start()
        self.connection = self.client.return_value
        self.response = self.connection.getresponse.return_value
        self.response.status = 200

    @patch.object(stage.time, 'sleep')
    def test_retry_gets_on_verified_origin_without_credentials(self, sleep):
        self.response.read.side_effect = [
            ssl.SSLError('private diagnostic'),
            b'{"openapi":"3.1.0","paths":{"/sample":{}}}', b'{"status":"UP"}',
            stage.CONTRACT.read_bytes(),
        ]
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            self.assertEqual(stage.main(), 0)
        self.assertNotIn('private diagnostic', output.getvalue())
        self.client.assert_called_with('api.taska.ozero.dev', timeout=10)
        self.assertEqual([call.args for call in self.connection.request.call_args_list], [
            ('GET', '/openapi.yml'), ('GET', '/v3/api-docs'),
            ('GET', '/actuator/health'), ('GET', '/openapi.yml'),
        ])
        self.assertEqual(self.connection.close.call_count, 4)
        sleep.assert_called_once_with(10)

    def test_wrong_version(self):
        self.response.read.return_value = b'old contract'
        self.assertEqual(stage.check('/openapi.yml', stage.CONTRACT.read_bytes()), 'contract mismatch')

    @patch.object(stage.time, 'sleep')
    def test_only_unhealthy_path_retried_and_reported(self, sleep):
        self.response.read.side_effect = [
            stage.CONTRACT.read_bytes(), b'{"openapi":"3.1.0","paths":{"/sample":{}}}',
        ] + [b'{"status":"DOWN","details":"private diagnostic"}'] * 6
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            self.assertEqual(stage.main(), 1)
        requests = [call.args[1] for call in self.connection.request.call_args_list]
        self.assertEqual(requests, ['/openapi.yml', '/v3/api-docs'] + ['/actuator/health'] * 6)
        self.assertEqual(sleep.call_count, 5)
        self.assertIn('Stage checks failed: /actuator/health', output.getvalue())
        self.assertNotIn('private diagnostic', output.getvalue())

    def test_refuse_redirect_or_error_without_reading_response(self):
        for status in (301, 401, 503):
            self.response.status = status
            self.assertEqual(stage.check('/openapi.yml', b''), f'HTTP {status}')
        self.response.read.assert_not_called()

    def test_reject_bad_document_or_unhealthy_gateway(self):
        for path, body in [
            ('/v3/api-docs', b'private response'), ('/v3/api-docs', b'[]'),
            ('/v3/api-docs', b'{"openapi":"3.0.0","paths":{}}'),
            ('/actuator/health', b'{"status":"DOWN"}'),
        ]:
            with self.subTest(path=path, body=body):
                self.response.read.return_value = body
                result = stage.check(path, b'')
                self.assertNotEqual(result, 'OK')
                self.assertNotIn('private response', result)
