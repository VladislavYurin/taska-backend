"""Изолированный GitHub OAuth-ответ для проверки второго фактора на собственном стеке."""
import json
import os
import secrets
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs

PROVIDER_CODE = os.environ['OWNED_MFA_PROVIDER_CODE']
ACCESS_TOKEN = secrets.token_urlsafe(32)


class Provider(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def send_json(self, value):
        body = json.dumps(value).encode()
        self.send_response(200)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        size = int(self.headers.get('Content-Length', '0'))
        if self.path != '/token' or not 0 < size <= 4096:
            return self.send_error(404)
        form = parse_qs(self.rfile.read(size).decode())
        if form.get('code') != [PROVIDER_CODE] or form.get('client_secret') != [PROVIDER_CODE]:
            return self.send_error(403)
        if form.get('grant_type') != ['authorization_code'] or not form.get('code_verifier'):
            return self.send_error(400)
        self.send_json({'access_token': ACCESS_TOKEN})

    def do_GET(self):
        if self.headers.get('Authorization') != 'Bearer ' + ACCESS_TOKEN:
            return self.send_error(403)
        if self.path == '/user':
            return self.send_json({'id': 36201, 'name': 'Администратор E2E'})
        if self.path == '/emails':
            return self.send_json([{'email': 'owned-mfa-social@harness.invalid',
                                    'primary': True, 'verified': True}])
        self.send_error(404)


if __name__ == '__main__':
    ThreadingHTTPServer(('0.0.0.0', 8090), Provider).serve_forever()
