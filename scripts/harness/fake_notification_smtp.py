"""Owned-only SMTP fixture. HTTP returns IDs/counts, never addresses or message bodies."""
import email
import email.policy
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import socketserver
import threading

lock = threading.Lock()
state = {'fail': 0, 'attempts': [], 'accepted': []}

class SMTP(socketserver.StreamRequestHandler):
    def handle(self):
        self.wfile.write(b'220 owned-fixture ESMTP\r\n')
        while line := self.rfile.readline(8192):
            verb = line.split(b' ', 1)[0].strip().upper()
            if verb in (b'EHLO', b'HELO'):
                self.wfile.write(b'250 owned-fixture\r\n')
            elif verb == b'DATA':
                self.wfile.write(b'354 Send data\r\n')
                chunks, size = [], 0
                while chunk := self.rfile.readline(8192):
                    if chunk == b'.\r\n':
                        break
                    size += len(chunk)
                    if size > 65536:
                        return
                    chunks.append(chunk)
                message = email.message_from_bytes(b''.join(chunks), policy=email.policy.default)
                entry = {'messageId': str(message.get('Message-ID', '')), 'tenantMarker': 'Компания:' in message.get_body().get_content() if message.is_multipart() else 'Компания:' in message.get_content()}
                with lock:
                    state['attempts'].append(entry)
                    fail = state['fail'] > 0
                    state['fail'] = max(0, state['fail'] - 1)
                    if not fail:
                        state['accepted'].append(entry)
                self.wfile.write(b'451 temporary owned fixture\r\n' if fail else b'250 accepted\r\n')
            elif verb == b'QUIT':
                self.wfile.write(b'221 bye\r\n')
                return
            else:
                self.wfile.write(b'250 OK\r\n')

class HTTP(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass
    def do_GET(self):
        with lock:
            data = json.dumps(state).encode()
        self.send_response(200)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(data)))
        self.end_headers()
        self.wfile.write(data)
    def do_POST(self):
        data = json.loads(self.rfile.read(min(1024, int(self.headers.get('Content-Length', 0)))))
        with lock:
            state['fail'] = max(0, min(10, int(data.get('fail', 0))))
        self.do_GET()

if __name__ == '__main__':
    smtp = socketserver.ThreadingTCPServer(('0.0.0.0', 2525), SMTP)
    threading.Thread(target=smtp.serve_forever, daemon=True).start()
    ThreadingHTTPServer(('0.0.0.0', 8025), HTTP).serve_forever()
