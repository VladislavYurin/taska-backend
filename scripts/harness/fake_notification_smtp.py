"""Owned-only SMTP fixture. HTTP stats return IDs/counts. Optional owned-nonce mailbox is private and memory-only."""
import email
import email.policy
import json
import os
import secrets
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import socketserver
import threading

lock = threading.Lock()
state = {'fail': 0, 'attempts': [], 'accepted': []}
# Enabled only by an owned-run nonce; bodies never enter the public stats object.
mailbox = []
mailbox_key = os.environ.get('OWNED_MAILBOX_KEY', '')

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
                # Spring may wrap multipart/alternative inside multipart/related.
                part = message.get_body(preferencelist=('plain',))
                body = part.get_content() if part else ''
                entry = {'messageId': str(message.get('Message-ID', '')),
                         'htmlAlternative': message.get_body(preferencelist=('html',)) is not None}
                with lock:
                    state['attempts'].append(entry)
                    fail = state['fail'] > 0
                    state['fail'] = max(0, state['fail'] - 1)
                    if not fail:
                        state['accepted'].append(entry)
                        if mailbox_key:
                            mailbox.append({'messageId': entry['messageId'], 'to': str(message.get('To', '')),
                                            'subject': str(message.get('Subject', '')),
                                            'htmlAlternative': entry['htmlAlternative'],
                                            'body': body})
                            del mailbox[:-100]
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
        private = self.path == '/messages'
        if private and (not mailbox_key or not secrets.compare_digest(self.headers.get('X-Owned-Mailbox-Key', ''), mailbox_key)):
            self.send_response(403)
            self.end_headers()
            return
        with lock:
            data = json.dumps(mailbox if private else state).encode()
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
