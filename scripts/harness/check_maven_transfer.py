"""Exercise the prepared Maven HTTP transport using only a loopback parent POM."""
from hashlib import sha1
from http.server import BaseHTTPRequestHandler, HTTPServer
import os
from pathlib import Path
import subprocess
import tempfile
from threading import Thread
from time import monotonic
import unittest


PARENT_PATH = '/fixture/parent/1/parent-1.pom'
PARENT = b"""<project><modelVersion>4.0.0</modelVersion>
  <groupId>fixture</groupId><artifactId>parent</artifactId><version>1</version>
  <packaging>pom</packaging></project>"""
CHILD = """<project><modelVersion>4.0.0</modelVersion>
  <parent><groupId>fixture</groupId><artifactId>parent</artifactId>
    <version>1</version><relativePath/></parent>
  <artifactId>child</artifactId><packaging>pom</packaging></project>"""


class MavenTransferTest(unittest.TestCase):
    def probe(self, responses, retry_after=None):
        calls = []

        class Repository(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_GET(self):
                if self.path == PARENT_PATH:
                    calls.append(monotonic())
                    code = responses[min(len(calls), len(responses)) - 1]
                    body = PARENT if code == 200 else b''
                elif self.path == PARENT_PATH + '.sha1':
                    code, body = 200, sha1(PARENT).hexdigest().encode()
                else:
                    code, body = 404, b''
                self.send_response(code)
                if code == 429 and retry_after is not None:
                    self.send_header('Retry-After', str(retry_after))
                self.send_header('Content-Length', str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        dists = Path(os.environ['MAVEN_USER_HOME']) / 'wrapper/dists'
        mvn, = dists.glob('*/*/bin/mvn')
        with tempfile.TemporaryDirectory() as work, HTTPServer(('127.0.0.1', 0), Repository) as server:
            root = Path(work)
            (root / 'pom.xml').write_text(CHILD)
            (root / 'global.xml').write_text('<settings/>')
            (root / 'settings.xml').write_text(f"""<settings><mirrors><mirror>
              <id>fixture</id><mirrorOf>*</mirrorOf>
              <url>http://127.0.0.1:{server.server_port}/</url>
            </mirror></mirrors></settings>""")
            env = {key: os.environ[key] for key in ('PATH', 'JAVA_HOME', 'MAVEN_ARGS')}
            env.update(HOME=work, MAVEN_SKIP_RC='true',
                       MAVEN_OPTS='-XX:ActiveProcessorCount=1 -XX:TieredStopAtLevel=1 -Xmx256m')
            thread = Thread(target=server.serve_forever, args=(0.05,), daemon=True)
            thread.start()
            try:
                result = subprocess.run(
                    [str(mvn.resolve()), '-B', '-ntp', '-gs', 'global.xml', '-s', 'settings.xml',
                     '-Dmaven.repo.local=' + str(root / 'repo'), 'validate'],
                    cwd=work, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT, timeout=30)
            finally:
                server.shutdown()
                thread.join()
            self.assertEqual(len(calls), len(responses))
            self.assertEqual(result.returncode == 0, responses[-1] == 200)
            return calls

    def test_recovers_after_default_delay(self):
        first, second = self.probe([429, 200])
        self.assertGreaterEqual(second - first, 9.9)

    def test_retry_after_and_exhaustion(self):
        self.probe([429, 429, 429, 200], retry_after=0)
        self.probe([429] * 4, retry_after=0)
        self.probe([429], retry_after=61)

    def test_other_errors_are_not_retried(self):
        for status in (404, 500, 503):
            with self.subTest(status=status):
                self.probe([status])


if __name__ == '__main__':
    unittest.main()
