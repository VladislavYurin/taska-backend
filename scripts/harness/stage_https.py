"""Read-only public checks for the GitHub-hosted stage runner. No deployment credentials."""
import http.client
import json
import time
from pathlib import Path

HOST = 'api.taska.ozero.dev'
CONTRACT = Path(__file__).resolve().parents[2] / 'api-gateway/src/main/resources/static/openapi.yml'
LIMIT = 8 * 1024 * 1024


class ProbeError(Exception):
    pass


def fetch(path):
    connection = http.client.HTTPSConnection(HOST, timeout=10)
    try:
        connection.request('GET', path)
        response = connection.getresponse()
        if response.status != 200:  # Never follow redirects, even to another HTTPS host.
            raise ProbeError(f'HTTP {response.status}')
        body = response.read(LIMIT + 1)
        if len(body) > LIMIT:
            raise ProbeError('oversized response')
        return body
    finally:
        connection.close()


def check(path, expected):
    try:
        body = fetch(path)
        if path == '/openapi.yml':
            return 'OK' if body == expected else 'contract mismatch'
        document = json.loads(body)
        if not isinstance(document, dict):
            return 'invalid JSON object'
        if path == '/actuator/health':
            return 'OK' if document.get('status') == 'UP' else 'not UP'
        paths = document.get('paths')
        if (isinstance(document.get('openapi'), str) and document['openapi'].startswith('3.')
                and isinstance(paths, dict) and paths):
            return 'OK'
        return 'invalid OpenAPI document'
    except ProbeError as error:
        return str(error)
    except (OSError, http.client.HTTPException, ValueError) as error:
        # Never print a server-supplied reason, exception message or response body.
        return type(error).__name__


def main():
    expected = CONTRACT.read_bytes()
    pending = ['/openapi.yml', '/v3/api-docs', '/actuator/health']
    for attempt in range(1, 7):
        failed = []
        for path in pending:
            result = check(path, expected)
            print(f'Attempt {attempt}: GET {path} {result}', flush=True)
            if result != 'OK':
                failed.append(path)
        if not failed:
            return 0
        pending = failed
        if attempt < 6:
            time.sleep(10)
    print("Stage checks failed: " + ", ".join(pending))
    return 1


if __name__ == '__main__':
    raise SystemExit(main())
