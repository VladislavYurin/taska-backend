"""Warm only the pinned Maven Wrapper distribution before the single CI verify step."""
import json
from pathlib import Path
import subprocess
import sys
import time


def prepare(delays):
    if (not isinstance(delays, list) or len(delays) > 2
            or any(type(delay) is not int or not 1 <= delay <= 30 for delay in delays)):
        raise ValueError('Expected at most two retry delays in the range 1..30')
    for attempt in range(len(delays) + 1):
        result = subprocess.run(['./mvnw', '--version'], capture_output=True)
        if result.returncode == 0:
            return 0
        # Wrapper messages can contain repository URLs. Do not copy them to public CI.
        network = any(line.startswith((b'wget: Failed to fetch ', b'curl: Failed to fetch '))
                      for line in result.stderr.splitlines())
        if not network or attempt == len(delays):
            reason = 'distribution download' if network else 'wrapper initialization'
            print(f'Maven {reason} failed (exit {result.returncode})', file=sys.stderr)
            return result.returncode
        delay = delays[attempt]
        print(f'Maven distribution download failed, retrying in {delay}s', flush=True)
        time.sleep(delay)


if __name__ == '__main__':
    manifest = json.loads(Path(__file__).with_name('verification.json').read_text())
    sys.exit(prepare(manifest['ciMavenBootstrap']['retryDelaysSeconds']))
