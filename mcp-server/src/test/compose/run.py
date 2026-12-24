#!/usr/bin/env python3
"""Build/run an isolated MCP E2E project. Credentials stay in ignored target with mode 0600."""
import argparse
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys

root = Path(__file__).resolve().parents[4]
parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument('--keep', action='store_true', help='Keep the successful project for external client checks')
parser.add_argument('--skip-package', action='store_true', help='Use already packaged jars from this checkout')
parser.add_argument('--jre-image', help='Optional existing Java 21 JRE image')
parser.add_argument('--cleanup', type=Path, help='Remove the isolated project recorded in state.json or old credentials.json')
args = parser.parse_args()
if not args.cleanup and sys.version_info < (3, 10):
    parser.error("MCP E2E requires Python 3.10 or newer; select a compatible interpreter")
if args.cleanup and args.cleanup.name == 'credentials.json':
    fixture = args.cleanup.resolve()
    expected_root = root / 'mcp-server/target/mcp-e2e'
    if not fixture.is_relative_to(expected_root) or fixture.name != 'credentials.json':
        parser.error('Cleanup accepts only this checkout ignored E2E credentials.json')
    data = json.loads(fixture.read_text())
    project = data['composeProject']
    compose = root / 'mcp-server/src/test/compose/compose.yml'
    if (not re.fullmatch(r'taska-mcp-it-[0-9a-f]{12}', project)
            or fixture.parent.parent != expected_root or fixture.parent.name != project
            or data['composeFile'] != str(compose)):
        parser.error('Invalid isolated project identity')
    # Compose down needs interpolation values, but removes by unique project labels only.
    env = dict(os.environ, TASKA_E2E_ROOT=str(root), TASKA_E2E_JAR_DIR=str(fixture.parent / 'jars'), TASKA_E2E_JWT_SECRET='cleanup-only', TASKA_E2E_SIGNING_SECRET='cleanup-only')
    subprocess.run(['docker', 'compose', '--env-file', '/dev/null', '-p', project, '-f', str(compose),
                    'down', '--volumes', '--remove-orphans', '--timeout', '15'], cwd=root, env=env, check=True)
    jars = fixture.parent / 'jars'
    if jars.exists():
        shutil.rmtree(jars)
else:
    sys.dont_write_bytecode = True
    sys.path.insert(0, str(root / 'scripts/harness'))
    import mcp_native_e2e
    mcp_native_e2e.run(args)
