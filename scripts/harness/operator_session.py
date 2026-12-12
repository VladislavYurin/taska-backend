"""Private operator transport. No endpoint, executable path or key is taken from a plan."""
import fcntl
import hashlib
import json
import os
from pathlib import Path
import stat
import subprocess
import tempfile

from cutover_data import Unsafe, digest, require


def private(path, limit=64 * 1024 * 1024):
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW), 'rb') as stream:
        mode = os.fstat(stream.fileno())
        require(mode.st_uid == os.getuid() and stat.S_ISREG(mode.st_mode)
                and mode.st_nlink == 1 and mode.st_mode & 0o077 == 0 and mode.st_size <= limit,
                'Expected a private owner-only file')
        return stream.read(limit + 1)


def atomic(path, state):
    path = Path(path)
    parent = path.parent.stat()
    require(parent.st_uid == os.getuid() and not parent.st_mode & 0o077, 'Private directory required')
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as f:
        f.write(json.dumps(state, sort_keys=True, allow_nan=False).encode())
        f.flush()
        os.fsync(f.fileno())
    try:
        os.replace(f.name, path)
        fd = os.open(path.parent, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    finally:
        Path(f.name).unlink(missing_ok=True)


class Local:
    """Only synthetic state files. File-level CAS includes concurrent inventory changes."""
    lab = True

    def __init__(self, path):
        self.path = Path(path)

    def read(self):
        state = json.loads(private(self.path))
        require(state.get('lab') is True and state['environment'].startswith('lab-'),
                'Non-lab environment requires a managed adapter')
        return state

    def commit(self, before, state, operation, step, payload):
        lock = self.path.with_name(self.path.name + '.lock')
        with os.fdopen(os.open(lock, os.O_NOFOLLOW | os.O_CREAT | os.O_RDWR, 0o600), 'r+b') as handle:
            fcntl.flock(handle, fcntl.LOCK_EX)
            require(self.read() == before and state['revision'] == before['revision'] + 1,
                    'Concurrent operator or inventory drift')
            atomic(self.path, state)


class Managed:
    """Operator-installed, pinned executable. Each request is one bounded JSON message."""
    lab = False

    def __init__(self, executable):
        path = Path(executable)
        mode = path.lstat()
        require(path.is_absolute() and stat.S_ISREG(mode.st_mode) and mode.st_uid in (0, os.getuid())
                and not mode.st_mode & 0o022 and os.access(path, os.X_OK), 'Untrusted operator adapter')
        self.path = str(path)
        self.pin = hashlib.sha256(path.read_bytes()).hexdigest()

    def request(self, request):
        require(hashlib.sha256(Path(self.path).read_bytes()).hexdigest() == self.pin, 'Adapter changed during operation')
        try:
            result = subprocess.run([self.path], input=json.dumps(request, allow_nan=False), text=True,
                                    capture_output=True, timeout=180, check=False)
        except subprocess.TimeoutExpired:
            raise TimeoutError('No authoritative response') from None
        require(not result.returncode and len(result.stdout) <= 64 * 1024 * 1024, 'Operator adapter unavailable')
        return json.loads(result.stdout)

    def read(self):
        state = self.request({'protocol': 1, 'action': 'inventory'})
        require(state.get('lab') is False and state.get('adapterHash') == self.pin, 'Inventory adapter mismatch')
        return state

    def commit(self, before, state, operation, step, payload):
        receipt = self.request({'protocol': 1, 'action': 'compare-and-apply', 'operationId': operation,
                                'step': step, 'expectedRevision': before['revision'], 'beforeHash': digest(before),
                                'idempotencyKey': digest([operation, step]), 'payload': payload,
                                'expectedState': state})
        require(receipt.get('applied') is True and receipt.get('operationId') == operation
                and receipt.get('revision') == state['revision'] and receipt.get('step') == step
                and receipt.get('stateHash') == digest(state) and self.read() == state,
                'Missing authoritative checkpoint')


def source(args):
    return Local(args.lab_state) if args.lab_state else Managed(args.adapter)


def add_source(parser):
    locations = parser.add_mutually_exclusive_group(required=True)
    locations.add_argument('--lab-state', type=Path)
    locations.add_argument('--adapter', type=Path)
    parser.add_argument('--environment', required=True)
    parser.add_argument('--sha', required=True)
    parser.add_argument('--operator', required=True)
    parser.add_argument('--run-id', required=True)
    parser.add_argument('--backup', type=Path)
    parser.add_argument('--backup-key-file', type=Path)
