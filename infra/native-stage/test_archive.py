"""Simulate stopped volumes and failed reads. Use real tar, gzip and checksum tools."""
import os
from pathlib import Path
import subprocess
import tempfile
import unittest


class ArchiveTest(unittest.TestCase):
    def test_interruption_retry_and_same_day_rollback(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            script = Path(__file__).with_name('archive.sh').read_text()
            script = script.replace('/srv/taska-archive', str(root / 'backups'))
            docker = root / 'docker'
            docker.write_text("""#!/bin/sh
set -eu
case "$1" in
  volume) test "$2" = inspect && test "$3" != "${MISSING:-}" ;;
  ps) exit 0 ;;
  run) case "$*" in *pg_issue_data*) [ -z "${INTERRUPT:-}" ] || exit 1 ;; esac
       tar cf - -C "$DB" . | gzip ;;
  *) exit 2 ;;
esac
""")
            docker.chmod(0o700)
            db = root / 'db'
            (db / 'global').mkdir(parents=True)
            (db / 'PG_VERSION').write_text('16')
            data = db / 'global/pg_control'
            data.write_text('classic')

            def run(mode, **env):
                return subprocess.run(['sh', '-c', script, 'archive.sh', mode], capture_output=True,
                                      env=dict(env, PATH=tmp + ':' + os.environ['PATH'], DB=str(db)))

            self.assertNotEqual(0, run('classic', MISSING='taska-backend-ocrjz9_pg_auth_data').returncode)
            self.assertFalse((root / 'backups').exists())
            self.assertNotEqual(0, run('classic', INTERRUPT='yes').returncode)
            self.assertFalse(list((root / 'backups').glob('*/SHA256SUMS')))
            result = run('classic')
            self.assertEqual(0, result.returncode, result.stderr)
            classic = next((root / 'backups').glob('*classic*/SHA256SUMS')).parent
            before = {p.name: p.read_bytes() for p in classic.iterdir()}
            self.assertEqual(8, len(before))
            data.write_text('native')
            result = run('native')
            self.assertEqual(0, result.returncode, result.stderr)
            self.assertEqual(9, len(list((root / 'backups').glob('*native*/*.tgz'))))
            self.assertEqual(before, {p.name: p.read_bytes() for p in classic.iterdir()})
            subprocess.run(['tar', 'xzf', str(classic / 'pg_auth_data.tgz'), '-C', str(db)], check=True)
            self.assertEqual('classic', data.read_text())
