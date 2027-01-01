"""Изолированные Linux-материалы owned RPC runner, без host bridge при работе JVM."""
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import tarfile
import tempfile
import uuid

import e2e as e


JAR_COMMAND = ('printf "%s  %s\\n" "$1" "$2" | sha256sum --status -c -; '
               'exec java -jar "$2"')


def write_archive(path, jar, identity, group):
    """Оператор владеет файлами; группа JVM читает их, но не может менять права."""
    jar, identity = Path(jar), Path(identity)
    if jar.is_symlink() or identity.is_symlink() or not jar.is_file() or not identity.is_dir():
        raise e.Invalid('Runtime source must be a regular owned fixture')
    with Path(path).open('xb') as stream:
        os.chmod(path, 0o600)
        with tarfile.open(fileobj=stream, mode='w') as archive:
            entries = [('app', None), ('run/identity', None), ('app/app.jar', jar)]
            entries += [('run/identity/' + str(p.relative_to(identity)), p)
                        for p in sorted(identity.rglob('*'))]
            for name, source in entries:
                if source is not None and (source.is_symlink()
                        or not (source.is_file() or source.is_dir())):
                    raise e.Invalid('Runtime symlinks and special files are forbidden')
                info = tarfile.TarInfo(name)
                info.uid, info.gid = 0, group
                info.mode = 0o550 if source is None or source.is_dir() else 0o440
                if source is None or source.is_dir():
                    info.type = tarfile.DIRTYPE
                    archive.addfile(info)
                else:
                    info.size = source.stat().st_size
                    with source.open('rb') as data:
                        archive.addfile(info, data)


class OwnedRuntime:
    def __init__(self, *args):
        super().__init__(*args)
        self._runtime_installed = False
        self._runtime_volumes = set()

    def configure_container(self, name, service):
        super().configure_container(name, service)
        expected = self.state['jarRevisions'].get(name, '')
        if not re.fullmatch(r'[0-9a-f]{64}', expected):
            raise e.Invalid('Missing packaged revision for runtime')
        # Anonymous volumes находятся в Linux и удаляются штатным docker rm -v.
        service['volumes'] = [v for v in service.get('volumes', [])
                              if ':' not in v or v.split(':')[1] not in ('/app/app.jar', '/run/identity')]
        service['volumes'] += ['/app', '/run/identity']
        service['user'] = str(os.getuid() or 65532) + ':' + str(os.getgid())
        service['entrypoint'] = ['sh', '-ceu']
        service['command'] = [JAR_COMMAND, 'runtime-integrity', expected, '/app/app.jar']

    def install_runtime(self):
        self.verify_daemon()
        for name in self.applications():
            if not re.fullmatch(r'[a-z][a-z0-9-]*', name):
                raise e.Invalid('Invalid runtime service name')
            container = self.compose('ps', '-a', '-q', name).strip()
            if not re.fullmatch(r'[0-9a-f]{12,64}', container):
                raise e.Invalid('Expected exactly one prepared runtime container')
            inspection = json.loads(e.run_command(['docker', 'inspect', '--format',
                '{"labels":{{json .Config.Labels}},"mounts":{{json .Mounts}}}', container], self.root))
            if (inspection['labels'].get(e.LABEL) != self.state['ownerNonce']
                    or inspection['labels'].get('com.docker.compose.project') != self.project):
                raise e.Invalid('Foreign runtime ownership')
            volumes = [m['Name'] for m in inspection['mounts']
                       if m['Type'] == 'volume' and m['Destination'] in ('/app', '/run/identity')]
            if len(volumes) != 2 or any(not re.fullmatch(r'[0-9a-f]{64}', v) for v in volumes):
                raise e.Invalid('Expected two anonymous owned runtime volumes')
            self._runtime_volumes.update(volumes)
            jar = self.dir / 'jars' / (name + '.jar')
            if hashlib.sha256(jar.read_bytes()).hexdigest() != self.state['jarRevisions'][name]:
                raise e.Invalid('Packaged bytes changed before runtime install')
            with tempfile.TemporaryDirectory(prefix='runtime-install-', dir=self.dir) as staging:
                path = Path(staging) / 'runtime.tar'
                write_archive(path, jar, self.material / name, os.getgid())
                with path.open('rb') as archive:
                    # -a назначает владельцем пользователя контейнера; обычный cp сохраняет
                    # root-владельца доставки и группу из tar. JVM не сможет вернуть себе запись.
                    result = subprocess.run(['docker', 'cp', '-', container + ':/'],
                        stdin=archive, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=120)
                if result.returncode:
                    raise e.Failure('Owned runtime delivery failed')
        self._runtime_installed = True

    def verify_runtime_permissions(self):
        """Проверить реальные права Docker, а не только метаданные исходного tar."""
        group = str(os.getgid())
        for name in self.applications():
            actual = self.compose('exec', '-T', name, 'sh', '-ceu',
                'id -u; stat -c "%u:%g:%a" /app/app.jar /run/identity '
                '/run/identity/active.signing.json').splitlines()
            e.require(len(actual) == 4 and actual[0].isdigit() and int(actual[0]) != 0
                      and actual[1:] == ['0:' + group + ':440', '0:' + group + ':550',
                                         '0:' + group + ':440'],
                      'Runtime ownership permits application mutation')

    def activate(self, name, kid):
        super().activate(name, kid)
        if not self._runtime_installed:
            return
        # Атомарная доставка новой версии — без кэширования ключа в приложении.
        material = (self.material / name / 'active.signing.json').read_text()
        self.compose('exec', '-T', '--user', '0', name, 'sh', '-ceu',
            'umask 077; cat > /run/identity/.active.next; '
            'chown 0:"$1" /run/identity/.active.next; chmod 440 /run/identity/.active.next; '
            'mv -f /run/identity/.active.next /run/identity/active.signing.json',
            'runtime-key', str(os.getgid()), input_text=material)

    def cleanup(self):
        super().cleanup()
        self.verify_daemon()
        remaining = []
        for volume in self._runtime_volumes:
            if e.run_command(['docker', 'volume', 'ls', '-q', '--filter', 'name=^' + volume + '$'],
                             self.root).strip():
                remaining.append(volume)
        if remaining:
            self.state['cleanupStatus'] = 'PARTIAL'
            self.state['resources'] = [{'kind': 'runtime-volume', 'id': v} for v in remaining]
            self.store.save(self.state)
            raise e.Failure('Owned runtime volumes remain after cleanup')

    def verify_runtime_security(self, client, tenant):
        """Те же JVM обязаны принять ротацию и закрыть запись при отзыве/утрате trust."""
        path = '/api/v1/tenants/' + tenant
        client.expect('GET', path, 200)
        before = self.counts()
        quotas = self.sql('tenant_db',
            'SELECT jsonb_agg(to_jsonb(q) ORDER BY tenant_id,resource,scope_id)::text '
            'FROM taska.quota_counters q;').strip()
        with self.lock:
            self.key('api-gateway', 'two')
        self.refresh()
        self.confirm_delivery()
        self.activate('api-gateway', 'two')
        with self.lock:
            for key in self.snapshot['keys']:
                if key['issuer'] == 'api-gateway' and key['kid'] != 'two':
                    key['revoked'] = True
        self.refresh()
        # Отзыв прежнего ключа исключает ложный PASS при недоставленной ротации.
        client.expect('GET', path, 200)
        with self.lock:
            for key in self.snapshot['keys']:
                if key['issuer'] == 'api-gateway':
                    key['revoked'] = True
        self.refresh()
        denied = client.request('POST', '/api/v1/projects',
            {'projectKey': 'REVOKED', 'name': 'Owned runtime refusal'},
            {'Idempotency-Key': str(uuid.uuid4())})
        e.require(denied.status in (401, 503), 'Revoked runtime key admitted a write')
        with self.lock:
            for key in self.snapshot['keys']:
                if key['issuer'] == 'api-gateway' and key['kid'] == 'two':
                    key['revoked'] = False
        self.refresh()
        client.expect('GET', path, 200)
        self.stop.set()
        self.refresh_thread.join(5)
        e.require(not self.refresh_thread.is_alive(), 'Trust publisher did not stop')
        (self.public / 'trust.json').unlink()
        for name in self.applications():
            self.compose('exec', '-T', '--user', '0', name, 'rm', '-f', '/run/trust/trust.json')
        client.expect('POST', '/api/v1/projects', 503,
            {'projectKey': 'OUTAGE', 'name': 'Owned runtime refusal'},
            {'Idempotency-Key': str(uuid.uuid4())})
        e.require(self.counts() == before, 'Runtime denial changed domain/outbox state')
        e.require(self.sql('tenant_db',
            'SELECT jsonb_agg(to_jsonb(q) ORDER BY tenant_id,resource,scope_id)::text '
            'FROM taska.quota_counters q;').strip() == quotas,
            'Runtime denial changed quota state')
        e.require(not self.refresh_error, 'Trust publisher failed before outage probe')
