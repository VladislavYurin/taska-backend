"""TAS-581. Run selected local first-increment scenarios on one fresh backend build."""
import argparse
from contextlib import redirect_stderr, redirect_stdout
import hashlib
import io
import json
from pathlib import Path
import sys
import time

import e2e as e
import trusted_rpc_e2e as trusted
from account_avatar_e2e import AccountAvatarLocal
from account_profile_e2e import AccountProfileLocal, profile_store
from admin_audit_e2e import AdminAuditLocal
from admin_read_scope_e2e import AdminReadLocal
from attachment_lifecycle_e2e import AttachmentLifecycleLocal
from attachment_upload_e2e import AttachmentUploadLocal
from global_accounts_e2e import GlobalAccountsLocal
from issue_acl_e2e import IssueAclLocal
from issue_links_e2e import IssueLinksLocal
from issue_metadata_e2e import IssueMetadataLocal
from issue_queries_e2e import IssueQueriesLocal
from issue_subresources_e2e import IssueSubresourcesLocal
from notification_delivery_e2e import NotificationDeliveryLocal
from notification_inbox_e2e import NotificationInboxLocal
from project_acl_e2e import ProjectAclLocal
from project_lifecycle_e2e import ProjectLifecycleLocal
from workflow_acl_e2e import WorkflowAclLocal

ROOT = Path(__file__).resolve().parents[2]
# A marker from each real scenarios() body, independent of the runner's own PASS.
SCENARIOS = {
    'account-profile': (AccountProfileLocal, 'globalProfileAcrossCompanies'),
    'account-avatar': (AccountAvatarLocal, 'deleteAndCleanup'),
    'project-acl': (ProjectAclLocal, 'nativeProjectCrudAcl'),
    'project-lifecycle': (ProjectLifecycleLocal, 'quotaAndHistoryPreserved'),
    'workflow-acl': (WorkflowAclLocal, 'nativeWorkflowRest'),
    'issue-acl': (IssueAclLocal, 'quotaAndVersionRefusalStatePreserved'),
    'issue-queries': (IssueQueriesLocal, 'boardCursor'),
    'issue-links': (IssueLinksLocal, 'bothEndpointIsolation'),
    'issue-metadata': (IssueMetadataLocal, 'publicLabelsAndWatchers'),
    'issue-subresources': (IssueSubresourcesLocal, 'atomicReplayAndTotals'),
    'attachment-upload': (AttachmentUploadLocal, 'publicRestSignedPutConfirm'),
    'attachment-lifecycle': (AttachmentLifecycleLocal, 'liveStreamRevocation'),
    'notification-inbox': (NotificationInboxLocal, 'tenantInboxAndReadAll'),
    'notification-delivery': (NotificationDeliveryLocal, 'workerPurposeBoundary'),
    'global-accounts': (GlobalAccountsLocal, 'rolesAndLastAdmin'),
    'admin-read-scope': (AdminReadLocal, 'rowFilterCountRls'),
    'admin-audit': (AdminAuditLocal, 'safeAuditPair'),
}


def check_source(source):
    if source['dirty'] or e.source(ROOT) != source:
        raise e.Invalid('Checkout changed')


def hashes(modules, start=0):
    result = {}
    for module in modules:
        path = e.packaged_jar(ROOT, module)
        if path.resolve() != path or not path.is_file() or path.stat().st_mtime_ns < start:
            raise e.Invalid('Expected fresh packaged JAR')
        digest = hashlib.sha256()
        with path.open('rb') as stream:
            for chunk in iter(lambda: stream.read(1024 * 1024), b''):
                digest.update(chunk)
        result[module] = digest.hexdigest()
    return result


def package(store, source, selected):
    modules = sorted({module for name in selected for module in SCENARIOS[name][0].modules})
    with e.mutex(store.build_lock, wait=True):
        check_source(source)
        # Preserve the reactor root's target/harness-e2e, its ownership key and locks.
        start = time.time_ns()
        e.run_command(['./mvnw', '-B', '-ntp', '-pl', ','.join([*modules, '!:taska-parent']),
                       '-am', 'clean', 'package', '-DskipTests'], ROOT, 1800)
        check_source(source)
        return hashes(modules, start)


def run_one(result, store, source, jars):
    name = result['scenario']
    case, marker = SCENARIOS[name]
    progress = sys.stderr
    expected = {module: jars[module] for module in case.modules}

    class CheckedLocal(case):
        skip_package = True

        def __init__(self, root, registry, state):
            super().__init__(root, registry, state)
            result['runId'] = state['runId']
            print(name, state['runId'], file=progress, flush=True)

        def configure_service(self, name, env, props):
            super().configure_service(name, env, props)
            # Each scenario boots several short-lived JVMs. Match the MCP smoke profile.
            options = env.get('JAVA_TOOL_OPTIONS', '')
            if '-XX:TieredStopAtLevel=' not in options:
                env['JAVA_TOOL_OPTIONS'] = (options + ' -XX:TieredStopAtLevel=1').strip()

        def start_applications(self):
            if self.state['jarRevisions'] != expected:
                raise e.Invalid('Unexpected JAR copy')
            check_source(source)
            super().start_applications()

        def scenarios(self):
            before = e.ASSERTIONS
            evidence = super().scenarios()
            result['assertions'] = e.ASSERTIONS - before
            if (result['assertions'] <= 0 or evidence.get(marker) != 'PASS'
                    or any(value in ('SKIP', 'SKIPPED', 'PARTIAL', 'FAIL', 'BLOCKED') for value in evidence.values())):
                raise e.Failure('Missing scenario checks')
            return evidence

    check_source(source)
    try:
        # The original runner owns provisioning, signed state and cleanup. Raw diagnostics stay private.
        with redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
            trusted.main(scenario=name, local_cls=CheckedLocal, store_factory=lambda root: store, argv=[])
    finally:
        if 'runId' in result:
            path = store.path(result['runId'])
            state = store.load(path)
            if (state['tier'] != 'local' or state['environment'] != 'isolated-trusted-rpc'
                    or state['cleanupStatus'] != 'PASS' or state['resources'] or state['pendingWrites']):
                raise e.Failure('Unconfirmed cleanup')
            result['cleanup'] = 'PASS'
    if not result.get('assertions') or result.get('cleanup') != 'PASS':
        raise e.Failure('No run')
    report = json.loads(e.secure_file(path.parent / 'trusted-rpc-report.json').read_bytes())
    if (report['scenario'] != name or report['status'] != 'PASS' or report['cleanup'] != 'PASS'
            or report['source'] != source or report.get(marker) != 'PASS'
            or report['jars'] != expected or state['jarRevisions'] != expected):
        raise e.Failure('Unconfirmed run')
    check_source(source)
    result['status'] = 'PASS'


def execute(selected):
    report = {'status': 'FAIL', 'selected': selected, 'results': [], 'phase': 'source'}
    try:
        if not selected:
            raise e.Invalid('Empty suite')
        source = report['source'] = e.source(ROOT)
        check_source(source)
        store = e.StateStore(ROOT)
        with e.mutex(store.directory / '.first-increment-lock'):
            report['phase'] = 'package'
            jars = report['jars'] = package(store, source, selected)
            report['phase'] = 'scenario'
            for name in selected:
                result = {'scenario': name, 'status': 'FAIL', 'cleanup': 'UNCONFIRMED'}
                report['results'].append(result)
                run_one(result, profile_store(ROOT) if name.startswith('account-') else store, source, jars)
                print(name + ' PASS', file=sys.stderr, flush=True)
            report['phase'] = 'verify'
            if hashes(jars) != jars:
                raise e.Invalid('Build changed')
            check_source(source)
        report.update(status='PASS', phase='complete')
    except (Exception, KeyboardInterrupt, SystemExit) as exc:
        report['error'] = type(exc).__name__
    return report


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    options = parser.add_mutually_exclusive_group()
    options.add_argument('--list', action='store_true')
    options.add_argument('--scenario', choices=SCENARIOS, action='append')
    args = parser.parse_args(argv)
    if args.list:
        print(json.dumps({'scenarios': list(SCENARIOS)}))
        return 0
    selected = args.scenario or list(SCENARIOS)
    if len(set(selected)) != len(selected):
        parser.error('Duplicate scenario')
    report = execute(selected)
    print(json.dumps(report, sort_keys=True))
    return 0 if report['status'] == 'PASS' else 1


if __name__ == '__main__':
    sys.exit(main())
