"""TAS-369. Explicit test identities, tenant schema inventory and clean-start fixtures."""
import hashlib
import json
from pathlib import Path
import re
import uuid


ROOT = Path(__file__).resolve().parents[2]
DOMAINS = ('tenant', 'billing', 'project', 'workflow', 'issue', 'notification')
# Names in the approved target model may differ from the actual owner migrations.
ALIASES = {'notification': {'notification_deliveries': 'notification_delivery_requests'},
           'issue': {'issue_type_move_receipts': 'type_migration_receipts',
                     'workflow_binding_receipts': 'type_migration_receipts'}}
# These migrations declare an inline policy instead of invoking protect-table.sql.
INLINE_TENANT_GUARDS = {
    'tenant': {'tenant_deletions', 'tenant_exports', 'tenant_deletion_steps'},
    'workflow': {'tenant_cleanup_receipts'},
    'notification': {'tenant_cleanup_receipts'},
}
USER_ROWS = {'credentials', 'refresh_tokens', 'invite_tokens', 'web_sessions', 'tenant_sessions',
             'personal_access_tokens', 'oauth_grants', 'oauth_tokens', 'signup_challenges'}
TENANT_ROWS = {'tenant_memberships', 'projects', 'project_members', 'project_settings', 'project_issue_types',
               'workflows', 'statuses', 'transitions', 'workflow_bindings', 'issues', 'issue_comments',
               'issue_links', 'issue_watchers', 'issue_attachments', 'issue_labels', 'issue_history',
               'project_labels', 'issue_worklogs', 'quota_counters', 'tenant_workflow_templates'}
PRESERVE = {'GLOBAL_ADMIN', 'SERVICE', 'CONFIG', 'CATALOG', 'SECRET', 'FINANCIAL', 'AUDIT'}


class Unsafe(ValueError):
    """Only fixed diagnostics, never the rejected values."""


def require(condition, reason):
    if not condition:
        raise Unsafe(reason)


def uid(value):
    try:
        normalized = str(uuid.UUID(value))
    except (ValueError, AttributeError, TypeError):
        raise Unsafe('UUID required') from None
    require(value == normalized and int(uuid.UUID(value)) != 0, 'Noncanonical identity')
    return normalized


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(',', ':'),
                                     allow_nan=False).encode()).hexdigest()


def changes(service):
    """Read the actual ordered native changelogs. Never apply the legacy RPC compatibility schema."""
    require(service in DOMAINS, 'Unknown domain')
    root = ROOT / (service + '-service/src/main/resources')
    common = ROOT / 'common-lib/src/main/resources'
    path = root / 'db' / ('changelog/db.changelog-master.yaml' if service in ('tenant', 'billing')
                         else service + '-tenant/changelog.json')
    for item in json.loads(path.read_text())['databaseChangeLog']:
        change = item['changeSet']
        statements = []
        for source in change['changes']:
            if 'sql' in source:
                statements.append(source['sql']['sql'])
            else:
                spec = source['sqlFile']
                file = (path.parent if spec.get('relativeToChangelogFile') else root) / spec['path']
                statements.append((file if file.is_file() else common / spec['path']).read_text())
        yield change['id'], '\n'.join(statements)


def schema_manifest():
    model = json.loads((ROOT / 'docs/b2b/schemas/target-model.json').read_text())
    out = {}
    for service in DOMAINS:
        entries = list(changes(service))
        sql = '\n'.join(text for _, text in entries)
        protected = sorted(set(re.findall(r"guard_table'\s*,\s*'([a-z0-9_]+)'", sql)))
        if service in INLINE_TENANT_GUARDS:
            direct = set(re.findall(r'CREATE\s+POLICY\s+tenant_guard\s+ON\s+taska\.(\w+)', sql, re.I))
            protected = sorted(set(protected) | (direct & INLINE_TENANT_GUARDS[service]))
            require(not (INLINE_TENANT_GUARDS[service] - set(protected)),
                    'Missing inline tenant policy')
        expected = {ALIASES.get(service, {}).get(t['name'], t['name'])
                    for t in model['existing_tables'] + model['new_tables']
                    if t['owner'] == service + '-service' and t['scope'] == 'TENANT'}
        absent = expected - set(protected)
        require(not absent, 'Unmapped tenant relation in ' + service)
        require(len(entries) == len(set(k for k, _ in entries)), 'Duplicate change ID')
        out[service] = {'schemaVersion': entries[-1][0], 'schemaHash': digest(entries),
                        'tables': protected, 'pending': sorted(absent)}
    return out


def schema_probe(service, tables):
    require(service in DOMAINS and tables and all(re.fullmatch('[a-z][a-z0-9_]+', t) for t in tables),
            'Invalid schema inventory')
    names = ','.join("'" + t + "'" for t in tables)
    direct = ','.join("'" + t + "'" for t in sorted(INLINE_TENANT_GUARDS.get(service, set()))) or "''"
    return f"""
    BEGIN READ ONLY;
    SET LOCAL ROLE taska_{service}_app;
    SET LOCAL app.tenant_id='';
    DO $check$
    DECLARE
      names text[]:=ARRAY[{names}]; name text; rel regclass; scope smallint; visible boolean;
    BEGIN
      IF EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND
                (rolsuper OR rolbypassrls OR rolcreaterole OR rolcreatedb OR rolreplication))
         OR EXISTS(SELECT 1 FROM pg_auth_members WHERE member=current_user::regrole)
      THEN RAISE EXCEPTION 'Unsafe runtime role'; END IF;
      FOREACH name IN ARRAY names LOOP
        rel:=format('taska.%I',name)::regclass;
        SELECT attnum INTO scope FROM pg_attribute WHERE attrelid=rel AND NOT attisdropped
          AND attname=CASE WHEN name='tenants' THEN 'id' ELSE 'tenant_id' END
          AND atttypid='uuid'::regtype AND attnotnull;
        IF scope IS NULL OR NOT EXISTS(SELECT 1 FROM pg_class WHERE oid=rel AND relrowsecurity
           AND relforcerowsecurity AND relowner='taska_{service}_migrator'::regrole)
          OR NOT EXISTS(SELECT 1 FROM pg_policy WHERE polrelid=rel AND polname='tenant_guard'
              AND (current_user::regrole=ANY(polroles)
                   OR (name IN ({direct}) AND 0=ANY(polroles)
                       AND has_table_privilege(rel,'SELECT')))
              AND polcmd='*'
              AND pg_get_expr(polqual,polrelid) LIKE '%app.tenant_id%'
              AND pg_get_expr(polwithcheck,polrelid) LIKE '%app.tenant_id%')
          OR EXISTS(SELECT 1 FROM pg_policy WHERE polrelid=rel AND polname<>'tenant_guard'
              AND polpermissive AND (current_user::regrole=ANY(polroles) OR 0=ANY(polroles)))
          OR NOT EXISTS(SELECT 1 FROM pg_index WHERE indrelid=rel AND indisvalid AND indisunique
              AND (indkey[0]=scope OR (indisprimary AND indnkeyatts=1)))
        THEN RAISE EXCEPTION 'Missing tenant isolation on %',name; END IF;
        IF EXISTS(SELECT 1 FROM pg_constraint fk JOIN pg_class parent ON parent.oid=fk.confrelid
           JOIN pg_attribute a ON a.attrelid=parent.oid
             AND a.attname=CASE WHEN parent.relname='tenants' THEN 'id' ELSE 'tenant_id' END
           WHERE fk.conrelid=rel AND fk.contype='f' AND parent.relname=ANY(names)
             AND (NOT fk.convalidated OR NOT EXISTS(SELECT FROM unnest(fk.conkey,fk.confkey) cols(src,dst)
                 WHERE src=scope AND dst=a.attnum)))
        THEN RAISE EXCEPTION 'Unscoped foreign key on %',name; END IF;
        IF has_table_privilege(rel,'SELECT') THEN
          EXECUTE format('SELECT EXISTS(SELECT FROM %s)',rel) INTO visible;
          IF visible THEN RAISE EXCEPTION 'Missing tenant context revealed %',name; END IF;
        END IF;
      END LOOP;
    END $check$;
    ROLLBACK;"""


def fixtures(namespace):
    """Stable identifiers. A's owner is an ordinary member in B. B has a different owner."""
    root = uuid.UUID(uid(namespace))

    def key(label):
        return str(uuid.uuid5(root, 'taska-b2b-fixture/v1/' + label))

    actor, other = key('shared'), key('other')
    result = []
    for label, owner, mode, plan in [('A', actor, 'FREE', 1), ('B', other, 'PAID', 2)]:
        members = {owner: 'TENANT_ADMIN'}
        if label == 'B':
            members[actor] = 'MEMBER'
        result.append({'id': key(label), 'label': label, 'owner': owner, 'members': members,
                       'mode': mode, 'plan': '00000000-0000-8000-8000-00000000000' + str(plan),
                       'operation': key('op-' + label), 'templateCopy': key('copy-' + label)})
    return result


def seed_statements(namespace):
    """Return insert-only statements. Mismatches fail instead of overwriting an existing identity."""
    result = {k: [] for k in ('auth', 'tenant', 'billing', 'workflow')}

    def add(service, insert, check):
        result[service].append(insert + ' ON CONFLICT DO NOTHING;\nDO $check$ BEGIN IF NOT (' + check +
                               ") THEN RAISE EXCEPTION 'Fixture drift'; END IF; END $check$;")

    for item in fixtures(namespace):
        tenant, owner, mode, plan, op, copy = (item[k] for k in ('id', 'owner', 'mode', 'plan', 'operation', 'templateCopy'))
        email = owner + '@cutover.invalid'
        add('auth', f"""INSERT INTO taska.users(id,email,display_name,status,global_role)
             VALUES('{owner}','{email}','Owned fixture','ACTIVE','USER')""",
            f"""EXISTS(SELECT FROM taska.users WHERE id='{owner}' AND email='{email}' AND global_role='USER'
                 AND status='ACTIVE')""")
        add('tenant', f"""INSERT INTO taska.tenants(id,name,owner_id,lifecycle,creation_kind,plan_version_id,
               creation_actor_id,creation_request_hash,creation_operation_id)
               VALUES('{tenant}','Owned {item["label"]}','{owner}','ACTIVE','FREE','00000000-0000-8000-8000-000000000001',
                      '{owner}',decode('{digest(item)}','hex'),'{op}')""",
            f"""EXISTS(SELECT FROM taska.tenants WHERE id='{tenant}' AND owner_id='{owner}' AND creation_operation_id='{op}'
                     AND creation_request_hash=decode('{digest(item)}','hex') AND creation_kind='FREE' AND plan_version_id='00000000-0000-8000-8000-000000000001' AND lifecycle='ACTIVE')""")
        for user, role in item['members'].items():
            add('tenant', f"""INSERT INTO taska.tenant_memberships(tenant_id,user_id,role,status)
                              VALUES('{tenant}','{user}','{role}','ACTIVE')""",
                f"""EXISTS(SELECT FROM taska.tenant_memberships WHERE tenant_id='{tenant}' AND user_id='{user}'
                          AND status='ACTIVE' AND role='{role}')""")
        for resource, used in [('SEAT', len(item['members'])), ('PROJECT', 0), ('STORAGE_BYTES', 0)]:
            add('tenant', f"""INSERT INTO taska.quota_counters(tenant_id,scope_id,resource,used)
                             VALUES('{tenant}','{tenant}','{resource}',{used})""",
                f"""EXISTS(SELECT FROM taska.quota_counters WHERE tenant_id='{tenant}' AND resource='{resource}'
                             AND scope_id='{tenant}' AND used={used} AND reserved=0)""")
        result['billing'].append(f"""DO $plan$ BEGIN IF NOT EXISTS
               (SELECT FROM taska.catalog_plan_versions WHERE id='{plan}')
               THEN RAISE EXCEPTION 'Missing catalog plan for owned fixture {mode}'; END IF; END $plan$;""")
        add('billing', f"""INSERT INTO taska.subscriptions(tenant_id,selected_plan_version_id,selected_terms_snapshot,mode)
               SELECT '{tenant}',id,to_jsonb(p),'{mode}' FROM taska.catalog_plan_versions p WHERE id='{plan}'""",
            f"""EXISTS(SELECT FROM taska.subscriptions WHERE tenant_id='{tenant}' AND mode='{mode}'
                 AND selected_plan_version_id='{plan}')""")
        add('workflow', f"""INSERT INTO taska.tenant_workflow_templates(tenant_id,id,template_id,code,version,name,
                     graph_schema_version,graph)
                SELECT '{tenant}','{copy}',id,code,version,name,graph_schema_version,graph
                  FROM taska.workflow_templates WHERE code='DEFAULT' AND published_at IS NOT NULL
                  ORDER BY version DESC LIMIT 1""",
            f"""EXISTS(SELECT FROM taska.tenant_workflow_templates WHERE tenant_id='{tenant}' AND id='{copy}'
                       AND code='DEFAULT')""")
    return {service: 'BEGIN;\n' + '\n'.join(rows) + '\nCOMMIT;' for service, rows in result.items()}


def selected_data(state, selectors, namespace):
    """Only ordinary owned test identities. Never expand an email into a selector."""
    expected = fixtures(namespace)
    protected = {value for row in expected for value in (row['id'], row['owner'], row['operation'], row['templateCopy'])}
    require(set(selectors) == {'users', 'tenants'}, 'Unexpected selector')
    users, tenants = ({uid(v) for v in selectors[k]} for k in ('users', 'tenants'))
    require(users and tenants and not users & tenants and not protected & (users | tenants), 'Invalid selection')
    selected, preserved, seen_users, seen_tenants = [], [], set(), set()
    seen = set()
    for row in state['records']:
        kind, key = row['kind'], uid(row['id'])
        require((kind, key) not in seen, 'Ambiguous row')
        seen.add((kind, key))
        item = {'id': key, 'kind': kind, 'version': row['version'], 'hash': digest(row)}
        require(type(row['version']) is int and row['version'] >= 0, 'Invalid row version')
        if kind in PRESERVE:
            require(key not in users | tenants, 'Protected selection')
            preserved.append(item)
            continue
        if key in protected:
            continue
        if kind == 'users' and key in users:
            require(row.get('role') == 'USER', 'Protected account')
            seen_users.add(key)
        elif kind == 'tenants' and key in tenants:
            require(row.get('owner') in users, 'Tenant has an unselected owner')
            seen_tenants.add(key)
        elif kind in USER_ROWS and row.get('user') in users:
            require(row.get('tenant') is None or row['tenant'] in tenants, 'Unselected tenant')
        elif kind in TENANT_ROWS and row.get('tenant') in tenants:
            require(row.get('user') is None or row['user'] in users, 'Unselected account')
        else:
            require(row.get('user') not in users and row.get('tenant') not in tenants,
                    'Unclassified dependent record')
            continue
        require(row.get('test') is True, 'Unconfirmed test resource')
        selected.append(item)
    require(users == seen_users and tenants == seen_tenants, 'Selection incomplete')
    return {'records': sorted(selected, key=digest), 'protected': sorted(preserved, key=digest)}
