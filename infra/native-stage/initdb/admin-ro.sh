#!/bin/sh
# Runs separately from postgres initdb, so an existing volume is repaired too.
# The roles phase completes before tenant Liquibase runs. Only the grants phase
# waits for schemas created by auth-service and admin-service themselves.
set -eu
export PGCONNECT_TIMEOUT=5

connect() {
    service=$1
    upper=$(printf '%s' "$service" | tr '[:lower:]' '[:upper:]')
    PGHOST="$service-db"
    PGDATABASE=$(printenv "${upper}_DB_NAME")
    reader=$(printenv "ADMIN_RO_${upper}_R2DBC_USERNAME")
    export PGHOST PGDATABASE
    case "$service:$reader" in
        auth:admin_ro_auth|auth:admin_ro_auth_db|admin:admin_ro_admin|admin:admin_ro_admin_db)
            tenant=false ;;
        project:taska_project_admin|issue:taska_issue_admin|workflow:taska_workflow_admin|notification:taska_notification_admin)
            tenant=true ;;
        *) echo "Unexpected admin reader name for $service" >&2; exit 1 ;;
    esac
    [ "$reader" != "$PGUSER" ] || exit 1

    # Wait for the final TCP server, not the temporary Unix-socket init server.
    until pg_isready -q; do
        [ "$(date +%s)" -lt "$deadline" ] || exit 1
        sleep 2
    done
}

configure() {
    connect "$1"
    password=$(printenv "ADMIN_RO_${upper}_R2DBC_PASSWORD")
    [ -n "$password" ] || exit 1
    # psql reads the secret from the environment, never argv. Do not log a
    # password-bearing statement on either side, including on SQL errors.
    READER_PASSWORD="$password" psql -Xq -v ON_ERROR_STOP=1 -v reader="$reader" \
        -v svc="$service" -v tenant="$tenant" <<'SQL'
BEGIN;
SET LOCAL search_path = pg_catalog;
SET LOCAL log_statement = 'none';
SET LOCAL log_min_error_statement = 'panic';
\if :tenant
-- Only a bootstrapped database is eligible. RLS membership and SELECT come
-- exclusively from the service's migrations, even on an already migrated DB.
SELECT EXISTS (
    SELECT FROM pg_namespace WHERE nspname='taska'
      AND nspowner=to_regrole('taska_' || :'svc' || '_migrator')
      AND to_regrole('taska_' || :'svc' || '_deployer') IS NOT NULL
      AND has_database_privilege(:'reader',current_database(),'CONNECT')
      AND has_schema_privilege(:'reader',oid,'USAGE')
      AND NOT has_schema_privilege(:'reader',oid,'CREATE')
      AND NOT has_database_privilege(:'reader',current_database(),'CREATE,TEMPORARY')
) AS bootstrapped \gset
\if :bootstrapped
\else
DO $$ BEGIN RAISE EXCEPTION 'Missing or unsafe tenant bootstrap'; END $$;
\endif
\else
SELECT format('CREATE ROLE %I LOGIN NOINHERIT', :'reader')
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname=:'reader') \gexec
\endif
SELECT NOT (rolsuper OR rolcreatedb OR rolcreaterole OR rolreplication OR rolbypassrls
            OR (:'tenant'::boolean AND rolinherit)
            OR NOT rolcanlogin OR EXISTS (SELECT FROM pg_auth_members WHERE member=r.oid OR roleid=r.oid))
       AS safe FROM pg_roles r WHERE rolname=:'reader' \gset
\if :safe
\getenv pw READER_PASSWORD
ALTER ROLE :"reader" PASSWORD :'pw';
\else
DO $$ BEGIN RAISE EXCEPTION 'Unsafe existing admin reader'; END $$;
\endif
\if :tenant
-- Undo only the old stage job's service-specific grants. Keep the roles and
-- other schemas intact. Otherwise even the next CREATE TABLE fails the audit.
SELECT format('ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA taska REVOKE SELECT ON TABLES FROM %I',
              owner.rolname, legacy.rolname)
FROM pg_roles owner CROSS JOIN pg_roles legacy
WHERE owner.rolname IN (current_user, 'taska_' || :'svc' || '_migrator', 'taska_' || :'svc' || '_deployer')
  AND legacy.rolname IN ('admin_ro_' || :'svc', 'admin_ro_' || :'svc' || '_db')
  AND legacy.rolname <> current_user \gexec
SELECT format('REVOKE SELECT ON ALL TABLES IN SCHEMA taska FROM %1$I;
               REVOKE USAGE ON SCHEMA taska FROM %1$I;
               REVOKE CONNECT ON DATABASE %2$I FROM %1$I', rolname, current_database())
FROM pg_roles WHERE rolname IN ('admin_ro_' || :'svc', 'admin_ro_' || :'svc' || '_db')
  AND rolname <> current_user \gexec
\else
GRANT CONNECT ON DATABASE :"DBNAME" TO :"reader";
\endif
COMMIT;
SQL
    if [ "$tenant" = true ]; then echo "$service: admin reader ready"; fi
}

grant_reads() {
    connect "$1"
    [ "$tenant" = false ] || exit 1
    until [ "$(psql -XAtq -v ON_ERROR_STOP=1 -c "SELECT 1 WHERE to_regnamespace('taska') IS NOT NULL")" = 1 ]; do
        [ "$(date +%s)" -lt "$deadline" ] || { echo "Missing schema in $service" >&2; exit 1; }
        sleep 2
    done
    # Only the auth/admin schema mapped by admin-service. No grants on
    # Liquibase, no sequence access. Install defaults before the catch-up.
    psql -Xq -v ON_ERROR_STOP=1 -v reader="$reader" <<'SQL'
SET search_path = pg_catalog;
GRANT USAGE ON SCHEMA taska TO :"reader";
SELECT format('ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA taska GRANT SELECT ON TABLES TO %I',
              rolname, :'reader')
FROM pg_roles WHERE rolname = current_user
   OR oid = (SELECT nspowner FROM pg_namespace WHERE nspname='taska') \gexec
GRANT SELECT ON ALL TABLES IN SCHEMA taska TO :"reader";
SQL
    echo "$service: admin reader ready"
}

deadline=$(($(date +%s) + 600))
case "$1" in
    roles) for db in auth project issue workflow notification admin; do configure "$db"; done ;;
    grants) for db in auth admin; do grant_reads "$db"; done ;;
    *) exit 1 ;;
esac
