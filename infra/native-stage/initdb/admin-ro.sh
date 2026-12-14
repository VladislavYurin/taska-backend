#!/bin/sh
# Runs separately from postgres initdb, so an existing volume is repaired too.
# admin-service itself runs Liquibase on admin-db. Create every login before
# waiting for any schema, and never make admin-service wait for this job.
set -eu
export PGCONNECT_TIMEOUT=5
configure() {
    service=$1
    upper=$(printf '%s' "$service" | tr '[:lower:]' '[:upper:]')
    PGHOST="$service-db"
    PGDATABASE=$(printenv "${upper}_DB_NAME")
    reader=$(printenv "ADMIN_RO_${upper}_R2DBC_USERNAME")
    password=$(printenv "ADMIN_RO_${upper}_R2DBC_PASSWORD")
    export PGHOST PGDATABASE
    case "$reader" in
        "admin_ro_$service"|"admin_ro_${service}_db") ;;
        *) echo "Unexpected admin reader name for $service" >&2; exit 1 ;;
    esac
    [ -n "$password" ] && [ "$reader" != "$PGUSER" ] || exit 1

    # Wait for the final TCP server, not the temporary Unix-socket init server.
    until pg_isready -q; do
        [ "$(date +%s)" -lt "$deadline" ] || exit 1
        sleep 2
    done
    # psql reads the secret from the environment, never argv. Do not log a
    # password-bearing statement on either side, including on SQL errors.
    READER_PASSWORD="$password" psql -Xq -v ON_ERROR_STOP=1 -v reader="$reader" <<'SQL'
BEGIN;
SET LOCAL search_path = pg_catalog;
SET LOCAL log_statement = 'none';
SET LOCAL log_min_error_statement = 'panic';
\getenv pw READER_PASSWORD
SELECT format('CREATE ROLE %I LOGIN NOINHERIT', :'reader')
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname=:'reader') \gexec
SELECT NOT (rolsuper OR rolcreatedb OR rolcreaterole OR rolreplication OR rolbypassrls
            OR NOT rolcanlogin OR EXISTS (SELECT FROM pg_auth_members WHERE member=r.oid OR roleid=r.oid))
       AS safe FROM pg_roles r WHERE rolname=:'reader' \gset
\if :safe
ALTER ROLE :"reader" PASSWORD :'pw';
GRANT CONNECT ON DATABASE :"DBNAME" TO :"reader";
\else
DO $$ BEGIN RAISE EXCEPTION 'Unsafe existing admin reader'; END $$;
\endif
COMMIT;
SQL
}

grant_reads() {
    service=$1
    upper=$(printf '%s' "$service" | tr '[:lower:]' '[:upper:]')
    PGHOST="$service-db"
    PGDATABASE=$(printenv "${upper}_DB_NAME")
    reader=$(printenv "ADMIN_RO_${upper}_R2DBC_USERNAME")
    export PGHOST PGDATABASE
    # Tenant-storage roles normally come from initdb, before the TCP listener.
    # Check explicitly on reused volumes too. Auth/admin migrate as the operator.
    until [ "$(psql -XAtq -v ON_ERROR_STOP=1 -v svc="$service" <<'SQL'
SELECT 1 WHERE to_regnamespace('taska') IS NOT NULL
AND (:'svc' IN ('auth', 'admin')
     OR (to_regrole('taska_' || :'svc' || '_migrator') IS NOT NULL
         AND to_regrole('taska_' || :'svc' || '_deployer') IS NOT NULL));
SQL
)" = 1 ]; do
        [ "$(date +%s)" -lt "$deadline" ] || { echo "Missing schema or migration roles in $service" >&2; exit 1; }
        sleep 2
    done
    # Only the schema mapped by admin-service. No grants on Liquibase,
    # no sequence access, no BYPASSRLS. Install defaults before the catch-up.
    psql -Xq -v ON_ERROR_STOP=1 -v reader="$reader" -v svc="$service" <<'SQL'
SET search_path = pg_catalog;
GRANT USAGE ON SCHEMA taska TO :"reader";
SELECT format('ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA taska GRANT SELECT ON TABLES TO %I',
              rolname, :'reader')
FROM pg_roles WHERE rolname IN (current_user, 'taska_' || :'svc' || '_migrator',
                                 'taska_' || :'svc' || '_deployer')
   OR oid = (SELECT nspowner FROM pg_namespace WHERE nspname='taska') \gexec
GRANT SELECT ON ALL TABLES IN SCHEMA taska TO :"reader";
SQL
    echo "$service: admin reader ready"
}

deadline=$(($(date +%s) + 600))
services='auth project issue workflow notification admin'
for db in $services; do configure "$db"; done
for db in $services; do grant_reads "$db"; done
