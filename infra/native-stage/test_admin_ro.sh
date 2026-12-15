#!/bin/sh
# Run only in a disposable postgres:16 container (see README).
set -eu
[ "${TAS561_DISPOSABLE:-}" = yes ] && [ ! -e "$PGDATA/PG_VERSION" ] || exit 1
export POSTGRES_PASSWORD="$(head -c 24 /dev/urandom | base64)"
export POSTGRES_INITDB_ARGS='--auth-host=scram-sha-256'
export PGPASSWORD="$POSTGRES_PASSWORD" PGUSER=postgres PGHOST=127.0.0.1
docker-entrypoint.sh postgres > /tmp/pg.log 2>&1 &
pid=$!
trap 'kill "$pid" 2>/dev/null || true' EXIT
for i in $(seq 1 60); do if pg_isready -q; then break; fi; sleep 1; done
sql() { psql -XqAt -v ON_ERROR_STOP=1 -d "$1" -c "$2"; }
roles() { sh /src/initdb/admin-ro.sh roles; }
grants() { sh /src/initdb/admin-ro.sh grants; }
secret="$(head -c 20 /dev/urandom | base64)'\$ !"
export TASKA_NATIVE_APP_DB_PASSWORD="$(head -c 20 /dev/urandom | base64)"
export TASKA_NATIVE_DEPLOY_DB_PASSWORD="$(head -c 20 /dev/urandom | base64)"
alice=11111111-1111-4111-8111-111111111111
bob=22222222-2222-4222-8222-222222222222

# Use the repository's migration guards, including the deployer -> migrator
# role switch. Exercise both the original and v2 templates.
guard() {
    templates=/opt/taska/templates
    case "$1" in issue|notification) templates="$templates/v2" ;; esac
    PGUSER="taska_${1}_deployer" PGPASSWORD="$TASKA_NATIVE_DEPLOY_DB_PASSWORD" \
        psql -XqAt -v ON_ERROR_STOP=1 -d "${1}_db" -v service="$1" -v schema=taska \
            -v table="$2" -v tenant_column=tenant_id -v app_access=read_write \
            -c "SET ROLE taska_${1}_migrator" -f "$templates/$3.psql" >/dev/null
}

migrate() {
    sql "${1}_db" "SET ROLE taska_${1}_migrator;
        CREATE TABLE taska.$2 (tenant_id uuid NOT NULL);
        INSERT INTO taska.$2 VALUES ('$alice'), ('$bob');"
    guard "$1" "$2" protect-table
    guard "$1" "$2" audit
}

services='auth project issue workflow notification admin'
for db in $services; do
    upper=$(echo "$db" | tr '[:lower:]' '[:upper:]')
    createdb "${db}_db"
    case "$db" in
      auth|admin)
        reader="admin_ro_$db"
        sql "${db}_db" "REVOKE CONNECT ON DATABASE ${db}_db FROM PUBLIC; CREATE SCHEMA ${db}_liquibase;" ;;
      *)
        reader="taska_${db}_admin"
        psql -XqAt -v ON_ERROR_STOP=1 -d "${db}_db" -f "/src/initdb/$db.sql" >/dev/null ;;
    esac
    export "${upper}_DB_NAME=${db}_db" "ADMIN_RO_${upper}_R2DBC_USERNAME=$reader" \
        "ADMIN_RO_${upper}_R2DBC_PASSWORD=$secret"
    sql "${db}_db" "CREATE TABLE ${db}_liquibase.log(id int)"
done

# Migration first. Project simulates an upgraded volume with the two old
# login variants and materialized + default SELECT. Workflow starts clean.
migrate project before_job
migrate workflow before_job
for legacy in admin_ro_project admin_ro_project_db; do
    sql project_db "CREATE ROLE $legacy LOGIN NOINHERIT;
        GRANT CONNECT ON DATABASE project_db TO $legacy;
        GRANT USAGE ON SCHEMA taska TO $legacy;
        GRANT SELECT ON ALL TABLES IN SCHEMA taska TO $legacy;
        ALTER DEFAULT PRIVILEGES FOR ROLE taska_project_migrator IN SCHEMA taska
            GRANT SELECT ON TABLES TO $legacy;"
done
if guard project before_job audit 2>/tmp/audit-error; then exit 1; fi
grep -q 'Unexpected table/column grantee' /tmp/audit-error
sql auth_db 'CREATE SCHEMA taska; CREATE TABLE taska.before_job(id int)'

# The login phase must finish with no admin schema. Only the platform grants
# phase can wait for admin Liquibase. Issue/notification still have no tables.
roles
guard project before_job audit
guard workflow before_job audit
for legacy in admin_ro_project admin_ro_project_db; do
    [ "$(sql project_db "SELECT has_database_privilege('$legacy',current_database(),'CONNECT')
        OR has_schema_privilege('$legacy','taska','USAGE')")" = f ]
done
grants &
job=$!
PGUSER=admin_ro_admin PGPASSWORD="$secret" sql admin_db 'SELECT 1' >/dev/null
sql admin_db 'CREATE SCHEMA taska; CREATE TABLE taska.before_job(id int)'
wait "$job"

for db in $services; do
    upper=$(echo "$db" | tr '[:lower:]' '[:upper:]')
    reader=$(printenv "ADMIN_RO_${upper}_R2DBC_USERNAME")
    case "$db" in
      auth|admin) sql "${db}_db" 'CREATE TABLE taska.after_job(id int)' ;;
      *)
        migrate "$db" after_job
        sql "${db}_db" "SET ROLE taska_${db}_migrator; CREATE TABLE taska.private_data(id int)" ;;
    esac
    (
        export PGUSER="$reader" PGPASSWORD="$secret"
        case "$db" in
          auth|admin) sql "${db}_db" 'SELECT * FROM taska.before_job, taska.after_job' ;;
          *)
            [ "$(sql "${db}_db" 'SELECT count(*) FROM taska.after_job')" = 0 ]
            for tenant in "$alice" "$bob"; do
                [ "$(sql "${db}_db" "BEGIN; SET LOCAL app.tenant_id='$tenant';
                    SELECT tenant_id FROM taska.after_job; COMMIT")" = "$tenant" ]
            done
            if sql "${db}_db" 'SELECT * FROM taska.private_data' 2>/dev/null; then exit 1; fi ;;
        esac
        for query in "DELETE FROM taska.after_job" "SELECT * FROM ${db}_liquibase.log" \
                     "CREATE TABLE taska.bad(id int)"; do
            if sql "${db}_db" "$query" 2>/dev/null; then exit 1; fi
        done
    )
done
roles
grants
for db in project issue notification workflow; do guard "$db" after_job audit; done
if ADMIN_RO_AUTH_R2DBC_USERNAME=postgres roles 2>/dev/null; then exit 1; fi
if ADMIN_RO_PROJECT_R2DBC_USERNAME=admin_ro_project roles 2>/dev/null; then exit 1; fi
for reader in admin_ro_auth taska_project_admin; do
    sql postgres "ALTER ROLE $reader BYPASSRLS"
    if roles 2>/dev/null; then exit 1; fi
    sql postgres "ALTER ROLE $reader NOBYPASSRLS"
done
PGPASSWORD="$secret" PGUSER=admin_ro_auth sql auth_db 'SELECT * FROM taska.before_job'
echo 'Admin read-only integration OK'
