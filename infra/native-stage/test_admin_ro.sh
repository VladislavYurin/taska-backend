#!/bin/sh
# Run only in a disposable postgres:16 container (see README).
set -eu
[ "${TAS561_DISPOSABLE:-}" = yes ] && [ ! -e "$PGDATA/PG_VERSION" ] || exit 1
export POSTGRES_PASSWORD="$(head -c 24 /dev/urandom | base64)"
export PGPASSWORD="$POSTGRES_PASSWORD" PGUSER=postgres PGHOST=127.0.0.1
docker-entrypoint.sh postgres > /tmp/pg.log 2>&1 &
pid=$!
trap 'kill "$pid" 2>/dev/null || true' EXIT
for i in $(seq 1 60); do if pg_isready -q; then break; fi; sleep 1; done
sql() { psql -XqAt -v ON_ERROR_STOP=1 -d "$1" -c "$2"; }
secret="$(head -c 20 /dev/urandom | base64)'\$ !"
services='auth project issue workflow notification admin'
for db in $services; do
    upper=$(echo "$db" | tr '[:lower:]' '[:upper:]')
    export "${upper}_DB_NAME=${db}_db" "ADMIN_RO_${upper}_R2DBC_USERNAME=admin_ro_$db" \
        "ADMIN_RO_${upper}_R2DBC_PASSWORD=$secret"
    createdb "${db}_db"
    sql "${db}_db" "REVOKE CONNECT ON DATABASE ${db}_db FROM PUBLIC;
        CREATE SCHEMA ${db}_liquibase; CREATE TABLE ${db}_liquibase.log(id int);"
    case "$db" in
      admin) continue ;;
      project) sql project_db 'CREATE SCHEMA taska' ;;
      auth) sql auth_db 'CREATE SCHEMA taska' ;;
      *) sql "${db}_db" "CREATE ROLE taska_${db}_migrator; CREATE ROLE taska_${db}_deployer;
          CREATE SCHEMA taska AUTHORIZATION taska_${db}_migrator;" ;;
    esac
    sql "${db}_db" "CREATE TABLE taska.before_job(id int)"
done
# Simulate admin Liquibase starting only after all readers can authenticate.
sh /src/initdb/admin-ro.sh &
job=$!
for i in $(seq 1 25); do
    if [ "$(sql postgres "SELECT count(*) FROM pg_roles WHERE rolname LIKE 'admin_ro_%'")" = 6 ]; then break; fi
    kill -0 "$job"; sleep 1
done
sql admin_db 'CREATE SCHEMA taska; CREATE TABLE taska.before_job(id int)'
sleep 3
kill -0 "$job"
sql project_db 'CREATE ROLE taska_project_migrator; CREATE ROLE taska_project_deployer;
    ALTER SCHEMA taska OWNER TO taska_project_migrator'
wait "$job"
for db in $services; do
    sql "${db}_db" 'CREATE TABLE taska.after_job(id int)'
    case "$db" in
      auth|admin) ;;
      *) sql "${db}_db" "SET ROLE taska_${db}_migrator; CREATE TABLE taska.later(id int)";
         PGPASSWORD="$secret" PGUSER="admin_ro_$db" sql "${db}_db" 'SELECT * FROM taska.later' ;;
    esac
    (
        export PGUSER="admin_ro_$db" PGPASSWORD="$secret"
        sql "${db}_db" 'SELECT * FROM taska.before_job, taska.after_job'
        for query in "INSERT INTO taska.before_job VALUES (1)" "SELECT * FROM ${db}_liquibase.log" \
                     "CREATE TABLE taska.bad(id int)"; do
            if sql "${db}_db" "$query" 2>/dev/null; then exit 1; fi
        done
    )
done
sh /src/initdb/admin-ro.sh
if ADMIN_RO_AUTH_R2DBC_USERNAME=postgres sh /src/initdb/admin-ro.sh 2>/dev/null; then exit 1; fi
sql postgres 'ALTER ROLE admin_ro_auth BYPASSRLS'
if sh /src/initdb/admin-ro.sh 2>/dev/null; then exit 1; fi
sql postgres 'ALTER ROLE admin_ro_auth NOBYPASSRLS'
PGPASSWORD="$secret" PGUSER=admin_ro_auth sql auth_db 'SELECT * FROM taska.before_job'
echo 'Admin read-only integration OK'
