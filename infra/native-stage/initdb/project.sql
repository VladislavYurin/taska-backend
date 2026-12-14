-- TAS-561: fresh project-db volume only, run by the postgres entrypoint as POSTGRES_USER.
-- Model: infra/tenant/init.sql. Passwords come from the container environment (native.env).
\set ON_ERROR_STOP on
\set service project
\set schema taska
\i /opt/taska/templates/bootstrap.psql
CREATE SCHEMA IF NOT EXISTS project_liquibase AUTHORIZATION taska_project_migrator;
DO $$ BEGIN IF (SELECT nspowner FROM pg_namespace WHERE nspname='project_liquibase') <> 'taska_project_migrator'::regrole THEN RAISE EXCEPTION 'Unexpected Liquibase schema owner'; END IF; END $$;
REVOKE ALL ON SCHEMA project_liquibase FROM PUBLIC;
\getenv app_password TASKA_NATIVE_APP_DB_PASSWORD
\getenv deploy_password TASKA_NATIVE_DEPLOY_DB_PASSWORD
ALTER ROLE taska_project_app PASSWORD :'app_password';
ALTER ROLE taska_project_deployer PASSWORD :'deploy_password';
