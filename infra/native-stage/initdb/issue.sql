-- TAS-561: fresh issue-db volume only, run by the postgres entrypoint as POSTGRES_USER.
-- Model: infra/tenant/init.sql. Passwords come from the container environment (native.env).
\set ON_ERROR_STOP on
\set service issue
\set schema taska
\i /opt/taska/templates/bootstrap.psql
CREATE SCHEMA IF NOT EXISTS issue_liquibase AUTHORIZATION taska_issue_migrator;
DO $$ BEGIN IF (SELECT nspowner FROM pg_namespace WHERE nspname='issue_liquibase') <> 'taska_issue_migrator'::regrole THEN RAISE EXCEPTION 'Unexpected Liquibase schema owner'; END IF; END $$;
REVOKE ALL ON SCHEMA issue_liquibase FROM PUBLIC;
CREATE EXTENSION IF NOT EXISTS pg_trgm WITH SCHEMA public;
\getenv app_password TASKA_NATIVE_APP_DB_PASSWORD
\getenv deploy_password TASKA_NATIVE_DEPLOY_DB_PASSWORD
ALTER ROLE taska_issue_app PASSWORD :'app_password';
ALTER ROLE taska_issue_deployer PASSWORD :'deploy_password';
