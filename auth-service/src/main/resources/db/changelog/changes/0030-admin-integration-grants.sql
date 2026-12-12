--liquibase formatted sql
-- changeset taska:0030-admin-integration-grants splitStatements:false
CREATE TABLE taska.integration_grant_tenants (
 grant_id uuid NOT NULL REFERENCES taska.integration_grants(id) ON DELETE CASCADE,
 tenant_id uuid NOT NULL, PRIMARY KEY(grant_id,tenant_id)
);
CREATE INDEX integration_grant_tenants_lookup ON taska.integration_grant_tenants(tenant_id,grant_id);
CREATE TABLE taska.admin_integration_details (
 grant_id uuid PRIMARY KEY REFERENCES taska.integration_grants(id) ON DELETE RESTRICT,
 name varchar(100) NOT NULL CHECK(btrim(name)<>''),
 kind text NOT NULL CHECK(kind IN ('PAT','OAUTH')),
 oauth_client_id varchar(300),
 issued_auth_version bigint NOT NULL CHECK(issued_auth_version>0),
 CHECK((kind='OAUTH')=(oauth_client_id IS NOT NULL)),
 CHECK(oauth_client_id IS NULL OR btrim(oauth_client_id)<>'')
);
ALTER TABLE taska.integration_grants ADD CONSTRAINT integration_grants_accounts_scope CHECK(
 NOT ('ACCOUNT_ADMIN'=ANY(permissions)) OR (kind='ADMIN' AND scope_type='PLATFORM' AND access_level='MODIFY'));
ALTER TABLE taska.personal_access_tokens DROP CONSTRAINT personal_access_tokens_scopes_check;
ALTER TABLE taska.personal_access_tokens ADD CONSTRAINT personal_access_tokens_scopes_check CHECK(
 scopes=ARRAY['read']::text[] OR scopes=ARRAY['read','write']::text[] OR
 (integration_grant_id IS NOT NULL AND scopes=ARRAY['read','write','accounts:manage']::text[]));

CREATE TABLE taska.admin_grant_receipts (
 actor_id uuid NOT NULL, request_key uuid NOT NULL, request_digest bytea NOT NULL CHECK(length(request_digest)=32),
 action text NOT NULL, grant_id uuid NOT NULL REFERENCES taska.admin_integration_details(grant_id),
 grant_version bigint NOT NULL, created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 sealed_secret bytea, PRIMARY KEY(actor_id,request_key)
);
CREATE TABLE taska.admin_grant_audit (
 id uuid PRIMARY KEY DEFAULT gen_random_uuid(), actor_id uuid NOT NULL,
 grant_id uuid NOT NULL, grant_version bigint NOT NULL, channel text NOT NULL,
 assertion_id uuid UNIQUE, tenant_id uuid,
 action text NOT NULL, created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE taska.admin_oauth_approvals (
 grant_id uuid NOT NULL REFERENCES taska.admin_integration_details(grant_id),
 grant_version bigint NOT NULL, state_hash bytea NOT NULL UNIQUE CHECK(length(state_hash)=32),
 approved_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY(grant_id,grant_version)
);
CREATE TABLE taska.admin_oauth_credentials (
 id uuid PRIMARY KEY, authorization_id uuid NOT NULL, user_id uuid NOT NULL,
 integration_grant_id uuid NOT NULL, grant_version bigint NOT NULL, scopes text[] NOT NULL,
 expires_at timestamptz NOT NULL, revoked_at timestamptz,
 FOREIGN KEY(integration_grant_id,grant_version) REFERENCES taska.admin_oauth_approvals(grant_id,grant_version),
 FOREIGN KEY(integration_grant_id,user_id) REFERENCES taska.integration_grants(id,user_id)
);
CREATE INDEX admin_oauth_credentials_grant ON taska.admin_oauth_credentials(integration_grant_id,user_id);
