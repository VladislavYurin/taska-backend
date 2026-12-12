--liquibase formatted sql
--changeset taska:oauth-0004
ALTER TABLE oauth2_authorization ADD COLUMN administrative boolean NOT NULL DEFAULT false;
ALTER TABLE oauth2_authorization DROP CONSTRAINT oauth_authorization_tenant_grant_shape;
ALTER TABLE oauth2_authorization ADD CONSTRAINT oauth_authorization_tenant_grant_shape CHECK (
 (integration_grant_id IS NULL AND tenant_id IS NULL AND grant_version IS NULL AND NOT administrative)
 OR (integration_grant_id IS NOT NULL AND grant_version IS NOT NULL AND grant_version>0
     AND administrative=(tenant_id IS NULL)));
DROP INDEX oauth_authorization_integration_grant_idx;
CREATE UNIQUE INDEX oauth_authorization_integration_grant_idx ON oauth2_authorization(integration_grant_id)
 WHERE integration_grant_id IS NOT NULL AND NOT administrative;
CREATE UNIQUE INDEX oauth_authorization_admin_grant_idx ON oauth2_authorization(integration_grant_id,grant_version)
 WHERE administrative;
