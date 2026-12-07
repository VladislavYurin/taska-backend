--liquibase formatted sql
--changeset taska:oauth-0003
ALTER TABLE oauth2_authorization ADD COLUMN consent_state_sha256 varchar(64);
UPDATE oauth2_authorization
SET consent_state_sha256=encode(sha256(convert_to(state,'UTF8')),'hex')
WHERE state IS NOT NULL;
CREATE INDEX oauth_consent_digest_idx ON oauth2_authorization(consent_state_sha256)
WHERE consent_state_sha256 IS NOT NULL;
