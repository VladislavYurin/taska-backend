--liquibase formatted sql
-- changeset taska:0038-native-signup-mail splitStatements:false
-- A resend replaces the sole current authorization for this account.
CREATE TABLE taska.signup_mail (
    user_id uuid PRIMARY KEY REFERENCES taska.users(id) ON DELETE CASCADE,
    identity_id uuid NOT NULL UNIQUE,
    event_id uuid NOT NULL UNIQUE,
    secret_ref uuid NOT NULL UNIQUE,
    kind text NOT NULL CHECK (kind IN ('SIGNUP', 'INVITATION', 'EXISTING_ACCOUNT')),
    key_id text NOT NULL,
    contact_version bigint NOT NULL,
    auth_version bigint NOT NULL,
    expires_at timestamptz NOT NULL,
    enqueue_after timestamptz DEFAULT now()
);
CREATE INDEX signup_mail_due ON taska.signup_mail(enqueue_after) WHERE enqueue_after IS NOT NULL;
CREATE INDEX signup_mail_expiry ON taska.signup_mail(expires_at);

-- Fence a previously mailed proof as well as future delivery attempts.
CREATE FUNCTION taska.invalidate_signup_mail() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog AS $$
BEGIN
    IF NEW.email IS DISTINCT FROM OLD.email OR NEW.contact_version <> OLD.contact_version
       OR NEW.auth_version <> OLD.auth_version OR NEW.status <> OLD.status THEN
        UPDATE taska.invite_tokens t SET used_at=now()
          FROM taska.signup_mail m
         WHERE m.user_id=OLD.id AND t.user_id=m.user_id AND t.id=m.identity_id AND t.used_at IS NULL;
        DELETE FROM taska.signup_mail WHERE user_id=OLD.id;
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER invalidate_signup_mail BEFORE UPDATE OF email,contact_version,auth_version,status
    ON taska.users FOR EACH ROW EXECUTE FUNCTION taska.invalidate_signup_mail();
