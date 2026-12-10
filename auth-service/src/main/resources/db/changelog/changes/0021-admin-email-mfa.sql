--liquibase formatted sql
-- changeset taska:0021-admin-email-mfa splitStatements:false
-- comment: Явно подтверждённый адрес, одноразовые коды входа и очередь приватной доставки.
ALTER TABLE taska.users ADD COLUMN email_verified_at timestamptz;

CREATE FUNCTION taska.clear_email_verification() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.email IS DISTINCT FROM OLD.email THEN
        NEW.email_verified_at := NULL;
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER clear_email_verification BEFORE UPDATE OF email ON taska.users
    FOR EACH ROW EXECUTE FUNCTION taska.clear_email_verification();

CREATE TABLE taska.confirmation_challenges (
    id uuid PRIMARY KEY,
    user_id uuid NOT NULL REFERENCES taska.users(id) ON DELETE RESTRICT,
    purpose text NOT NULL CHECK (purpose IN ('ADMIN_LOGIN','DELETE_ACCOUNT','DELETE_TENANT','VERIFY_RECOVERY_EMAIL')),
    channel text NOT NULL CHECK (channel IN ('EMAIL','TELEGRAM')),
    target_id uuid,
    target_version bigint NOT NULL,
    contact_version bigint NOT NULL,
    attempt_id uuid NOT NULL,
    code_hash bytea NOT NULL,
    secret_ref uuid NOT NULL UNIQUE,
    event_id uuid NOT NULL UNIQUE,
    attempts smallint NOT NULL DEFAULT 0,
    max_attempts smallint NOT NULL,
    resend_count smallint NOT NULL DEFAULT 0,
    resend_keys uuid[] NOT NULL DEFAULT '{}',
    rejected_keys uuid[] NOT NULL DEFAULT '{}',
    last_sent_at timestamptz NOT NULL,
    issued_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL,
    consumed_at timestamptz,
    enqueue_after timestamptz,
    UNIQUE (user_id,purpose,attempt_id),
    CHECK (purpose <> 'ADMIN_LOGIN' OR channel = 'EMAIL'),
    CHECK (attempts BETWEEN 0 AND max_attempts AND max_attempts > 0),
    CHECK (resend_count BETWEEN 0 AND 3 AND expires_at > issued_at)
);

CREATE INDEX confirmation_challenge_user_idx ON taska.confirmation_challenges(user_id,purpose,expires_at);
CREATE INDEX confirmation_challenge_delivery_idx ON taska.confirmation_challenges(enqueue_after)
    WHERE purpose='ADMIN_LOGIN' AND enqueue_after IS NOT NULL;
