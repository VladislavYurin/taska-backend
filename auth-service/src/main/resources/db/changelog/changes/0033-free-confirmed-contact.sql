--liquibase formatted sql
-- changeset taska:0033-free-confirmed-contact splitStatements:false
-- A FREE mailbox proof is separate from GLOBAL_ADMIN enrollment. No implicit backfill.
ALTER TABLE taska.users ADD COLUMN free_verified_contact_version bigint
    CHECK (free_verified_contact_version IS NULL OR free_verified_contact_version > 0);

CREATE FUNCTION taska.clear_free_contact_proof() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog AS $$
BEGIN
    IF NEW.email IS DISTINCT FROM OLD.email OR NEW.contact_version IS DISTINCT FROM OLD.contact_version THEN
        NEW.free_verified_contact_version := NULL;
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER clear_free_contact_proof BEFORE UPDATE OF email,contact_version ON taska.users
    FOR EACH ROW EXECUTE FUNCTION taska.clear_free_contact_proof();

-- Ordinary signup confirms the mailbox only for the version to which its token was issued.
-- Existing tokens and a token merely revoked on resend confer no proof.
ALTER TABLE taska.invite_tokens ADD COLUMN free_issued_contact_version bigint;
CREATE FUNCTION taska.bind_free_signup_contact() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog AS $$
BEGIN
    SELECT contact_version INTO NEW.free_issued_contact_version FROM taska.users
      WHERE id=NEW.user_id AND status='INVITED' AND created_via='SIGNUP' AND global_role='USER';
    RETURN NEW;
END;
$$;
CREATE TRIGGER bind_free_signup_contact BEFORE INSERT ON taska.invite_tokens
    FOR EACH ROW EXECUTE FUNCTION taska.bind_free_signup_contact();
