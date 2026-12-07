--liquibase formatted sql
-- changeset taska:0018-notification-contact-version splitStatements:false
ALTER TABLE taska.users ADD COLUMN contact_version bigint NOT NULL DEFAULT 1 CHECK(contact_version>0);
CREATE FUNCTION taska.notification_contact_version() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog AS $body$
BEGIN
  NEW.contact_version := OLD.contact_version;
  IF NEW.email IS DISTINCT FROM OLD.email THEN
    IF OLD.contact_version=9223372036854775807 THEN
      RAISE EXCEPTION 'Contact version exhausted' USING ERRCODE='23514';
    END IF;
    NEW.contact_version := OLD.contact_version+1;
  END IF;
  RETURN NEW;
END $body$;
CREATE TRIGGER notification_contact_version BEFORE UPDATE ON taska.users
FOR EACH ROW EXECUTE FUNCTION taska.notification_contact_version();
