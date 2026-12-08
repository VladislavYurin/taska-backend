--liquibase formatted sql
-- changeset taska:0021-email-change-outbox-binding splitStatements:false
-- Preserve the existing transactional trigger and its legacy consumers. The new
-- owner command binds an opaque event UUID; its payload contains no destination.
CREATE OR REPLACE FUNCTION taska.publish_user_email_changed() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog AS $body$
DECLARE
    bound_id text := nullif(current_setting('taska.email_change_event_id',true),'');
BEGIN
    IF OLD.email IS DISTINCT FROM NEW.email AND taska.valid_notification_email(NEW.email) THEN
        IF bound_id IS NULL THEN
            INSERT INTO taska.outbox_events(aggregate_type,aggregate_id,event_type,payload,request_id)
            VALUES ('user',NEW.id,'UserEmailChanged',jsonb_build_object('userId',NEW.id,'email',NEW.email),'TAS-391-email-change');
        ELSE
            INSERT INTO taska.outbox_events(id,aggregate_type,aggregate_id,event_type,payload,request_id,created_at)
            VALUES (bound_id::uuid,'User',NEW.id,'UserEmailChanged',
                jsonb_build_object('userId',NEW.id,'contactVersion',NEW.contact_version),
                current_setting('taska.email_change_request_id',true),
                current_setting('taska.email_change_occurred_at',true)::timestamptz);
        END IF;
    END IF;
    RETURN NEW;
END $body$;
