--liquibase formatted sql
-- changeset taska:0015-contact-version-invalidation
ALTER TABLE taska.notification_preferences ADD COLUMN contact_version bigint NOT NULL DEFAULT 1 CHECK(contact_version>0);
