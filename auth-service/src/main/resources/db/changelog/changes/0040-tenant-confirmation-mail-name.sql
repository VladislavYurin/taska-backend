--liquibase formatted sql
-- changeset taska:0040-tenant-confirmation-mail-name
ALTER TABLE taska.confirmation_challenges ADD COLUMN tenant_mail_name varchar(128);
