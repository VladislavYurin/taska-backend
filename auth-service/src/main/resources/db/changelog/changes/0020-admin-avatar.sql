--liquibase formatted sql
-- changeset taska:0020-admin-avatar
-- comment: Привязка административной загрузки и аудит замены глобального аватара.
ALTER TABLE taska.avatar_object_manifest
    ADD COLUMN admin_actor_id uuid,
    ADD COLUMN admin_session_id uuid,
    ADD CONSTRAINT avatar_manifest_admin_binding CHECK ((admin_actor_id IS NULL) = (admin_session_id IS NULL));

CREATE TABLE taska.avatar_admin_audit (
    intent_id uuid PRIMARY KEY,
    actor_id uuid NOT NULL,
    target_account_id uuid NOT NULL,
    request_id uuid NOT NULL,
    published_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
