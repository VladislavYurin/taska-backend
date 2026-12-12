--liquibase formatted sql
-- changeset taska:0019-avatar-manifest
-- comment: Независимое поколение аватара и сохранённые операции загрузки и очистки.
ALTER TABLE taska.users ADD COLUMN avatar_generation bigint NOT NULL DEFAULT 0 CHECK (avatar_generation >= 0);
ALTER TABLE taska.user_avatars ADD COLUMN object_version text;

CREATE TABLE taska.avatar_object_manifest (
    id uuid PRIMARY KEY,
    user_id uuid NOT NULL REFERENCES taska.users(id) ON DELETE RESTRICT,
    staging_key text NOT NULL UNIQUE,
    object_key text NOT NULL UNIQUE,
    expected_bytes bigint NOT NULL CHECK (expected_bytes BETWEEN 1 AND 2000000),
    content_type text NOT NULL CHECK (content_type IN ('image/jpeg', 'image/png', 'image/webp')),
    generation bigint NOT NULL CHECK (generation >= 0),
    put_until timestamptz NOT NULL,
    expires_at timestamptz NOT NULL CHECK (expires_at > put_until),
    staging_version text,
    staging_cleanup_queued boolean NOT NULL DEFAULT false,
    confirmed_at timestamptz,
    CHECK (confirmed_at IS NULL OR staging_version IS NOT NULL)
);

CREATE INDEX avatar_manifest_expiry_idx ON taska.avatar_object_manifest (expires_at, id);

CREATE TABLE taska.avatar_object_cleanup (
    object_key text PRIMARY KEY,
    object_version text,
    ready_at timestamptz NOT NULL,
    lease_id uuid,
    CHECK (length(object_key) BETWEEN 1 AND 512)
);

CREATE INDEX avatar_cleanup_ready_idx ON taska.avatar_object_cleanup (ready_at, object_key);
