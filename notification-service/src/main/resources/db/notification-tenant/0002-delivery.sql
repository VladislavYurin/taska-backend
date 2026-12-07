SET LOCAL ROLE taska_notification_migrator;
ALTER TABLE taska.notification_delivery_requests
 ADD COLUMN lease_epoch bigint NOT NULL DEFAULT 0 CHECK(lease_epoch>=0),
 ADD COLUMN lease_until timestamptz, ADD COLUMN attempts integer NOT NULL DEFAULT 0 CHECK(attempts>=0),
 ADD COLUMN next_attempt_at timestamptz NOT NULL DEFAULT now(), ADD COLUMN accepted_at timestamptz,
 ADD COLUMN last_error text CHECK(last_error IS NULL OR last_error IN ('TEMPORARY','ATTEMPTS_EXHAUSTED','DESTINATION_CHANGED','ACCESS_REVOKED','CHANNEL_DISABLED','EXPIRED','SOURCE_REVOKED','PERMANENT'));
ALTER TABLE taska.account_message_deliveries
 ADD COLUMN lease_epoch bigint NOT NULL DEFAULT 0 CHECK(lease_epoch>=0),
 ADD COLUMN lease_until timestamptz, ADD COLUMN attempts integer NOT NULL DEFAULT 0 CHECK(attempts>=0),
 ADD COLUMN next_attempt_at timestamptz NOT NULL DEFAULT now(), ADD COLUMN accepted_at timestamptz,
 ADD COLUMN last_error text CHECK(last_error IS NULL OR last_error IN ('TEMPORARY','ATTEMPTS_EXHAUSTED','DESTINATION_CHANGED','ACCESS_REVOKED','CHANNEL_DISABLED','EXPIRED','SOURCE_REVOKED','PERMANENT'));
-- FORCE RLS also applies to the migrator owner. This policy exists only inside this
-- transactional changeset; the runtime role is NOINHERIT and cannot assume migrator.
CREATE POLICY delivery_upgrade_0002 ON taska.notification_delivery_requests
 TO taska_notification_migrator USING (true) WITH CHECK (true);
UPDATE taska.notification_delivery_requests SET accepted_at=updated_at WHERE status='ACCEPTED';
DROP POLICY delivery_upgrade_0002 ON taska.notification_delivery_requests;
UPDATE taska.account_message_deliveries SET accepted_at=updated_at WHERE status='ACCEPTED';
CREATE INDEX notification_delivery_due_idx ON taska.notification_delivery_requests(tenant_id,next_attempt_at,id) WHERE status IN ('PENDING','ACCEPTED');
CREATE INDEX account_message_due_idx ON taska.account_message_deliveries(next_attempt_at,id) WHERE status IN ('PENDING','ACCEPTED');
CREATE TABLE taska.invitation_email_deliveries(
 tenant_id uuid NOT NULL,id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
 producer_service text NOT NULL CHECK(producer_service='tenant-service'),
 source_event_id uuid NOT NULL,identity_id uuid NOT NULL,secret_ref uuid NOT NULL,
 purpose text NOT NULL CHECK(purpose IN ('TENANT_INVITATION','OWNER_CONFIRMATION')),
 payload_hash text NOT NULL CHECK(payload_hash~'^[a-f0-9]{64}$'),expires_at timestamptz NOT NULL,
 status text NOT NULL DEFAULT 'PENDING' CHECK(status IN ('PENDING','ACCEPTED','DELIVERED','FAILED','CANCELLED')),
 lease_epoch bigint NOT NULL DEFAULT 0 CHECK(lease_epoch>=0),lease_until timestamptz,
 attempts integer NOT NULL DEFAULT 0 CHECK(attempts>=0),next_attempt_at timestamptz NOT NULL DEFAULT now(),
 accepted_at timestamptz,last_error text CHECK(last_error IS NULL OR last_error IN ('TEMPORARY','ATTEMPTS_EXHAUSTED','DESTINATION_CHANGED','ACCESS_REVOKED','CHANNEL_DISABLED','EXPIRED','SOURCE_REVOKED','PERMANENT')),
 created_at timestamptz NOT NULL DEFAULT now(),updated_at timestamptz NOT NULL DEFAULT now(),
 UNIQUE(tenant_id,producer_service,source_event_id,purpose,identity_id),UNIQUE(tenant_id,id)
);
CREATE INDEX invitation_delivery_due_idx ON taska.invitation_email_deliveries(tenant_id,next_attempt_at,id) WHERE status IN ('PENDING','ACCEPTED');
CREATE TABLE taska.account_private_deliveries(
 id uuid PRIMARY KEY DEFAULT gen_random_uuid(),producer_service text NOT NULL CHECK(producer_service='auth-service'),
 source_event_id uuid NOT NULL,identity_id uuid NOT NULL,secret_ref uuid NOT NULL,
 purpose text NOT NULL CHECK(purpose IN ('ACCOUNT_RECOVERY','ACCOUNT_CONFIRMATION','ADMIN_LOGIN')),
 payload_hash text NOT NULL CHECK(payload_hash~'^[a-f0-9]{64}$'),expires_at timestamptz NOT NULL,
 status text NOT NULL DEFAULT 'PENDING' CHECK(status IN ('PENDING','ACCEPTED','DELIVERED','FAILED','CANCELLED')),
 lease_epoch bigint NOT NULL DEFAULT 0 CHECK(lease_epoch>=0),lease_until timestamptz,
 attempts integer NOT NULL DEFAULT 0 CHECK(attempts>=0),next_attempt_at timestamptz NOT NULL DEFAULT now(),
 accepted_at timestamptz,last_error text CHECK(last_error IS NULL OR last_error IN ('TEMPORARY','ATTEMPTS_EXHAUSTED','DESTINATION_CHANGED','ACCESS_REVOKED','CHANNEL_DISABLED','EXPIRED','SOURCE_REVOKED','PERMANENT')),
 created_at timestamptz NOT NULL DEFAULT now(),updated_at timestamptz NOT NULL DEFAULT now(),
 UNIQUE(producer_service,source_event_id,purpose,identity_id)
);
CREATE TABLE taska.email_delivery_attempts(
 tenant_id uuid NOT NULL,id uuid PRIMARY KEY DEFAULT gen_random_uuid(),delivery_id uuid NOT NULL,
 queue_kind text NOT NULL CHECK(queue_kind IN ('TENANT','INVITATION')),
 source_event_id uuid NOT NULL,purpose text NOT NULL,lease_epoch bigint NOT NULL CHECK(lease_epoch>0),
 status text NOT NULL CHECK(status IN ('DELIVERED','RETRY','FAILED','CANCELLED')),
 error_code text CHECK(error_code IS NULL OR error_code IN ('TEMPORARY','ATTEMPTS_EXHAUSTED','DESTINATION_CHANGED','ACCESS_REVOKED','CHANNEL_DISABLED','EXPIRED','SOURCE_REVOKED','PERMANENT')),
 created_at timestamptz NOT NULL DEFAULT now(),UNIQUE(tenant_id,queue_kind,delivery_id,lease_epoch)
);
CREATE TABLE taska.notification_channel_throttle(
 scope_key text NOT NULL,purpose text NOT NULL,channel text NOT NULL CHECK(channel IN ('EMAIL','TELEGRAM')),
 next_send_at timestamptz NOT NULL,PRIMARY KEY(scope_key,purpose,channel)
);
REVOKE ALL ON taska.account_private_deliveries,taska.notification_channel_throttle FROM PUBLIC;
GRANT SELECT,INSERT,UPDATE,DELETE ON taska.account_private_deliveries,taska.notification_channel_throttle TO taska_notification_app;
