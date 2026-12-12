SET LOCAL ROLE taska_billing_migrator;
SET LOCAL search_path=pg_catalog;

-- TAS-356. Only the current buyer is editable. Issued invoices retain their own snapshots.
CREATE TABLE taska.billing_profiles (
    tenant_id uuid PRIMARY KEY REFERENCES taska.subscriptions(tenant_id) ON DELETE RESTRICT,
    version bigint NOT NULL CHECK (version > 0),
    buyer bytea CHECK (buyer IS NULL OR octet_length(buyer) BETWEEN 1 AND 16384),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE taska.billing_profile_receipts (
    tenant_id uuid NOT NULL REFERENCES taska.billing_profiles(tenant_id) ON DELETE RESTRICT,
    actor_id uuid NOT NULL,
    key uuid NOT NULL,
    request_hash bytea NOT NULL CHECK (octet_length(request_hash) = 32),
    response bytea NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (tenant_id,actor_id,key)
);
