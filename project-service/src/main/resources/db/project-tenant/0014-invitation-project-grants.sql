SET LOCAL ROLE taska_project_migrator;
SET LOCAL search_path=pg_catalog;

CREATE TABLE taska.invitation_grant_receipts (
    tenant_id uuid NOT NULL,
    invitation_id uuid NOT NULL,
    project_id uuid NOT NULL,
    user_id uuid NOT NULL,
    membership_version bigint NOT NULL CHECK (membership_version > 0),
    role text NOT NULL CHECK (role IN ('ADMIN', 'MEMBER', 'VIEWER')),
    outcome text NOT NULL CHECK (outcome IN ('APPLIED', 'PROJECT_REMOVED', 'PROJECT_UNAVAILABLE')),
    PRIMARY KEY (tenant_id, invitation_id, project_id)
);
