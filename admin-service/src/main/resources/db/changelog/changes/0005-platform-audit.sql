--liquibase formatted sql

--changeset taska:0005-platform-audit splitStatements:false
-- Existing classic writers do not know the authenticated generation. Never attribute a guessed one.
ALTER TABLE taska.admin_audit_log
    ADD COLUMN tenant_id uuid,
    ADD COLUMN grant_id uuid,
    ADD COLUMN channel text NOT NULL DEFAULT 'LEGACY',
    ADD COLUMN actor_auth_version bigint NOT NULL DEFAULT 0,
    ADD COLUMN operation_id uuid NOT NULL DEFAULT gen_random_uuid(),
    ADD COLUMN case_id uuid,
    ADD COLUMN permit_id uuid,
    ADD COLUMN case_event_key text,
    ADD COLUMN details_json jsonb NOT NULL DEFAULT '{}'::jsonb,
    ADD CONSTRAINT audit_case_shape CHECK (
        (case_id IS NULL AND case_event_key IS NULL AND permit_id IS NULL)
        OR (case_id IS NOT NULL AND case_event_key IS NOT NULL AND length(btrim(case_event_key)) > 0)
    ),
    ADD CONSTRAINT audit_details_whitelist CHECK (
        jsonb_typeof(details_json) = 'object' AND
        CASE
            WHEN action IN ('CASE_OPENED','IDENTITY_VERIFIED','ACCESS_DECLINED','DELIVERY_PERMITTED',
                'DELIVERY_PERMIT_CONSUMED','STREAM_STARTED','DELIVERY_CONFIRMED','DELIVERY_FAILED','CASE_CLOSED')
            THEN case_id IS NOT NULL AND details_json - ARRAY[
                'caseId','permitId','policyVersion','documentIds','archiveVersion','verifiedRecipientRef',
                'verificationMethod','verificationOutcome','privateEvidenceRefs','reasonCode','ticketHash',
                'ticketExpiresAt','ticketStatus','deliveryChannelRef','deliveryOutcome','priorReceiptId'
            ] = '{}'::jsonb
            WHEN starts_with(action, 'RETENTION_')
            THEN case_id IS NOT NULL AND details_json - ARRAY[
                'caseId','policyVersion','recordRefs','sourceFactVersion','sourceWatermark','startEventAt',
                'operationalUntil','eraseAfter','legalBasis','holdIds','fieldAllowlist','disposition',
                'decisionReceiptId','reasonCode','privateEvidenceRefs','result','checksum'
            ] = '{}'::jsonb
            ELSE details_json = '{}'::jsonb
        END
    ),
    ADD CONSTRAINT audit_permit_consumption_required CHECK (
        action <> 'DELIVERY_PERMIT_CONSUMED' OR (
            case_id IS NOT NULL AND permit_id IS NOT NULL
            AND details_json @> jsonb_build_object('permitId',permit_id::text,'caseId',case_id::text)
            AND jsonb_exists_all(details_json, ARRAY['permitId','caseId','ticketHash','ticketExpiresAt','documentIds',
                                      'archiveVersion','verifiedRecipientRef'])
            AND jsonb_typeof(details_json->'ticketHash') = 'string'
            AND details_json->>'ticketHash' ~ '^[0-9a-f]{64}$'
            AND jsonb_typeof(details_json->'ticketExpiresAt') = 'string'
            AND jsonb_typeof(details_json->'verifiedRecipientRef') = 'string'
            AND details_json->'archiveVersion' <> 'null'::jsonb
            AND CASE WHEN jsonb_typeof(details_json->'documentIds') = 'array'
                     THEN jsonb_array_length(details_json->'documentIds') > 0 ELSE false END
        )
    );

CREATE UNIQUE INDEX admin_audit_case_event_unique
    ON taska.admin_audit_log (case_id, case_event_key) WHERE case_id IS NOT NULL;
CREATE UNIQUE INDEX admin_audit_permit_consumed_unique
    ON taska.admin_audit_log (permit_id) WHERE action = 'DELIVERY_PERMIT_CONSUMED';
CREATE INDEX admin_audit_operation_idx ON taska.admin_audit_log (operation_id);

CREATE FUNCTION taska.reject_audit_mutation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'Audit record is immutable' USING ERRCODE = '23514', CONSTRAINT = 'admin_audit_append_only';
END
$$;
CREATE TRIGGER admin_audit_append_only BEFORE UPDATE ON taska.admin_audit_log
    FOR EACH ROW EXECUTE FUNCTION taska.reject_audit_mutation();
CREATE TRIGGER admin_audit_receipt_no_delete BEFORE DELETE ON taska.admin_audit_log
    FOR EACH ROW WHEN (OLD.case_id IS NOT NULL) EXECUTE FUNCTION taska.reject_audit_mutation();
