SET LOCAL ROLE taska_tenant_migrator;
SET LOCAL search_path=pg_catalog;

ALTER TABLE taska.platform_configuration_definitions DROP CONSTRAINT platform_configuration_definition_shape;
ALTER TABLE taska.platform_configuration_definitions ADD CONSTRAINT platform_configuration_definition_shape CHECK (
 (value_type='BOOLEAN' AND jsonb_typeof(default_value)='boolean' AND minimum_value IS NULL AND maximum_value IS NULL)
 OR (value_type IN ('INTEGER','DURATION_SECONDS') AND jsonb_typeof(default_value)='number' AND minimum_value>0 AND maximum_value>=minimum_value)
 OR (key IN ('MERCHANT_CONFIGURATION','RETENTION_POLICY') AND value_type='JSON' AND jsonb_typeof(default_value)='object' AND minimum_value IS NULL AND maximum_value IS NULL)
);
CREATE OR REPLACE FUNCTION taska.validate_platform_configuration() RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog AS $$
DECLARE d taska.platform_configuration_definitions; n bigint;
BEGIN
 SELECT * INTO STRICT d FROM taska.platform_configuration_definitions WHERE key=NEW.key;
 IF NEW.value_type<>d.value_type THEN RAISE EXCEPTION 'Invalid configuration type' USING ERRCODE='23514'; END IF;
 IF NEW.key='RETENTION_POLICY' THEN
   IF NEW.value IS DISTINCT FROM d.default_value OR NOT pg_has_role(current_user,'taska_tenant_migrator','USAGE') THEN
     RAISE EXCEPTION 'Unsupported retention policy' USING ERRCODE='23514';
   END IF;
 ELSIF d.value_type='JSON' THEN
   IF NEW.key<>'MERCHANT_CONFIGURATION' OR jsonb_typeof(NEW.value)<>'object' OR pg_column_size(NEW.value)>65536
      OR NEW.value->>'schemaVersion' IS DISTINCT FROM '1' OR NOT (NEW.value ? 'environment') THEN
     RAISE EXCEPTION 'Invalid commercial configuration shape' USING ERRCODE='23514'; END IF;
 ELSIF d.value_type='BOOLEAN' THEN
   IF jsonb_typeof(NEW.value)<>'boolean' THEN RAISE EXCEPTION 'Invalid boolean' USING ERRCODE='23514'; END IF;
 ELSE
   IF jsonb_typeof(NEW.value)<>'number' OR NEW.value::text !~ '^[1-9][0-9]{0,18}$' THEN RAISE EXCEPTION 'Invalid integer' USING ERRCODE='23514'; END IF;
   n := NEW.value::text::bigint;
   IF n<d.minimum_value OR n>d.maximum_value THEN RAISE EXCEPTION 'Out of range' USING ERRCODE='23514'; END IF;
 END IF;
 RETURN NEW;
END $$;

-- Freeze the accepted source for this release. Future policy changes use a new changeset.
INSERT INTO taska.platform_configuration_definitions VALUES
 ('RETENTION_POLICY','JSON',$es$
{
  "schema_version": "ES_V1",
  "status": "ACCEPTED_DESIGN_NOT_DEPLOYED",
  "decision": "D253",
  "effective_design_date": "2026-11-03",
  "jurisdiction": "ES",
  "cleanup_interval_seconds": 86400,
  "calendar_arithmetic": "UTC_CALENDAR_ANNIVERSARY_CLAMP_TO_LAST_DAY",
  "eligibility_boundary": "NOW_GREATER_THAN_OR_EQUAL_TO_ERASE_AFTER",
  "missing_policy_behavior": "POLICY_NOT_CONFIGURED",
  "default_unclassified_dataset": "REJECT_CONFIGURATION",
  "runtime_fields": ["retentionClass", "policyVersion", "startEventAt", "operationalUntil", "eraseAfter", "legalBasis", "holdIds"],
  "financial_book_anchor": {
    "required_fields": ["bookId", "fiscalPeriodId", "closingRevision", "lastEntryAt", "sourceEvidenceRef"],
    "anchor_fixed_for_closed_book_revision": true,
    "new_unrelated_activity_extends_retention": false,
    "correction_behavior": "NEW_VERIFIED_CLOSING_REVISION_EXTENDS_ONLY_LINKED_AFFECTED_RECORDS",
    "unclosed_or_unknown_book_behavior": "NO_AUTOMATIC_DESTRUCTION"
  },
  "sources": {
    "COMMERCIAL_30": "https://www.boe.es/buscar/act.php?id=BOE-A-1885-6627#a30",
    "TAX_66_70": "https://www.boe.es/buscar/act.php?id=BOE-A-2003-23186#a66",
    "AEAT_INVOICES": "https://www3.agenciatributaria.gob.es/Sede/iva/facturacion-registro/facturacion-iva/obligacion-conservar-facturas.html",
    "AEAT_OSS": "https://sede.agenciatributaria.gob.es/static_files/AEAT/Contenidos_Comunes/La_Agencia_Tributaria/Informacion_institucional/Campanias/IVA/IVA_comercio_elec/Notas_comercio_elec.pdf",
    "LOPDGDD_32_33": "https://www.boe.es/buscar/act.php?id=BOE-A-2018-16673#a3-4",
    "AEPD_RETENTION": "https://www.aepd.es/documento/2019-0148.pdf",
    "CIVIL_1964_1973": "https://www.boe.es/buscar/act.php?id=BOE-A-1889-4763#art1964",
    "GDPR": "https://eur-lex.europa.eu/legal-content/EN/TXT/?uri=CELEX%3A32016R0679",
    "AEPD_IDENTITY": "https://www.aepd.es/preguntas-frecuentes/1-tus-derechos/3-identificacion-con-dni/FAQ-0108-para-el-ejercicio-de-estos-derechos-es-necesario-facilitar-la-copia-del-dni"
  },
  "hold": {
    "required_fields": ["id", "caseId", "recordRefs", "legalBasis", "owner", "createdAt", "reviewAt", "status"],
    "maximum_review_interval_days": 90,
    "scope": "EXPLICIT_RECORD_OR_OBJECT_REFERENCES",
    "blocks_destruction": true,
    "grants_access": false,
    "overdue_behavior": "KEEP_RESTRICTED_AND_ESCALATE",
    "release": "EXPLICIT_AUTHORIZED_APPEND_ONLY_RECEIPT",
    "release_resets_retention_clock": false,
    "may_recover_destroyed_records": false,
    "purge_race": "SERIALIZE_HOLD_AND_IRREVERSIBLE_PURGE_ADMISSION_PER_RECORD"
  },
  "legal_block": {
    "state": "BLOCKED_LEGAL",
    "ordinary_read_allowed": false,
    "global_admin_business_bypass": false,
    "free_matching_allowed": false,
    "invoice_delivery_allowed": false,
    "access_purpose": "COMPETENT_AUTHORITY_PROCESSING_LIABILITY_REQUEST",
    "baseline_years": 3,
    "baseline_anchor": "RELEVANT_PROCESSING_ENDED_AT",
    "not_blanket_full_database_copy": true,
    "required_manifest": ["recordRefs", "fieldAllowlist", "applicableLiability", "legalBasis", "startEventAt", "eraseAfter", "decisionReceiptId"],
    "statutory_or_claim_override_requires_case": true,
    "sources": ["LOPDGDD_32_33", "AEPD_RETENTION"]
  },
  "policies": [
    {"id":"FINANCIAL_RECORD","datasets":["ledger","invoices","invoice_lines","credit_notes","payment_facts","refund_facts","chargeback_facts","financial_approval_evidence"],"owner":"billing-service","mode":"FIXED_WITH_LEGAL_EXTENSIONS","anchor":"BOOK_LAST_ENTRY_AT","duration":{"unit":"CALENDAR_YEARS","value":6},"extension_fields":["taxPrescriptionAt","specialTaxRetentionUntil","claimRetentionUntil"],"access":"FINANCIAL_PURPOSE_ONLY","basis_kind":"STATUTORY","legal_basis":["GDPR_6_1_C","COMMERCIAL_ART_30","LGT_ART_66_TO_70"],"sources":["COMMERCIAL_30","TAX_66_70","AEAT_INVOICES"],"final_action":"ERASE_AFTER_LEGAL_DISPOSITION","task":"TAS-520"},
    {"id":"TAX_OSS_RECORD","datasets":["oss_transaction_records"],"owner":"billing-service","mode":"CONDITIONAL_FIXED","condition":"OSS_APPLIES_TO_TRANSACTION","anchor":"OPERATION_YEAR_END_AT","duration":{"unit":"CALENDAR_YEARS","value":10},"extension_fields":["taxPrescriptionAt","claimRetentionUntil"],"access":"FINANCIAL_PURPOSE_ONLY","basis_kind":"STATUTORY_CONDITIONAL","legal_basis":["GDPR_6_1_C","VAT_OSS_RECORD_KEEPING"],"sources":["AEAT_OSS"],"final_action":"ERASE_AFTER_LEGAL_DISPOSITION","task":"TAS-520"},
    {"id":"PROVIDER_RAW","datasets":["raw_provider_payload"],"owner":"billing-service","mode":"FIXED_AFTER_TERMINAL","anchor":"SETTLEMENT_TERMINAL_AT","duration":{"unit":"DAYS","value":30},"unresolved_behavior":"SCOPED_RECONCILIATION_HOLD","access":"RECONCILIATION_ONLY","basis_kind":"PRODUCT_CHOICE","legal_basis":["GDPR_6_1_F"],"sources":["GDPR"],"final_action":"ERASE_RAW_KEEP_MINIMAL_FINANCIAL_FACTS","task":"TAS-520"},
    {"id":"TECH_LOG","datasets":["general_technical_logs"],"owner":"observability","mode":"FIXED","anchor":"EVENT_AT","duration":{"unit":"DAYS","value":30},"access":"OPERATIONS_ONLY","basis_kind":"PRODUCT_CHOICE","legal_basis":["NO_PERSONAL_DATA_BY_DESIGN"],"sources":["GDPR"],"final_action":"ERASE","personal_data_exception_policy":"PRIVACY_CASE","task":"TAS-520"},
    {"id":"SECURITY_OPERATIONAL_LOG","datasets":["operational_security_logs"],"owner":"security-operations","mode":"FIXED","anchor":"EVENT_AT","duration":{"unit":"DAYS","value":90},"access":"SECURITY_PURPOSE_ONLY","basis_kind":"PRODUCT_CHOICE","legal_basis":["GDPR_6_1_F"],"sources":["GDPR"],"final_action":"LEGAL_BLOCK_DISPOSITION_THEN_ERASE","task":"TAS-520"},
    {"id":"PURPOSE_AUDIT","datasets":["admin_security_audit","operator_delivery_success_receipts"],"owner":"admin-service","mode":"FIXED","anchor":"EVENT_AT","duration":{"unit":"CALENDAR_YEARS","value":1},"access":"AUDIT_PURPOSE_ONLY","basis_kind":"PRODUCT_CHOICE","legal_basis":["GDPR_6_1_F"],"sources":["GDPR"],"final_action":"LEGAL_BLOCK_DISPOSITION_THEN_ERASE","financial_subset_policy":"FINANCIAL_RECORD","task":"TAS-520"},
    {"id":"PRIVACY_CASE","datasets":["privacy_rights_case","deletion_evidence","operator_delivery_declined_receipts","identity_verification_decision","required_blocked_profile_evidence"],"owner":"admin-service","mode":"FIXED_WITH_LEGAL_EXTENSIONS","anchor":"RELEVANT_PROCESSING_ENDED_AT","duration":{"unit":"CALENDAR_YEARS","value":3},"extension_fields":["claimRetentionUntil"],"access":"BLOCKED_LEGAL","basis_kind":"LIABILITY_BASELINE_NOT_UNIVERSAL_STATUTORY_TTL","legal_basis":["GDPR_6_1_C","LOPDGDD_ART_32"],"sources":["LOPDGDD_32_33","AEPD_RETENTION"],"final_action":"ERASE","task":"TAS-520"},
    {"id":"CONTRACT_CLAIM","datasets":["necessary_contract_claim_evidence"],"owner":"legal-operations","mode":"FIXED_WITH_LEGAL_EXTENSIONS","anchor":"OBLIGATION_ENFORCEABLE_AT","duration":{"unit":"CALENDAR_YEARS","value":5},"extension_fields":["interruptedPrescriptionUntil"],"access":"CLAIM_PURPOSE_ONLY","basis_kind":"CASE_SPECIFIC_LIMITATION","legal_basis":["GDPR_6_1_F","GDPR_17_3_E","CIVIL_ART_1964_1973"],"sources":["CIVIL_1964_1973","AEPD_RETENTION"],"final_action":"ERASE_AFTER_LEGAL_DISPOSITION","case_required":true,"task":"TAS-520"},
    {"id":"DELETED_PROFILE","datasets":["deleted_account_profile","deleted_user_avatars","deleted_identity_search_cache"],"owner":"auth-service","mode":"ACTIVE_COPY_DEADLINE","anchor":"ACCOUNT_TOMBSTONED_AT","duration":{"unit":"DAYS","value":30},"access":"NONE_AFTER_TOMBSTONE","basis_kind":"PRODUCT_CHOICE","legal_basis":["GDPR_5_1_E","GDPR_17","LOPDGDD_ART_32"],"sources":["GDPR","LOPDGDD_32_33"],"final_action":"ERASE_ACTIVE_COPIES_AND_EXECUTE_LEGAL_BLOCK_DISPOSITION","separate_evidence_policy":"PRIVACY_CASE","credentials_revoked_immediately":true,"task":"TAS-520"},
    {"id":"TENANT_WORKDATA","datasets":["tenant_workfiles","tenant_tasks_comments_history","tenant_search_cache"],"owner":"resource-owner-service","mode":"ACTIVE_COPY_DEADLINE","anchor":"TENANT_TOMBSTONED_AT","duration":{"unit":"DAYS","value":30},"access":"NONE_AFTER_TOMBSTONE","basis_kind":"PRODUCT_CHOICE_PROCESSOR_INSTRUCTIONS","legal_basis":["GDPR_28_3_G","LOPDGDD_ART_33"],"sources":["GDPR","LOPDGDD_32_33"],"final_action":"ERASE_ACTIVE_VERSIONS_EXCEPT_SCOPED_LEGAL_HOLD","account_deletion_deletes_active_tenant_workdata":false,"task":"TAS-520"},
    {"id":"BACKUP","datasets":["database_backups","object_backups","backup_copies"],"owner":"platform-operations","mode":"FIXED","anchor":"ORIGINAL_CAPTURED_AT","duration":{"unit":"DAYS","value":35},"access":"CONTROLLED_RESTORE_ONLY","basis_kind":"PRODUCT_CHOICE","legal_basis":["GDPR_6_1_F","GDPR_32"],"sources":["GDPR"],"final_action":"ERASE","copy_resets_anchor":false,"restore_applies_current_tombstones_before_traffic":true,"whole_backup_hold_allowed":false,"task":"TAS-520"},
    {"id":"FREE_ELIGIBILITY","datasets":["free_live_company_binding","free_used_hmac_after_deletion"],"owner":"tenant-service","mode":"PURPOSE_REVIEW","anchor":"FREE_FIRST_CONSUMED_AT","review_interval_months":12,"access":"ELIGIBILITY_MATCH_ONLY_WHILE_LAWFUL_PURPOSE_ACTIVE","basis_kind":"PRODUCT_CHOICE_LEGITIMATE_INTERESTS_ASSESSMENT","legal_basis":["GDPR_6_1_F"],"sources":["GDPR","AEPD_RETENTION"],"final_action":"REMOVE_MATCHING_AND_EXECUTE_LEGAL_BLOCK_DISPOSITION","task":"TAS-520"}
  ],
  "free_marker": {
    "live_fields": ["tenantId", "userId", "emailHmac", "keyVersion", "usedAt", "purposeVersion", "reviewDueAt"],
    "after_tenant_deletion_fields": ["emailHmac", "keyVersion", "usedAt", "purposeVersion", "reviewDueAt"],
    "clear_on_tenant_deletion": ["tenantId", "userId"],
    "same_live_company_free_paid_free_preserves_binding": true,
    "admission_identity": "CURRENT_VERIFIED_OWNER",
    "current_owner_binding_same_tenant": "ALLOW_SUBJECT_TO_OTHER_POLICY_CHECKS",
    "current_owner_binding_other_tenant": "FREE_ELIGIBILITY_USED",
    "current_owner_unused": "ATOMIC_CONSUME_FOR_THIS_TENANT",
    "transfer_reassigns_previous_owner_marker": false,
    "multiple_owner_markers_per_live_tenant_allowed": true,
    "account_deletion_clears_first_user_reference_but_preserves_live_tenant_binding": true,
    "normalization": "AUTH_VERIFIED_EMAIL_CANONICALIZATION_VERSIONED_NO_PROVIDER_ALIAS_FINGERPRINTING",
    "hash": "HMAC_SHA256_WITH_DEDICATED_KMS_KEY",
    "personal_data": true,
    "annual_review_requires": ["RULE_STILL_ACTIVE", "NECESSARY", "PROPORTIONATE", "NO_LESS_INTRUSIVE_ALTERNATIVE", "RIGHTS_PROCESS_AVAILABLE"],
    "lookup_extends_review": false,
    "overdue_review_matching": false,
    "overdue_review_new_free_admission": "POLICY_NOT_CONFIGURED",
    "purpose_ended_matching": false,
    "upheld_erasure_matching": false,
    "reconstruction_from_archives": false,
    "fingerprinting": false,
    "legal_block_marker_matching": false
  },
  "operator_delivery": {
    "task": "TAS-482",
    "surface": "LOCAL_OPERATOR_CLI",
    "new_public_endpoint": false,
    "source": "PURPOSE_SPECIFIC_FINANCIAL_ARCHIVE",
    "account_revival": false,
    "blocked_profile_read": false,
    "operator_authentication": "SCOPED_OPERATOR_IAM_OR_SERVICE_IDENTITY_WITH_FINANCIAL_CASE_PERMISSION_HUMAN_GA_REQUIRES_COMPLETED_WEB_EMAIL_MFA",
    "recipient_check": "ORIGINAL_DOCUMENT_RECIPIENT_OR_CURRENT_AUTHORIZED_ORGANIZATION_REPRESENTATIVE",
    "default_evidence": ["CONTROL_OF_ORIGINAL_BILLING_CHANNEL", "INDEPENDENT_INVOICE_OR_PAYMENT_REFERENCE"],
    "recycled_email_otp_alone_sufficient": false,
    "identity_document_default_required": false,
    "additional_identity_evidence_condition": "REASONABLE_DOUBT_NECESSARY_AND_MINIMIZED",
    "ticket": {"ttl_seconds":600,"single_use":true,"public_download_url":false,"bind_fields":["caseId","permitId","operatorId","documentIds","verifiedRecipientRef","archiveVersion"],"stored_secret":"HASH_ONLY","consume":"UNIQUE_PERMIT_CONSUMED_RECEIPT_COMMIT_BEFORE_STREAM","consume_event":"DELIVERY_PERMIT_CONSUMED","durable_unique_key":"admin_audit_log.permit_id WHERE action = DELIVERY_PERMIT_CONSUMED","duplicate_consume":"DENY_WITHOUT_STREAM","unknown_commit":"READ_AUTHORITATIVE_RECEIPT_BEFORE_ANY_STREAM"},
    "transport": "AUTHENTICATED_OPERATOR_STREAM_THEN_ENCRYPTED_FILE_VIA_EXISTING_SECURE_CHANNEL_TO_SEPARATELY_VERIFIED_RECIPIENT",
    "plaintext_file_persistence": false,
    "receipt_store": "admin_audit_log",
    "receipt_mode": "APPEND_ONLY",
    "receipt_details_field": "details_json",
    "receipt_event_types": ["CASE_OPENED","IDENTITY_VERIFIED","ACCESS_DECLINED","DELIVERY_PERMITTED","DELIVERY_PERMIT_CONSUMED","STREAM_STARTED","DELIVERY_CONFIRMED","DELIVERY_FAILED","CASE_CLOSED"],
    "receipt_details_whitelist": ["caseId","permitId","policyVersion","documentIds","archiveVersion","verifiedRecipientRef","verificationMethod","verificationOutcome","privateEvidenceRefs","reasonCode","ticketHash","ticketExpiresAt","ticketStatus","deliveryChannelRef","deliveryOutcome","priorReceiptId"],
    "forbidden_receipt_fields": ["rawEmail","rawDni","rawBankAccount","rawCardNumber","rawToken","documentContent","deliverySecret","publicUrl"],
    "declined_receipt_policy": "PRIVACY_CASE",
    "success_receipt_policy": "PURPOSE_AUDIT",
    "financial_claim_receipt_policy": "FINANCIAL_RECORD",
    "private_evidence_operational_days_after_case_closed":7,
    "private_evidence_final_action":"LEGAL_BLOCK_DISPOSITION_THEN_ERASE",
    "internal_target_business_days":5,
    "internal_target_anchor":"SUFFICIENT_IDENTITY_AND_ENTITLEMENT_VERIFIED_AT",
    "internal_target_is_refund_promise":false,
    "gdpr_response_months_from_receipt":1,
    "gdpr_max_additional_months_with_timely_reasoned_notice":2,
    "sources":["AEPD_IDENTITY","GDPR"]
  }
}
$es$::jsonb,'tenant-service',NULL,NULL);
INSERT INTO taska.platform_configuration_versions
 SELECT key,1,value_type,default_value,now(),NULL,now()
 FROM taska.platform_configuration_definitions WHERE key='RETENTION_POLICY';

CREATE SEQUENCE taska.retention_generation;
CREATE TABLE taska.retention_holds (
 id uuid PRIMARY KEY, subject_kind text NOT NULL CHECK(subject_kind IN ('TENANT','ACCOUNT','FINANCIAL_FACT','AUDIT','FREE_MARKER')),
 subject_id uuid NOT NULL, owner_service text NOT NULL, reason_code text NOT NULL CHECK(reason_code ~ '^[A-Z_]{1,48}$'),
 state text NOT NULL DEFAULT 'ACTIVE' CHECK(state IN ('ACTIVE','RESOLVED')),
 policy_key text NOT NULL DEFAULT 'RETENTION_POLICY' CHECK(policy_key='RETENTION_POLICY'), policy_version bigint,
 version bigint NOT NULL CHECK(version>0), created_by uuid NOT NULL, created_at timestamptz NOT NULL DEFAULT now(),
 resolved_by uuid, resolved_at timestamptz, case_id uuid NOT NULL,
 record_refs jsonb NOT NULL CHECK(jsonb_typeof(record_refs)='array' AND jsonb_array_length(record_refs) BETWEEN 1 AND 100),
 legal_basis text[] NOT NULL CHECK(cardinality(legal_basis)>0), case_owner_ref text NOT NULL CHECK(length(btrim(case_owner_ref))>0),
 last_reviewed_at timestamptz, review_at timestamptz NOT NULL, case_closed_at timestamptz,
 UNIQUE(case_id,subject_kind,subject_id,owner_service,reason_code),
 FOREIGN KEY(policy_key,policy_version) REFERENCES taska.platform_configuration_versions(key,version),
 CHECK(review_at>COALESCE(last_reviewed_at,created_at)
       AND review_at<=COALESCE(last_reviewed_at,created_at)+interval '2160 hours'),
 CHECK(state<>'RESOLVED' OR (resolved_by IS NOT NULL AND resolved_at IS NOT NULL))
);
CREATE INDEX retention_holds_scope_idx ON taska.retention_holds(subject_kind,subject_id,state,version);
CREATE INDEX retention_holds_review_idx ON taska.retention_holds(review_at) WHERE state='ACTIVE';

-- The owner is the only service holding data. This ledger contains opaque references only.
CREATE TABLE taska.retention_admissions (
 id uuid PRIMARY KEY DEFAULT gen_random_uuid(), case_id uuid NOT NULL,
 subject_id uuid NOT NULL, owner_service text NOT NULL, dataset text NOT NULL, record_id uuid NOT NULL,
 fact_hash text NOT NULL CHECK(length(fact_hash)=64), source_version bigint NOT NULL CHECK(source_version>0), start_event_at timestamptz NOT NULL,
 policy_version bigint NOT NULL CHECK(policy_version>0), hold_version bigint NOT NULL CHECK(hold_version>=0),
 erase_after timestamptz NOT NULL, disposition text NOT NULL CHECK(disposition IN ('ERASE','ANONYMIZE','RESTRICT')),
 legal_basis text[] NOT NULL CHECK(cardinality(legal_basis)>0), created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 completed_at timestamptz, UNIQUE(owner_service,dataset,subject_id,record_id),
 CHECK(erase_after>=start_event_at AND created_at>=erase_after)
);
CREATE TABLE taska.retention_receipts (
 id uuid PRIMARY KEY DEFAULT gen_random_uuid(), case_id uuid NOT NULL, decision_id uuid NOT NULL,
 action text NOT NULL CHECK(action IN ('RETENTION_HOLD','RETENTION_REVIEW','RETENTION_RELEASE','RETENTION_DECISION','RETENTION_APPLIED')),
 actor_id uuid NOT NULL, policy_version bigint NOT NULL, subject_id uuid NOT NULL,
 owner_service text NOT NULL, dataset text NOT NULL, record_id uuid NOT NULL,
 source_version bigint NOT NULL, start_event_at timestamptz NOT NULL, erase_after timestamptz NOT NULL,
 legal_basis text[] NOT NULL, disposition text NOT NULL,
 created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 UNIQUE(decision_id,action,dataset,record_id,source_version)
);
CREATE TABLE taska.retention_deliveries (
 id uuid PRIMARY KEY REFERENCES taska.retention_receipts(id), sent_at timestamptz NOT NULL DEFAULT now()
);
CREATE TRIGGER retention_receipts_immutable BEFORE UPDATE OR DELETE ON taska.retention_receipts
 FOR EACH ROW EXECUTE FUNCTION taska.protect_platform_configuration();

-- Privileged case owners only. Ordinary runtime and GLOBAL_ADMIN have no hold DML.
CREATE FUNCTION taska.guard_retention_hold() RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog AS $$
DECLARE ref jsonb; policy jsonb; v bigint; event text; actor uuid;
BEGIN
 PERFORM pg_advisory_xact_lock(hashtextextended(NEW.subject_id::text,0));
 SELECT version,value INTO STRICT v,policy FROM taska.platform_configuration_versions
 WHERE key='RETENTION_POLICY' AND effective_at<=clock_timestamp() ORDER BY effective_at DESC,version DESC LIMIT 1;
 IF NEW.policy_version IS DISTINCT FROM v OR cardinality(NEW.legal_basis)>16 OR
    EXISTS(SELECT FROM unnest(NEW.legal_basis) b WHERE b IS NULL OR b !~ '^[A-Z0-9_]{1,64}$') THEN
   RAISE EXCEPTION 'Invalid retention basis or version' USING ERRCODE='23514';
 END IF;
 IF TG_OP='INSERT' THEN
   IF NEW.state<>'ACTIVE' OR NEW.resolved_by IS NOT NULL OR NEW.resolved_at IS NOT NULL OR NEW.case_closed_at IS NOT NULL
       OR NEW.last_reviewed_at IS NOT NULL THEN RAISE EXCEPTION 'Expected new case' USING ERRCODE='23514'; END IF;
   NEW.created_at:=clock_timestamp();
   event:='RETENTION_HOLD'; actor:=NEW.created_by;
 ELSE
   IF OLD.state<>'ACTIVE' OR (to_jsonb(OLD)-ARRAY['review_at','last_reviewed_at','state','resolved_by','resolved_at','case_closed_at','policy_version'])
       IS DISTINCT FROM (to_jsonb(NEW)-ARRAY['review_at','last_reviewed_at','state','resolved_by','resolved_at','case_closed_at','policy_version']) THEN
     RAISE EXCEPTION 'Immutable retention subject' USING ERRCODE='23514';
   END IF;
   IF NEW.state='RESOLVED' THEN
     IF NEW.resolved_by IS NULL OR NEW.review_at<>OLD.review_at OR NEW.last_reviewed_at IS DISTINCT FROM OLD.last_reviewed_at THEN
       RAISE EXCEPTION 'Explicit release required' USING ERRCODE='23514'; END IF;
     NEW.resolved_at:=clock_timestamp(); NEW.case_closed_at:=NEW.resolved_at;
     event:='RETENTION_RELEASE'; actor:=NEW.resolved_by;
   ELSE
     IF NEW.resolved_by IS NOT NULL OR NEW.resolved_at IS NOT NULL OR NEW.case_closed_at IS NOT NULL
       OR NEW.review_at=OLD.review_at THEN RAISE EXCEPTION 'Review required' USING ERRCODE='23514'; END IF;
     NEW.last_reviewed_at:=clock_timestamp();
     event:='RETENTION_REVIEW'; actor:=NEW.created_by;
   END IF;
 END IF;
 NEW.version:=nextval('taska.retention_generation');
 FOR ref IN SELECT * FROM jsonb_array_elements(NEW.record_refs) LOOP
   IF jsonb_typeof(ref)<>'object' OR ref-ARRAY['dataset','recordId']<>'{}'::jsonb
      OR NOT (ref ?& ARRAY['dataset','recordId']) OR (ref->>'recordId') IS NULL
      OR (ref->>'recordId')::uuid::text<>ref->>'recordId' OR NOT EXISTS(
        SELECT FROM jsonb_array_elements(policy->'policies') p WHERE p->>'owner'=NEW.owner_service
        AND p->>'id'<>'BACKUP' AND (p->'datasets') ? (ref->>'dataset'))
      OR EXISTS(SELECT FROM taska.retention_admissions a WHERE a.subject_id=NEW.subject_id
            AND a.owner_service=NEW.owner_service AND a.dataset=ref->>'dataset' AND a.record_id=(ref->>'recordId')::uuid)
   THEN RAISE EXCEPTION 'Unknown, broad or already admitted record' USING ERRCODE='23514'; END IF;
   INSERT INTO taska.retention_receipts(case_id,decision_id,action,actor_id,policy_version,subject_id,
     owner_service,dataset,record_id,source_version,start_event_at,erase_after,legal_basis,disposition)
   VALUES(NEW.case_id,NEW.id,event,actor,v,NEW.subject_id,NEW.owner_service,ref->>'dataset',(ref->>'recordId')::uuid,
     NEW.version,NEW.created_at,NEW.review_at,NEW.legal_basis,NEW.state);
 END LOOP;
 RETURN NEW;
END $$;
CREATE TRIGGER retention_hold_guard BEFORE INSERT OR UPDATE ON taska.retention_holds
 FOR EACH ROW EXECUTE FUNCTION taska.guard_retention_hold();
CREATE TRIGGER retention_hold_no_delete BEFORE DELETE ON taska.retention_holds
 FOR EACH ROW EXECUTE FUNCTION taska.protect_platform_configuration();
REVOKE ALL ON taska.retention_holds,taska.retention_admissions,taska.retention_receipts,taska.retention_deliveries
 FROM PUBLIC,taska_tenant_app;
GRANT SELECT ON taska.retention_holds,taska.retention_admissions,taska.retention_receipts,taska.retention_deliveries TO taska_tenant_app;
GRANT INSERT ON taska.retention_admissions,taska.retention_receipts,taska.retention_deliveries TO taska_tenant_app;
GRANT UPDATE(completed_at) ON taska.retention_admissions TO taska_tenant_app;

CREATE FUNCTION taska.checkpoint_retention() RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog AS $$
DECLARE event text;
BEGIN
 IF TG_OP='UPDATE' THEN
   IF OLD.completed_at IS NOT NULL OR NEW.completed_at IS NULL THEN
     RAISE EXCEPTION 'Immutable retention result' USING ERRCODE='23514'; END IF;
   event:='RETENTION_APPLIED';
 ELSE
   IF NEW.completed_at IS NOT NULL THEN RAISE EXCEPTION 'Initial completion denied' USING ERRCODE='23514'; END IF;
   event:='RETENTION_DECISION';
 END IF;
 INSERT INTO taska.retention_receipts(case_id,decision_id,action,actor_id,policy_version,subject_id,
   owner_service,dataset,record_id,source_version,start_event_at,erase_after,legal_basis,disposition)
 VALUES(NEW.case_id,NEW.id,event,'00000000-0000-0000-0000-000000000000',NEW.policy_version,NEW.subject_id,
   NEW.owner_service,NEW.dataset,NEW.record_id,NEW.source_version,NEW.start_event_at,NEW.erase_after,NEW.legal_basis,NEW.disposition);
 RETURN NEW;
END $$;
CREATE TRIGGER retention_checkpoint AFTER INSERT OR UPDATE ON taska.retention_admissions
 FOR EACH ROW EXECUTE FUNCTION taska.checkpoint_retention();

CREATE FUNCTION taska.retention_account_ready(p_user uuid,p_case uuid) RETURNS boolean
 LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog AS $fn$
 SELECT EXISTS(SELECT FROM taska.account_offboarding WHERE user_id=p_user AND operation_id=p_case AND state='COMPLETED')
 AND NOT EXISTS(SELECT FROM taska.free_admission_subjects WHERE owner_id=p_user)
 AND NOT EXISTS(SELECT FROM taska.free_eligibility_ledger WHERE first_user_id=p_user)
$fn$;
REVOKE ALL ON FUNCTION taska.retention_account_ready(uuid,uuid) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION taska.retention_account_ready(uuid,uuid) TO taska_tenant_app;
