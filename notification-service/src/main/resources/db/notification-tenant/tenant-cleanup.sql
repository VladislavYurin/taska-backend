SET LOCAL ROLE taska_notification_migrator;
CREATE TABLE taska.tenant_cleanup_receipts (
  tenant_id uuid PRIMARY KEY, operation_id uuid NOT NULL UNIQUE, closed_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
ALTER TABLE taska.tenant_cleanup_receipts ENABLE ROW LEVEL SECURITY;
ALTER TABLE taska.tenant_cleanup_receipts FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_guard ON taska.tenant_cleanup_receipts
 USING(tenant_id=NULLIF(current_setting('app.tenant_id',true),'')::uuid)
 WITH CHECK(tenant_id=NULLIF(current_setting('app.tenant_id',true),'')::uuid);
GRANT INSERT,SELECT ON taska.tenant_cleanup_receipts TO taska_notification_app;
CREATE FUNCTION taska.fence_closed_tenant() RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog AS $$
BEGIN
 IF TG_TABLE_NAME='tenant_cleanup_receipts' AND TG_OP<>'INSERT' THEN
   RAISE EXCEPTION 'Immutable closure receipt' USING ERRCODE='23514';
 END IF;
 PERFORM pg_advisory_xact_lock(hashtextextended(NEW.tenant_id::text,474));
 IF TG_TABLE_NAME<>'tenant_cleanup_receipts' AND EXISTS(
      SELECT FROM taska.tenant_cleanup_receipts r WHERE r.tenant_id=NEW.tenant_id) THEN
    RAISE EXCEPTION 'Closed tenant' USING ERRCODE='23514';
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER closed_receipt BEFORE INSERT OR UPDATE OR DELETE ON taska.tenant_cleanup_receipts
 FOR EACH ROW EXECUTE FUNCTION taska.fence_closed_tenant();
CREATE TRIGGER closed_tenant BEFORE INSERT ON taska.notification_delivery_requests FOR EACH ROW EXECUTE FUNCTION taska.fence_closed_tenant();
CREATE TRIGGER closed_tenant BEFORE INSERT ON taska.invitation_email_deliveries FOR EACH ROW EXECUTE FUNCTION taska.fence_closed_tenant();
CREATE TRIGGER closed_tenant BEFORE INSERT ON taska.notifications FOR EACH ROW EXECUTE FUNCTION taska.fence_closed_tenant();
CREATE TRIGGER closed_tenant BEFORE INSERT ON taska.notification_preferences FOR EACH ROW EXECUTE FUNCTION taska.fence_closed_tenant();

GRANT DELETE ON taska.notification_delivery_requests,taska.invitation_email_deliveries,taska.notifications,taska.notification_preferences TO taska_notification_app;
