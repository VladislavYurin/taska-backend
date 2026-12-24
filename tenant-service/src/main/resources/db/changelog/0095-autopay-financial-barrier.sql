SET LOCAL ROLE taska_tenant_migrator;
SET LOCAL search_path=pg_catalog;
ALTER TABLE taska.tenants ADD COLUMN financial_revocation_version bigint NOT NULL DEFAULT 0
 CHECK(financial_revocation_version>=0);
CREATE POLICY autopay_barrier_backfill ON taska.tenants TO taska_tenant_migrator USING(true) WITH CHECK(true);
CREATE POLICY autopay_barrier_backfill ON taska.tenant_restrictions FOR SELECT TO taska_tenant_migrator USING(true);
-- История уже завершённых споров также не должна возвращать исходный барьер.
UPDATE taska.tenants t SET financial_revocation_version=1
 WHERE EXISTS(SELECT 1 FROM taska.tenant_restrictions r WHERE r.tenant_id=t.id AND r.kind='FINANCIAL_DISPUTE');
DROP POLICY autopay_barrier_backfill ON taska.tenants;
DROP POLICY autopay_barrier_backfill ON taska.tenant_restrictions;
CREATE FUNCTION taska.advance_autopay_financial_barrier() RETURNS trigger
 LANGUAGE plpgsql SET search_path=pg_catalog AS $$
BEGIN
 IF TG_OP='INSERT' OR NEW.active IS DISTINCT FROM OLD.active THEN
  UPDATE taska.tenants SET financial_revocation_version=financial_revocation_version+1
   WHERE id=NEW.tenant_id;
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER autopay_financial_barrier AFTER INSERT OR UPDATE ON taska.tenant_restrictions
 FOR EACH ROW WHEN(NEW.kind='FINANCIAL_DISPUTE')
 EXECUTE FUNCTION taska.advance_autopay_financial_barrier();
