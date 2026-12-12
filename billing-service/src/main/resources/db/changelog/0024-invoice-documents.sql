SET LOCAL ROLE taska_billing_migrator;
SET LOCAL search_path=pg_catalog;

-- One INVOICE object per issued invoice. No receipt or corrective document aliases.
CREATE TABLE taska.invoice_documents (
  tenant_id uuid NOT NULL,
  invoice_id uuid NOT NULL,
  archive_version bigint NOT NULL DEFAULT 1 CHECK(archive_version=1),
  content bytea CHECK(content IS NULL OR (octet_length(content) BETWEEN 16 AND 2097152
    AND substring(content FROM 1 FOR 5)=decode('255044462d','hex'))),
  checksum bytea GENERATED ALWAYS AS (sha256(content)) STORED,
  state text GENERATED ALWAYS AS (CASE WHEN content IS NULL THEN 'PENDING' ELSE 'READY' END) STORED,
  PRIMARY KEY(tenant_id,invoice_id),
  FOREIGN KEY(tenant_id,invoice_id) REFERENCES taska.invoices(tenant_id,id) ON DELETE RESTRICT
);
CREATE POLICY invoice_document_backfill ON taska.invoices FOR SELECT TO taska_billing_migrator USING(true);
INSERT INTO taska.invoice_documents(tenant_id,invoice_id)
 SELECT tenant_id,id FROM taska.invoices WHERE state<>'DRAFT';
DROP POLICY invoice_document_backfill ON taska.invoices;

CREATE FUNCTION taska.reserve_invoice_document() RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog AS $$
BEGIN
 INSERT INTO taska.invoice_documents(tenant_id,invoice_id) VALUES(NEW.tenant_id,NEW.id);
 RETURN NEW;
END $$;
CREATE TRIGGER reserve_invoice_document AFTER UPDATE OF state ON taska.invoices
 FOR EACH ROW WHEN (OLD.state='DRAFT' AND NEW.state='OPEN') EXECUTE FUNCTION taska.reserve_invoice_document();
CREATE FUNCTION taska.seal_invoice_document() RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog AS $$
BEGIN
 IF TG_OP='DELETE' OR OLD.content IS NOT NULL OR NEW.content IS NULL
    OR (OLD.tenant_id,OLD.invoice_id,OLD.archive_version) IS DISTINCT FROM
       (NEW.tenant_id,NEW.invoice_id,NEW.archive_version)
 THEN RAISE EXCEPTION 'Immutable invoice document' USING ERRCODE='23514'; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER seal_invoice_document BEFORE UPDATE OR DELETE ON taska.invoice_documents
 FOR EACH ROW EXECUTE FUNCTION taska.seal_invoice_document();

-- Grant only EXECUTE to the isolated archive operator identity at deployment.
CREATE FUNCTION taska.archive_invoice(t uuid,i uuid,v bigint) RETURNS TABLE(content bytea,checksum bytea)
 LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
BEGIN
 PERFORM set_config('app.archive_tenant_id',t::text,true),set_config('app.archive_invoice_id',i::text,true);
 RETURN QUERY SELECT d.content,d.checksum FROM taska.invoice_documents d
   WHERE d.tenant_id=t AND d.invoice_id=i AND d.archive_version=v AND d.state='READY';
END $$;
REVOKE ALL ON FUNCTION taska.archive_invoice(uuid,uuid,bigint) FROM PUBLIC;
