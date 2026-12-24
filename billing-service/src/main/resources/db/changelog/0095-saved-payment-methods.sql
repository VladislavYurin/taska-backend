SET LOCAL ROLE taska_billing_migrator;
SET LOCAL search_path=pg_catalog;

ALTER TABLE taska.payment_methods
 ADD COLUMN owner_version bigint CHECK(owner_version>0),
 ADD COLUMN merchant_account text,
 ADD COLUMN provider_environment text CHECK(provider_environment IN ('TEST','LIVE')),
 ADD COLUMN merchant_profile_version text,
 ADD COLUMN display_name text CHECK(length(display_name)<=80),
 ADD COLUMN setup_id uuid;
CREATE UNIQUE INDEX payment_method_setup_uniq ON taska.payment_methods(tenant_id,setup_id) WHERE setup_id IS NOT NULL;
CREATE UNIQUE INDEX payment_method_provenance_uniq ON taska.payment_methods
 (tenant_id,provider,merchant_account,provider_environment,provider_customer_ref,provider_method_ref)
 WHERE setup_id IS NOT NULL;
CREATE FUNCTION taska.protect_saved_method_provenance() RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog AS $$
BEGIN
 IF ROW(NEW.owner_version,NEW.merchant_account,NEW.provider_environment,NEW.merchant_profile_version,NEW.display_name,NEW.setup_id)
 IS DISTINCT FROM ROW(OLD.owner_version,OLD.merchant_account,OLD.provider_environment,OLD.merchant_profile_version,OLD.display_name,OLD.setup_id) THEN
  RAISE EXCEPTION 'Immutable saved method provenance' USING ERRCODE='23514';
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER immutable_saved_method_provenance BEFORE UPDATE ON taska.payment_methods
 FOR EACH ROW EXECUTE FUNCTION taska.protect_saved_method_provenance();

CREATE TABLE taska.payment_method_setups(
 id uuid PRIMARY KEY, tenant_id uuid NOT NULL, actor_id uuid NOT NULL, owner_id uuid NOT NULL,
 owner_version bigint NOT NULL CHECK(owner_version>0), request_key varchar(128) NOT NULL,
 provider text NOT NULL, merchant_account text NOT NULL, provider_environment text NOT NULL CHECK(provider_environment IN ('TEST','LIVE')),
 merchant_profile_version text NOT NULL, state text NOT NULL CHECK(state IN ('NEW','SUBMITTED','UNKNOWN','READY','COMPLETED')),
 provider_reference text, redirect_url text, expires_at timestamptz, created_at timestamptz NOT NULL,
 UNIQUE(tenant_id,id), UNIQUE(tenant_id,actor_id,request_key)
);
ALTER TABLE taska.payment_methods ADD CONSTRAINT payment_method_setup_fk FOREIGN KEY(tenant_id,setup_id)
 REFERENCES taska.payment_method_setups(tenant_id,id);
CREATE FUNCTION taska.protect_payment_method_setup() RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog AS $$
BEGIN
 IF ROW(NEW.id,NEW.tenant_id,NEW.actor_id,NEW.owner_id,NEW.owner_version,NEW.request_key,NEW.provider,
  NEW.merchant_account,NEW.provider_environment,NEW.merchant_profile_version,NEW.created_at)
 IS DISTINCT FROM ROW(OLD.id,OLD.tenant_id,OLD.actor_id,OLD.owner_id,OLD.owner_version,OLD.request_key,OLD.provider,
  OLD.merchant_account,OLD.provider_environment,OLD.merchant_profile_version,OLD.created_at)
 OR (OLD.provider_reference IS NOT NULL AND NEW.provider_reference IS DISTINCT FROM OLD.provider_reference)
 OR (OLD.state<>'NEW' AND NEW.state='NEW')
 OR (NEW.state IN ('READY','COMPLETED') AND NEW.provider_reference IS NULL)
 OR (OLD.provider_reference IS NOT NULL AND
     ROW(NEW.redirect_url,NEW.expires_at) IS DISTINCT FROM ROW(OLD.redirect_url,OLD.expires_at) AND
     NOT(NEW.state='COMPLETED' AND NEW.redirect_url IS NULL AND NEW.expires_at IS NULL))
 OR (OLD.state='COMPLETED' AND NEW IS DISTINCT FROM OLD) THEN
  RAISE EXCEPTION 'Immutable method setup binding' USING ERRCODE='23514';
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER immutable_payment_method_setup BEFORE UPDATE ON taska.payment_method_setups
 FOR EACH ROW EXECUTE FUNCTION taska.protect_payment_method_setup();
