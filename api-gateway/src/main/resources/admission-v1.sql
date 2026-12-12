-- Install once as infrastructure owner in a dedicated gateway database.
CREATE SCHEMA gateway_admission;
CREATE TABLE gateway_admission.attempt(
  id uuid PRIMARY KEY,
  owner_key text NOT NULL,
  actor_key text NOT NULL,
  started_at timestamptz NOT NULL,
  active_until timestamptz NOT NULL,
  remove_at timestamptz NOT NULL
);
CREATE INDEX ON gateway_admission.attempt (owner_key, started_at);
CREATE INDEX ON gateway_admission.attempt (remove_at);

CREATE FUNCTION gateway_admission.reserve(
  parent text, child text, lease uuid, window_sec integer, lease_ms integer,
  parent_rate integer, child_rate integer, parent_active integer, child_active integer
) RETURNS integer LANGUAGE plpgsql SET search_path = pg_catalog, gateway_admission AS $$
DECLARE
  now_at timestamptz;
  cutoff timestamptz;
  expiry timestamptz;
  total integer;
  individual integer;
  in_flight integer;
  individual_flight integer;
  first_attempt timestamptz;
  first_individual timestamptz;
BEGIN
  -- With READ COMMITTED the next statement sees the preceding holder's commit.
  PERFORM pg_advisory_xact_lock(hashtextextended(parent,0));
  now_at := clock_timestamp();
  cutoff := now_at - window_sec * interval '1 second';
  expiry := now_at + lease_ms * interval '1 millisecond';
  SELECT count(*) FILTER (WHERE started_at > cutoff),
         count(*) FILTER (WHERE started_at > cutoff AND actor_key=child),
         count(*) FILTER (WHERE active_until > now_at),
         count(*) FILTER (WHERE active_until > now_at AND actor_key=child),
         min(started_at) FILTER (WHERE started_at > cutoff),
         min(started_at) FILTER (WHERE started_at > cutoff AND actor_key=child)
    INTO total,individual,in_flight,individual_flight,first_attempt,first_individual
    FROM attempt WHERE owner_key=parent;
  IF total >= parent_rate OR individual >= child_rate THEN
    RETURN greatest(1, ceil(extract(epoch FROM
        (CASE WHEN individual >= child_rate THEN first_individual ELSE first_attempt END - cutoff)))::integer);
  END IF;
  IF in_flight >= parent_active OR individual_flight >= child_active THEN RETURN 1; END IF;
  INSERT INTO attempt VALUES(lease,parent,child,now_at,expiry,
      greatest(expiry, now_at + window_sec * interval '1 second'));
  DELETE FROM attempt WHERE id IN (SELECT id FROM attempt WHERE remove_at <= now_at ORDER BY remove_at LIMIT 32 FOR UPDATE SKIP LOCKED);
  RETURN 0;
END
$$;
REVOKE ALL ON FUNCTION gateway_admission.reserve(text,text,uuid,integer,integer,integer,integer,integer,integer) FROM PUBLIC;
