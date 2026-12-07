SET LOCAL ROLE taska_notification_migrator;
DO $fresh$ BEGIN
 IF EXISTS(SELECT FROM pg_class WHERE relnamespace='taska'::regnamespace AND relkind IN ('r','p')) THEN
  RAISE EXCEPTION 'Native notification storage requires a fresh dedicated database';
 END IF;
END $fresh$;
CREATE TABLE taska.notification_preferences(
 tenant_id uuid NOT NULL,user_id uuid NOT NULL,in_app_enabled boolean NOT NULL DEFAULT true,
 email_enabled boolean NOT NULL DEFAULT true,telegram_enabled boolean NOT NULL DEFAULT false,
 version bigint NOT NULL DEFAULT 1 CHECK(version>0),updated_at timestamptz NOT NULL DEFAULT now(),
 PRIMARY KEY(tenant_id,user_id)
);
CREATE TABLE taska.processed_events(
 tenant_id uuid NOT NULL,producer_service text NOT NULL,event_id uuid NOT NULL,
 payload_hash text NOT NULL CHECK(payload_hash~'^[a-f0-9]{64}$'),source_type text NOT NULL,
 inbox_created integer NOT NULL CHECK(inbox_created>=0),delivery_requests_created integer NOT NULL CHECK(delivery_requests_created>=0),
 processed_at timestamptz NOT NULL DEFAULT now(),PRIMARY KEY(tenant_id,producer_service,event_id)
);
CREATE TABLE taska.notifications(
 tenant_id uuid NOT NULL,id uuid NOT NULL DEFAULT gen_random_uuid(),user_id uuid NOT NULL,
 notification_type text NOT NULL,title text NOT NULL,body text,issue_id uuid,issue_key text,project_id uuid,
 purpose text NOT NULL CHECK(purpose IN ('ORDINARY','MANDATORY')),
 source_event_id uuid NOT NULL,producer_service text NOT NULL,created_at timestamptz NOT NULL DEFAULT now(),read_at timestamptz,
 PRIMARY KEY(id),UNIQUE(tenant_id,id),UNIQUE(tenant_id,producer_service,source_event_id,user_id,purpose),
 CHECK((purpose='ORDINARY' AND project_id IS NOT NULL) OR (purpose='MANDATORY' AND project_id IS NULL))
);
CREATE INDEX notifications_inbox_idx ON taska.notifications(tenant_id,user_id,created_at DESC,id DESC);
CREATE INDEX notifications_unread_idx ON taska.notifications(tenant_id,user_id,created_at DESC,id DESC) WHERE read_at IS NULL;
CREATE TABLE taska.notification_delivery_requests(
 tenant_id uuid NOT NULL,id uuid NOT NULL DEFAULT gen_random_uuid(),user_id uuid NOT NULL,notification_id uuid,
 producer_service text NOT NULL,source_event_id uuid NOT NULL,channel text NOT NULL CHECK(channel IN ('EMAIL','TELEGRAM')),
 purpose text NOT NULL CHECK(purpose IN ('ORDINARY','MANDATORY')),
 project_id uuid,issue_id uuid,notification_type text NOT NULL,policy_version text NOT NULL,
 contact_version bigint NOT NULL CHECK(contact_version>0),telegram_version bigint,
 CHECK(channel<>'TELEGRAM' OR (telegram_version IS NOT NULL AND telegram_version>0)),
 status text NOT NULL DEFAULT 'PENDING' CHECK(status IN ('PENDING','ACCEPTED','DELIVERED','FAILED','CANCELLED')),
 created_at timestamptz NOT NULL DEFAULT now(),updated_at timestamptz NOT NULL DEFAULT now(),
 PRIMARY KEY(id),UNIQUE(tenant_id,id),UNIQUE(tenant_id,producer_service,source_event_id,user_id,channel,purpose),
 FOREIGN KEY(tenant_id,notification_id) REFERENCES taska.notifications(tenant_id,id),
 CHECK(purpose<>'MANDATORY' OR channel='EMAIL')
);
CREATE TABLE taska.account_notification_settings(
 user_id uuid PRIMARY KEY,email varchar(320) NOT NULL,contact_version bigint NOT NULL CHECK(contact_version>0),
 email_version bigint NOT NULL DEFAULT 1 CHECK(email_version>0),telegram_version bigint NOT NULL DEFAULT 1 CHECK(telegram_version>0),
 email_enabled boolean NOT NULL DEFAULT true,telegram_enabled boolean NOT NULL DEFAULT false,
 telegram_chat_id bigint UNIQUE,telegram_user_id bigint UNIQUE,telegram_username text,telegram_name text,
 telegram_bot_username text,telegram_error text,updated_at timestamptz NOT NULL DEFAULT now()
);
COMMENT ON COLUMN taska.account_notification_settings.telegram_enabled IS 'Binding compatibility state only; ordinary opt-ins belong to tenant notification_preferences';
CREATE TABLE taska.account_processed_events(
 consumer text NOT NULL,event_id uuid NOT NULL,payload_hash text NOT NULL CHECK(payload_hash~'^[a-f0-9]{64}$'),
 user_id uuid NOT NULL,inbox_created integer NOT NULL,delivery_requests_created integer NOT NULL,
 processed_at timestamptz NOT NULL DEFAULT now(),PRIMARY KEY(consumer,event_id)
);
CREATE TABLE taska.account_notifications(
 id uuid PRIMARY KEY DEFAULT gen_random_uuid(),user_id uuid NOT NULL,notification_type text NOT NULL,
 title text NOT NULL,body text NOT NULL,producer_service text NOT NULL,source_event_id uuid NOT NULL,
 created_at timestamptz NOT NULL DEFAULT now(),read_at timestamptz,
 UNIQUE(producer_service,source_event_id,user_id)
);
CREATE TABLE taska.telegram_link_requests(
 user_id uuid PRIMARY KEY REFERENCES taska.account_notification_settings(user_id),link_id uuid NOT NULL UNIQUE,
 token_hash text NOT NULL UNIQUE,bot_username text NOT NULL,expires_at timestamptz NOT NULL,
 consumed_at timestamptz,candidate_chat_id bigint,candidate_user_id bigint,candidate_username text,candidate_name text
);
CREATE TABLE taska.telegram_updates(
 bot_username text NOT NULL,update_id bigint NOT NULL CHECK(update_id>=0),processed_at timestamptz NOT NULL DEFAULT now(),
 PRIMARY KEY(bot_username,update_id)
);
CREATE TABLE taska.account_message_deliveries(
 id uuid PRIMARY KEY DEFAULT gen_random_uuid(),dedup_key text NOT NULL UNIQUE,
 channel text NOT NULL CHECK(channel IN ('EMAIL','TELEGRAM')),purpose text NOT NULL DEFAULT 'TELEGRAM_CONTROL'
 CHECK(purpose IN ('SECURITY','TELEGRAM_CONTROL')),user_id uuid,notification_id uuid REFERENCES taska.account_notifications(id),
 contact_version bigint,reply_chat_id bigint,reply_text text,bot_username text,
 status text NOT NULL DEFAULT 'PENDING' CHECK(status IN ('PENDING','ACCEPTED','DELIVERED','FAILED','CANCELLED')),
 created_at timestamptz NOT NULL DEFAULT now(),updated_at timestamptz NOT NULL DEFAULT now(),
 CHECK((channel='EMAIL' AND purpose='SECURITY' AND user_id IS NOT NULL AND notification_id IS NOT NULL AND contact_version>0 AND reply_chat_id IS NULL)
 OR(channel='TELEGRAM' AND purpose='TELEGRAM_CONTROL' AND reply_chat_id IS NOT NULL AND reply_text IS NOT NULL AND user_id IS NULL))
);
REVOKE ALL ON ALL TABLES IN SCHEMA taska FROM PUBLIC;
GRANT SELECT,INSERT,UPDATE,DELETE ON taska.account_notification_settings,taska.account_notifications,
 taska.account_processed_events,taska.telegram_link_requests,taska.telegram_updates,taska.account_message_deliveries TO taska_notification_app;
