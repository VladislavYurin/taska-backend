SET LOCAL ROLE taska_notification_migrator;
ALTER TABLE taska.account_private_deliveries DROP CONSTRAINT account_private_deliveries_purpose_check;
ALTER TABLE taska.account_private_deliveries ADD CONSTRAINT account_private_deliveries_purpose_check
 CHECK(purpose IN ('ACCOUNT_RECOVERY','ACCOUNT_CONFIRMATION','ADMIN_LOGIN','CHANGE_EMAIL','EMAIL_CHANGE_SECURITY','DELETE_ACCOUNT'));
ALTER TABLE taska.account_private_deliveries ADD COLUMN channel text NOT NULL DEFAULT 'EMAIL'
 CHECK(channel IN ('EMAIL','TELEGRAM'));
ALTER TABLE taska.account_private_deliveries ADD CONSTRAINT account_private_delivery_channel_purpose_check
 CHECK(channel='EMAIL' OR purpose='DELETE_ACCOUNT');
