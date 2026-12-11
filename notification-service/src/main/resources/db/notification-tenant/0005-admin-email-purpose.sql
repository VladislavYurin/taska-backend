SET LOCAL ROLE taska_notification_migrator;
ALTER TABLE taska.account_private_deliveries DROP CONSTRAINT account_private_deliveries_purpose_check;
ALTER TABLE taska.account_private_deliveries ADD CONSTRAINT account_private_deliveries_purpose_check
 CHECK(purpose IN ('ACCOUNT_RECOVERY','ACCOUNT_CONFIRMATION','ADMIN_LOGIN','CHANGE_EMAIL','EMAIL_CHANGE_SECURITY','DELETE_ACCOUNT','ADMIN_EMAIL_ENROLLMENT'));
RESET LOCAL ROLE;
