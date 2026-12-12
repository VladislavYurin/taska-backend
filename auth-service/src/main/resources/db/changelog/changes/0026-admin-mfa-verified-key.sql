--liquibase formatted sql
-- changeset taska:0026-admin-mfa-verified-key
-- comment: Повтор успешного подтверждения входа узнаёт о результате без повторной выдачи токенов.
ALTER TABLE taska.confirmation_challenges ADD COLUMN verified_key uuid
    CHECK (verified_key IS NULL OR (purpose = 'ADMIN_LOGIN' AND consumed_at IS NOT NULL));
