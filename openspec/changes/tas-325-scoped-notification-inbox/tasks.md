# Tasks

## 1. Storage и current primary reads

- [x] 1.1 Добавить native clean schema/app-role/FORCE RLS и tenant/global keys; проверить реальным PostgreSQL, rollback и отказом небезопасного startup; описать rollout.
- [x] 1.2 Добавить private current contact auth API/version и bounded project scopes/recipient reads; проверить mTLS/purpose/scope, contact monotonicity и отсутствие email из неподтверждённого payload.

## 2. Inbox и preferences

- [x] 2.1 Реализовать native list/count/read-one/read-all с current ACL и independent tenant preferences; PostgreSQL/RPC тесты должны сохранять B при изменении A и скрывать отозванные данные.
- [x] 2.2 Разделить global Telegram/contact persistence и tenant opt-ins; проверить global binding/replay и неизменность другой компании, обновить контракт/документацию.
- [x] 2.3 Добавить optional inAppEnabled/effective availability/tenantId в proto/OpenAPI/gateway; проверить mapper, validation и static contract parity, сохранить classic regression.

## 3. Purpose admission

- [x] 3.1 Реализовать signed producer ingress, tenant/producer/event hash dedup и current ordinary recipient/flag checks; проверить конкурентный повтор, конфликт и отсутствие off→on backfill.
- [x] 3.2 Реализовать отдельные account security и mandatory owner inbox/email pending receipts; проверить current owner, opt-out/off, email failure и отсутствие ложного delivered; описать границу TAS-326.

## 4. Сквозная проверка

- [ ] 4.1 Пройти применимые module/IT checks с actual counts и собственный REST/mTLS/PostgreSQL E2E с cleanup; stage/SMTP/Telegram dispatch не заявлять выполненными.
- [ ] 4.2 Провести current-head manual/AI review, исправить подтверждённое и повторить затронутый E2E.

## Workflow follow-up

- Синхронизировать main spec, архивировать change и проверить strict/archive/doc/harness consistency.
- Проверить required CI на финальном head, слить отдельный PR в develop, закрыть TAS-325 и повторно проверить очередь.
