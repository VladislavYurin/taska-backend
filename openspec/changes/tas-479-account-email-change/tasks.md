# Tasks

## 1. Identity и proof

- [x] 1.1 Добавить миграцию, key ring, re-auth, start/confirm/resend и receipts; проверить PostgreSQL success/refusal/attempts/replay/concurrency и описать policy в auth-service/EMAIL-CHANGE.md.

## 2. Контракты и доставка

- [x] 2.1 Реализовать signed RPC/web-only REST, static OpenAPI и blueprint; проверить контекст, validation/error mapping и parity тестами gateway/auth.
- [x] 2.2 Добавить private purposes/source/outbox, secretless old-address notice и USER_EMAIL_CHANGED invalidation; проверить transport/consumer/regression и обновить документацию доставки.

## 3. Интеграция и ревью

- [ ] 3.1 Выполнить harness plan/doctor, нужные module/IT checks, owned signed local E2E с почтовой фикстурой и recovery regression; сверить свежие reports без необоснованного PASS.
- [ ] 3.2 Создать отдельный PR TAS-479, исправить актуальные CI/AI/manual замечания, повторить затронутые E2E после final review и подтвердить отсутствие блокирующих замечаний.

## Workflow follow-up

- Синхронизировать main specs, архивировать только завершённый change, проверить strict validate/docs/harness.
- Обычное слияние в develop с разрешения пользователя, Jira «Готово», затем TAS-461 от свежего develop.
