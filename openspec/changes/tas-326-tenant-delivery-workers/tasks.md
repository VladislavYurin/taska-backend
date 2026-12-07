# Tasks

## 1. Durable queues

- [x] 1.1 Добавить append-only native migration и lease/CAS store; проверить RLS, concurrent claim/reclaim и stale completion в PostgreSQL, описать состояния.
- [x] 1.2 Добавить private delivery proto/guards и tenant/purpose dedup; проверить A/B и expiry через fake source, описать обязанности producers.

## 2. Workers

- [x] 2.1 Реализовать current recipient/destination/flag acceptance и независимые channel outcomes; проверить revoke/owner/contact/opt-out/accepted-before-off и отсутствие inbox дублей.
- [x] 2.2 Добавить ограниченные fakeable transports, timeout/backoff/attempt budget и safe logs; проверить SMTP secret errors и expired handle, описать at-least-once.
- [ ] 2.3 Подключить purpose-bound RPC и allowlisted scheduler; проверить неверные identity/purpose/scope и signed replay без default tenant, classic compatibility.

## 3. Integration

- [ ] 3.1 Выполнить применимые harness modules/IT, docs/OpenSpec и local owned E2E с fake transport на финальном коде, проверить cleanup.
- [ ] 3.2 Создать отдельный PR, проверить актуальные CI/AI/manual review и устранить подтверждённые дефекты; повторить затронутый E2E после ревью.

## Workflow follow-up

- Синхронизировать main spec и архивировать завершённый change, проверить результат.
- Нормально слить проверенный PR в develop с expected head и обновить Jira. Shared native rollout TAS-553 оставить открытым.
