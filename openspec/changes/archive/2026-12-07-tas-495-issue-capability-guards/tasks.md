# Tasks

## 1. Authoritative quota reads

- [x] 1.1 Добавить service-only storage summary и read-only ledger snapshot; проверить tenant/purpose/scopes и отсутствие policy recursion PostgreSQL/mTLS тестами; описать trust edge.
- [x] 1.2 Добавить issue-owned current MAX и проверку entitlement versions; проверить 50/>50, storage sum и missing/stale sources без разрешающего fallback.

## 2. Domain integration

- [x] 2.1 Подключить aggregate к issue/ancillary mutations и new uploads; проверить READ_ONLY и сохранность issue/history/outbox/usage, administrative audit и accepted confirm.
- [x] 2.2 Обновить TASK-QUOTAS/attachment docs и сценарии; docs-check и strict OpenSpec должны пройти.

## 3. Integration verification

- [x] 3.1 Выполнить применимые harness module/IT, собственный REST/mTLS E2E; проверить actual counts и cleanup.
- [x] 3.2 Провести current-head manual/AI review, устранить подтверждённое и повторить затронутый E2E.

## Workflow follow-up

- Синхронизировать main spec и архивировать завершённый change, проверить архив.
- Дождаться required CI на финальном head, слить в develop и закрыть TAS-495 в Jira.
