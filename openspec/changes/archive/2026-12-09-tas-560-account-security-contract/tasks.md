# Tasks

## 1. Email change и violations

- [x] 1.1 Добавить resendsRemaining, точный cooldown и RESEND_LIMIT через proto/receipts/REST; проверить PostgreSQL success/refusal/replay и обновить контракт.
- [x] 1.2 Добавить причины полей и passwordless reauth; проверить gateway HTTP и auth PostgreSQL, сохранить privacy и старый fallback.

## 2. Account deletion

- [x] 2.1 Реализовать readiness, Telegram и outcome; проверить конфигурационные отказы без эффектов, remote ambiguity и HTTP mapping, обновить contracts/документацию.
- [x] 2.2 Различать ACCOUNT_DELETING и безопасный повтор изменённого запроса; проверить собственный/чужой bearer, TTL и единственность операции.
- [x] 2.3 Добавить tenant SQL миграцию resolutions и admission code; проверить upgrade/Root PostgreSQL и соответствие CancelCreation.

## 3. Интеграция и ревью

- [x] 3.1 Выполнить harness plan, применимую Java/proto consumer/config матрицу, docs-check и OpenSpec validation; сверить свежие ненулевые XML.
- [x] 3.2 Создать PR в develop, разобрать актуальный AI review и blocking threads; повторить account_deletion_e2e.py с унаследованным email E2E на проверяемом head, подтвердить cleanup.

## Workflow follow-up

- После archive дождаться CI/AI review окончательного head, повторить account_deletion_e2e.py с унаследованными email сценариями и cleanup перед merge.

- Синхронизировать specs и архивировать завершённый change, проверить archive.
- Влить проверенный PR в develop в рамках поручения пользователя и обновить Jira до Готово.
