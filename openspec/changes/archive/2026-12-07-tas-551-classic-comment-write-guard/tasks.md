# Tasks

## 1. Ранний отказ legacy comment mutation

- [x] 1.1 Добавить lazy guard в три команды комментариев; unit tests подтверждают ранний TENANT_REQUIRED, отсутствие доменных вызовов, сохранение валидации и проход verified tenant.
- [x] 1.2 Описать HTTP 400/details.code=TENANT_REQUIRED в REST и приёмке; docs-check и OpenAPI parity проходят.

## 2. Сквозная регрессия и ревью

- [x] 2.1 Добавить owned classic E2E для трёх отказов и неизменности comments/history/watchers/outbox; запуск завершается PASS и cleanup PASS.
- [x] 2.2 Выполнить issue-service verify и обязательные IT по harness, gateway проверки контракта; проверить реальные counts и отсутствие skipped.
- [x] 2.3 Проверить итоговый diff/AI review и повторить classic/native subresource E2E после ревью; доказательства head/tree и cleanup сохранить вне Git.

## Workflow follow-up

- Синхронизировать specs и архивировать полностью выполненный change, проверить strict validation.
- Проверить финальные PR CI/review и слить отдельный PR в develop по разрешению пользователя; обновить Jira.
