# Tasks

## 1. Контракт и сессии

- [ ] 1.1 Добавить 15 согласованных REST-операций и нужные схемы в static OpenAPI, явно описать deferred задачи; проверить согласованность blueprint, генерацию и отсутствие конфликтов mappings.
- [ ] 1.2 Подключить create/revoke tenant session и public refresh через существующий auth RPC; проверить current global session, повтор ключа, revoke/refresh и отказы без утечки токенов.

## 2. Компания и участники

- [ ] 2.1 Подключить create/cancel/operation и сохранить PROJECT_DELETE; проверить global own creation, tenant isolation, admin fallback, unavailable без маскировки и поля создания Tenant.
- [ ] 2.2 Подключить role/state/remove/leave и сохранить list; проверить headers/version/idempotency, запрет owner/недостаточной роли, no mutation on refusal; описать контракт.
- [ ] 2.3 Подключить quotas/project quota/plans/entitlement, проверить публичность safe metadata и current tenant/project checks; сохранить machine-readable credential errors с targeted auth/gateway тестами.

## 3. Сквозная проверка

- [ ] 3.1 Выполнить применимые harness gateway/auth и затронутых сервисов, явные auth IT, docs-check и strict OpenSpec; сверить отчёты и фактические counts.
- [ ] 3.2 Создать отдельный PR, разобрать актуальное AI/manual review и CI, повторить own REST/mTLS E2E 15 операций и PROJECT_DELETE после правок; подтвердить cleanup и явно описать границы stage проверки.

## Workflow follow-up

- Синхронизировать основную спецификацию и архивировать завершённый change, проверить строгую валидацию.
- По разрешению пользователя слить в develop после проверок, обновить Jira и отдельно проверить deployment.
