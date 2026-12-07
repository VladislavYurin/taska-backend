# Tasks

## 1. Хранение и атомарность

- [x] 1.1 Добавить append-only миграцию issue_links с composite FK, tenant uniques, FORCE RLS и cleanup; подтвердить app LOGIN интеграционными тестами и обновить описание native схемы.
- [x] 1.2 Реализовать store: блокировка пары, atomic versions/history/outbox/audit, create/delete duplicate semantics; проверить concurrent reverse/create/delete и rollback при сбое эффекта настоящим Postgres.

## 2. Доступ и публичные представления

- [x] 2.1 Реализовать native API/RPC с actor/context и ACL обоих концов, административной authority; проверить чужие tenant/project/actor, отсутствие прав и expired permit без записи.
- [x] 2.2 Добавить безопасные list/details/history и существующие viewLinkType/target DTO; проверить удалённую цель, обратное направление и отсутствие утечек; синхронизировать OpenAPI, TENANT-API и E2E-21.

## 3. Проверка интеграции и ревью

- [x] 3.1 Выполнить harness check для issue-service с явными IT, затронутые gateway/contract проверки, docs-check и strict OpenSpec validate; сверить фактические XML/counts без пропусков.
- [x] 3.2 Создать отдельный PR, проверить актуальный CI/AI review и устранить подтверждённые дефекты; после финальных правок выполнить собственный REST/mTLS E2E links и применимую регрессию, подтвердить cleanup.

## Workflow follow-up

- Синхронизировать основную спецификацию и архивировать выполненный change, проверить strict validation.
- После актуальных required checks и отсутствия блокирующих замечаний слить отдельный PR в develop по разрешению пользователя; обновить Jira и фактический статус deployment.
