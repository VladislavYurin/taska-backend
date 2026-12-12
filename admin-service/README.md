# admin-service

Backend для platform admin console.

## Область чтения в trusted-режиме

Для каталога, списка, отдельной строки и сводки проблемных событий требуется актуальная роль `GLOBAL_ADMIN` и действующая сессия с `ADMIN_EMAIL_MFA`. Проверку выполняет auth-service при делегировании. Gateway принимает ровно один из двух вариантов.

| Сессия | Выбор области | Доступные таблицы |
|---|---|---|
| Административная `WEB_TENANT` | Выбранная компания, без `X-Admin-Scope` | `project.projects`, `issue.issues`, `workflow.workflows`, `workflow.statuses`, `notification.notifications` и `outbox_events` проектов и задач |
| `WEB_GLOBAL` | Заголовок `X-Admin-Scope: PLATFORM` | `auth.users`, `auth.credentials` и `auth.outbox_events` |

Каталог возвращает пересечение физической схемы с [разрешёнными полями](src/main/java/ru/taska/service/readonly/AdminReadScope.java) и конфигурацией сервиса. В `credentials` видны идентификаторы, тип, провайдер, число попыток и временные метки. Нет хэшей, токенов и произвольных JSON. В сводке outbox содержимое события заменено на `{}`, а текст ошибки исключён. Фильтры и сортировка доступны только по открытым колонкам. В компании UUID другой компании возвращает такой же 404, как отсутствующий UUID. Счётчики относятся ко всем доступным сервисам в текущей области, `serviceKey` ограничивает выдачу событий.

### Подключение

1. Для компании настроить отдельного читателя с `SELECT` и RLS каждой БД. Запросы задают `app.tenant_id` и `app.actor_id` только на время транзакции. Не выдавать `BYPASSRLS`.
2. Обновить auth-service и admin-service, затем gateway. Для `api-gateway → api-gateway` разрешить `gatewayRequest` с `WEB_GLOBAL`, `read` и `NONE`. Сохранить существующий выбор административной сессии компании.
3. Для `api-gateway → admin-service` в managed trust разрешить только `ru.taska.admin.v1.AdminService/{GetCatalog,ListTableRows,GetTableRowById,GetProblematicOutboxEventsSummary}` с соответствующим lowerCamelCase action, purpose `USER`. Для каждого чтения требуются отдельные правила `WEB_GLOBAL / read / NONE` и `WEB_TENANT / read,write / BOUND`. Наличие `write` в выбранной сессии не делает чтение мутацией.
4. Проверить локальный сценарий `python3 scripts/harness/admin_read_scope_e2e.py`. Для отката убрать перечисленные правила и откатить приложения. Миграций нет.

Пользовательские PAT/OAuth и обычные tenant-роли доступа не получают. Для административного гранта нужен явный `PLATFORM` либо непустой набор с выбранной компанией. Выдачу и онлайн-проверку административных PAT/OAuth ведёт TAS-499. До её реализации провайдер отказывает таким credentials. В classic сохраняются прежние права, проекции и маскирование.

## Read-only доступ к БД сервисов

`admin-service` поднимает **5 отдельных** R2DBC connection + pool к:

- auth DB
- project DB
- issue DB
- workflow DB
- notification DB

Своя БД `admin_db` остаётся в `spring.r2dbc.*` (с Liquibase).

Health компоненты: `authDb`, `projectDb`, `issueDb`, `workflowDb`, `notificationDb`.

```bash
curl http://127.0.0.1:8086/actuator/health
```

### Env variables (Docker / Dokploy)

Внутри compose host имени БД — контейнеры (`auth-db`, …), порт Postgres **5432**.

```env
# auth
ADMIN_RO_AUTH_R2DBC_URL=r2dbc:postgresql://auth-db:5432/auth_db
ADMIN_RO_AUTH_R2DBC_USERNAME=admin_ro_auth
ADMIN_RO_AUTH_R2DBC_PASSWORD=change-me
ADMIN_RO_AUTH_POOL_INITIAL_SIZE=2
ADMIN_RO_AUTH_POOL_MAX_SIZE=10
ADMIN_RO_AUTH_POOL_MAX_IDLE_TIME_MINUTES=10

# project
ADMIN_RO_PROJECT_R2DBC_URL=r2dbc:postgresql://project-db:5432/project_db
ADMIN_RO_PROJECT_R2DBC_USERNAME=admin_ro_project
ADMIN_RO_PROJECT_R2DBC_PASSWORD=change-me
ADMIN_RO_PROJECT_POOL_INITIAL_SIZE=2
ADMIN_RO_PROJECT_POOL_MAX_SIZE=10
ADMIN_RO_PROJECT_POOL_MAX_IDLE_TIME_MINUTES=10

# issue
ADMIN_RO_ISSUE_R2DBC_URL=r2dbc:postgresql://issue-db:5432/issue_db
ADMIN_RO_ISSUE_R2DBC_USERNAME=admin_ro_issue
ADMIN_RO_ISSUE_R2DBC_PASSWORD=change-me
ADMIN_RO_ISSUE_POOL_INITIAL_SIZE=2
ADMIN_RO_ISSUE_POOL_MAX_SIZE=10
ADMIN_RO_ISSUE_POOL_MAX_IDLE_TIME_MINUTES=10

# workflow
ADMIN_RO_WORKFLOW_R2DBC_URL=r2dbc:postgresql://workflow-db:5432/workflow_db
ADMIN_RO_WORKFLOW_R2DBC_USERNAME=admin_ro_workflow
ADMIN_RO_WORKFLOW_R2DBC_PASSWORD=change-me
ADMIN_RO_WORKFLOW_POOL_INITIAL_SIZE=2
ADMIN_RO_WORKFLOW_POOL_MAX_SIZE=10
ADMIN_RO_WORKFLOW_POOL_MAX_IDLE_TIME_MINUTES=10

# notification
ADMIN_RO_NOTIFICATION_R2DBC_URL=r2dbc:postgresql://notification-db:5432/notification_db
ADMIN_RO_NOTIFICATION_R2DBC_USERNAME=admin_ro_notification
ADMIN_RO_NOTIFICATION_R2DBC_PASSWORD=change-me
ADMIN_RO_NOTIFICATION_POOL_INITIAL_SIZE=2
ADMIN_RO_NOTIFICATION_POOL_MAX_SIZE=10
ADMIN_RO_NOTIFICATION_POOL_MAX_IDLE_TIME_MINUTES=10
```

### Важно

- На проде / стенде **не** использовать superuser / `taska` для RO.
- У каждого datasource свой user с правами только `SELECT`.
- Локальные defaults в `application.yml` временно используют `taska`, чтобы можно было запускать без RO users.


## Политика email в Data (TAS-395)

По решению владельца от 26.10.2026 email показывается полностью во всех таблицах Data:
`auth.users.email`, `admin_audit_log.actor_email`, адреса настроек уведомлений,
очередей приглашений и попыток доставки, а также email внутри JSON outbox.
Ту же конфигурацию используют новые снимки административного аудита.

Read-only API доступен только GLOBAL_ADMIN. Пароли, хэши и секреты токенов,
включая `rawInviteToken` внутри payload, скрываются своими правилами.
Исторически замаскированные значения остаются в сохранённом виде; эта настройка
не восстанавливает исходные данные и не переписывает старый аудит.
