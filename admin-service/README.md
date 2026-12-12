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

## Платформенный аудит и повтор outbox

`GET /api/v1/readonly/audit-entries` в trusted-режиме доступен только с `WEB_GLOBAL`, явным `X-Admin-Scope: PLATFORM` и READ. Фильтр `actorUserId` относится к историческим записям. Право просматривать журнал не следует из владения компанией. Поля `oldValue` и `newValue` ограничены техническими сведениями. Приватный текст legacy-записей и содержимое квитанций не возвращаются.

`POST /api/v1/admin/outbox/{service}/{eventId}/retry` требует MODIFY. Для `auth` применяется PLATFORM, для `project` и `issue` выбрана административная сессия соответствующей компании. Чужой eventId неотличим от отсутствующего. Проверка актуальной роли, MFA и сессии обязательна при каждом вызове. Действие не меняет блокировку аккаунта, membership и историю задач.

1. Применить в admin_db [миграцию 0005](src/main/resources/db/changelog/changes/0005-platform-audit.sql). Ранее записанные операции получают канал LEGACY и неизвестное поколение 0. Для прикладной роли журнала оставить INSERT и SELECT. UPDATE блокирует триггер. Квитанции защищены от DELETE. Будущая процедура хранения разрабатывается отдельно.
2. Обновить auth-service, admin-service и gateway. В managed trust для `api-gateway → admin-service` разрешить `ru.taska.admin.v1.AdminService/ListAuditEntries` с `listAuditEntries`, `WEB_GLOBAL / read / NONE` и `RetryOutboxEvent` с `retryOutboxEvent`, `WEB_GLOBAL / write / NONE` и `WEB_TENANT / read,write / BOUND`. Для `gatewayRequest` дополнительно требуется `WEB_GLOBAL / write / NONE`. Все правила имеют purpose USER. Откат приложений совместим с добавочными полями, перед откатом убрать новые правила.
3. Для scoped retry в сервисных БД выдать отдельным ролям SELECT по `id, tenant_id, status, attempts, processing_started_at` и UPDATE только по `status, last_error_message, processing_started_at`. Для глобальной auth_db исключить отсутствующий `tenant_id`. В tenant-БД нужны принудительная RLS и policy с `app.tenant_id`. Чтение payload не требуется.
4. Перед UPDATE в admin_db записывается `RETRY_OUTBOX_REQUESTED`. В БД владельца один запрос блокирует исходную строку, проверяет статус и срок и меняет только техническое состояние. Вторая запись `RETRY_OUTBOX_EVENT` связывается через `operation_id` с результатом SUCCEEDED, REJECTED, NOT_FOUND или UNKNOWN. Нет общей транзакции двух БД. Если осталась только первая запись или результат UNKNOWN, сверить исходный eventId и статус владельца перед дальнейшими действиями. Отправка запроса заново вслепую недопустима.

`case_id` и `case_event_key` задают уникальную квитанцию случая, для `DELIVERY_PERMIT_CONSUMED` дополнительно уникален `permit_id`. Оба конфликта возвращают 23505. Для некорректной формы и изменения квитанции ожидается 23514. `details_json` содержит только поля разрешённого типа события. Выдачу архива реализует TAS-482, решения о хранении относятся к TAS-520.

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
