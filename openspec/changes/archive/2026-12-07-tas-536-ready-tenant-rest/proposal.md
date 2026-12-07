# Proposal

## Why

TAS-536: готовые операции auth/tenant/billing существуют в gRPC, но большинство не опубликованы в REST, поэтому клиент компаний получает 404. Согласованное решение TAS-552 ограничивает эту задачу первыми 15 готовыми операциями.

## What Changes

- Опубликовать create/revoke tenant session, refresh web session, create/cancel tenant, tenant operation, member list/role/state/remove/leave, tenant/project quota, billing plans/entitlement.
- Сохранить уже готовый listTenantMembers и чтение PROJECT_DELETE на общем пути operations; добавить чтение операции создания своим global web actor без выдачи ему полномочий tenant.
- Передавать поля создания Tenant и устойчивые details.code для отказов проверки credential, tenant binding, MFA и отзыва.
- Согласовать static OpenAPI с blueprint и явно пометить отложенные операции TAS-328/335/336/339/327. Фронтенд, новые бизнес-процессы этих задач и реальные платежи не входят.
- Описать prerequisites trusted/native окружения и несовместимость legacy unbound credentials при его включении; локальный E2E не считать доказательством активации общего стенда.

## Capabilities

### New Capabilities

- `tenant-management-rest`: публичные REST-команды управления сессиями компании, её жизненным циклом, участниками, квотами и чтением тарифов с существующей gRPC authority.

### Modified Capabilities

Нет: правила уже существующих удаления проектов, ownership transfer, профиля и restrictions сохраняются.

## Impact

Gateway authoritative OpenAPI, контроллеры, trusted gRPC adapters и routing credential context; точечные details.code в auth-service. Владелец данных и бизнес-решений остаётся в существующих сервисах. Проверки: gateway/auth, потребители общего контракта при его изменении, own REST/mTLS E2E с двумя компаниями, сохранение PROJECT_DELETE regression. Merge в develop выполняется по поручению пользователя и запускает штатный deployment; факт развёртывания проверяется отдельно.
