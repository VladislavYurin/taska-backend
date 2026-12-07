# Design

## Context

Gateway публикует static OpenAPI, интерфейсы/DTO генерируются при сборке; REST использует GatewayRequestExecutor и проверенный context. Сервисы уже владеют бизнес-правилами, версиями и idempotency receipts. GetTenantOperation и ProjectDeletion.GetDeletion имеют разные владельцы при одном REST URL. WEB_GLOBAL несёт tenants:select/tenants:create, WEB_TENANT — read/write. Перенос tenantId из URL не создаёт authority.

## Goals / Non-Goals

**Goals:** вывести согласованные 15 операций, сохранить формы blueprint и текущую проверку actor/tenant/project, восстановить fields создания и коды отказов, проверить настоящий REST/mTLS путь.

**Non-Goals:** вход TAS-328, invitations TAS-335/336/339, recovery TAS-327; новый UI, платёжные команды, повторная реализация domain transactions, сброс или миграция данных общего стенда.

## Decisions

- Gateway валидирует форму, UUID, pagination и заголовки; сервисы остаются окончательной authority. MutationOptions получают canonical Idempotency-Key и unquoted If-Match. Ни один повтор не генерирует новый idempotency key.
- Clients делегируют ровно нужный scope, используют существующие mTLS channels, подписывают context и ограничивают deadline. Refresh — публичный REST с refresh credential в body, не требует действующего access token. Каталог тарифов публичен только в пределах уже реализованных опубликованных safe metadata.
- Операции сначала читаются у tenant-владельца. Только NOT_FOUND допускает обращение к владельцу PROJECT_DELETE; ошибки зависимостей не маскируются. Global web actor читает только свою принятую операцию создания, без tenant session; project deletion fallback для него проходит отдельную существующую проверку admin target в auth. Tenant-bound actor сохраняет tenant binding. Согласовать global getTenantOperation с действующим tenants:select без расширения account scopes на обычные domain routes.
- Существующие membership DTO и отображение Tenant переиспользуются; поля creationOperationId/creationKind/planVersionId не теряются. Структурированные бизнес-ошибки передаются через details.code; общий redesign legacy errors остаётся TAS-541.
- REST no-store для сессий и tenant-данных. Токены и refresh body не логируются. State принадлежит auth/tenant/project/billing; gateway не пишет их БД.
- Новый REST runner использует только свои Docker fixtures и полные текущие приложения. Проверяет 15 маршрутов, реальные отказы и отсутствие изменений, повтор ключа, версии, cross-tenant/project, refresh/revoke и regression PROJECT_DELETE.

## Risks / Trade-offs

Общий URL operations требует двух владельцев и дополнительных проверок при fallback, но сохраняет контракт клиента и старый PROJECT_DELETE. Активация trusted режима отвергает legacy unbound JWT/PAT; конфигурация и состояние стенда проверяются отдельно, локальный E2E не подменяет этот факт. Недоступные внешние зависимости фиксируются как пробел и связываются с задачей-владельцем, а не обходятся.

## Подключение существующих RPC

Готовым tenant RPC требуются runtime stubs и managed service context: catalog использует
`billing`, provisioning — `provisioning`; все связи перечислены по точному RPC/action.
Агрегат lifetime читается у issue-service служебным read с issuer/identity tenant-service,
purpose billing; этот путь не даёт project ACL или право создавать задачи.
FREE identity/HMAC/purpose authorities не имитируются; без них сохраняется отказ 503
до записи. PAID creation проходит реальные workflow/billing adapters и остаётся
AWAITING_PAYMENT до отдельного подтверждённого платежа.
Tenant PAT/OAuth на общем operations URL направляются сразу владельцу PROJECT_DELETE:
tenant provisioning эти credential kinds не принимает. Ошибка выполненного lookup
по-прежнему не маскируется fallback, кроме NOT_FOUND.

Агрегат GetTenantQuotas доступен текущему участнику с read. Root inventory для подсчёта
PROJECT выполняется от tenant-service по exact projectQuotaInventory/read; это не
разрешает project OPEN/PROVISION, пользовательский список проектов или project quota
без ACL. Billing entitlement отдельно проверяет current membership; financial документы
не получают этого допуска. Native issue профиль регистрирует готовый ProjectQuotaReadService.

Дополнительный global admin fallback после tenant NOT_FOUND сохраняет исходный 404
при PERMISSION_DENIED: иначе чужая creation operation меняет контракт на admin error.
Первичный credential denial, UNAUTHENTICATED и UNAVAILABLE не маскируются.
