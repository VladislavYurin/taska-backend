# Готовые операции компаний — TAS-536

Авторитетный HTTP-контракт — [static OpenAPI](src/main/resources/static/openapi.yml).
TAS-536 публикует только 15 существующих команд/чтений, включая уже опубликованный
список участников. Вход TAS-328, приглашения TAS-335/336/339 и восстановление пароля
TAS-327 остаются отдельными задачами; blueprint явно помечает эти границы.

| Метод и путь `/api/v1` | Владелец и текущий доступ |
| --- | --- |
| POST `/auth/tenant-sessions` | auth; WEB_GLOBAL, tenants:select, текущее membership выбранной компании |
| DELETE `/auth/tenant-sessions/{sessionId}` | auth; WEB_GLOBAL, собственная сессия |
| POST `/auth/web-sessions/refresh` | auth; публичный маршрут с refresh credential |
| POST `/tenants` | tenant; WEB_GLOBAL, tenants:create |
| GET `/tenants/{tenantId}/operations/{operationId}` | tenant provisioning: исходный web actor; PROJECT_DELETE: project ACL |
| POST `/tenants/{tenantId}/cancel-creation` | tenant; собственник, WEB_GLOBAL/WEB_TENANT |
| GET `/tenants/{tenantId}/members` | tenant + auth profiles; current tenant membership/read |
| PATCH `/tenants/{tenantId}/members/{userId}/role` | tenant; current TENANT_ADMIN/write |
| PATCH `/tenants/{tenantId}/members/{userId}/state` | tenant; current TENANT_ADMIN/write |
| DELETE `/tenants/{tenantId}/members/{userId}` | tenant; current TENANT_ADMIN/write |
| POST `/tenants/{tenantId}/leave` | tenant; собственное membership/write |
| GET `/tenants/{tenantId}/quotas` | tenant + billing + issue summary; current membership/read |
| GET `/tenants/{tenantId}/projects/{projectId}/task-quota` | issue; current tenant/project ACL/read |
| GET `/billing/plans` | billing; публичные опубликованные тарифы |
| GET `/tenants/{tenantId}/billing/entitlement` | billing; current tenant membership/read |

Команды требуют исходный UUID `Idempotency-Key`. Cancel и изменение/удаление участника
требуют `If-Match`; leave требует только `confirmed=true`, без If-Match.
Владелец и последний активный администратор защищены правилами tenant-service.
WEB_GLOBAL без tenant binding не становится tenant admin из-за своей глобальной роли.
Новые membership REST не добавляют административных обходов к готовым RPC.

Ответы имеют `Cache-Control: private, no-store`. Gateway переносит только явно
перечисленные публичные поля protobuf; Tenant сохраняет `creationOperationId`,
`creationKind`, `planVersionId`. Агрегат квот содержит SEAT/PROJECT/STORAGE_BYTES,
не содержит projectId; TASK_LIFETIME читается отдельно с project ACL.
Credential errors сохраняют `details.code`; общий пересмотр legacy errors — TAS-541.

Общий operations URL сначала проверяет tenant provisioning, затем только при NOT_FOUND
проверяет PROJECT_DELETE. PERMISSION_DENIED/UNAVAILABLE не запускают fallback.
Tenant PAT/OAuth идут сразу в project owner: provisioning допускает только web session.
Для глобального web actor project fallback заново запрашивает у auth текущие права
администратора и MFA; он не преобразует account scope в tenant authority сам.
Если эта дополнительная admin-проверка отказывает в доступе, сохраняется исходный
404 tenant owner: недоступная/чужая операция не становится видимой через fallback.
Это не маскирует первичные credential errors, UNAUTHENTICATED или UNAVAILABLE.

## Подключение

Требуются native auth/tenant/billing/project/workflow/issue, managed mTLS/JWS trust,
ключи access/refresh, cursor keys и актуальные primary authorities. Стандартные
host/port задаются настройками существующих клиентов; owned harness явно использует
9090. `TenantNativeRpcConfiguration` создаёт billing/workflow stubs только при
`taska.rpc.context.enabled=true` через `ManagedDomainReads`.

Служебные связи должны быть разрешены по точным RPC/action/scopes:

| Issuer → audience | RPC | Purpose / scopes |
| --- | --- | --- |
| api-gateway → billing-service | BillingService/ListBillingPlans | billing / read, tenant NONE |
| tenant-service → billing-service | BillingService/ResolvePublishedPlan | billing / read,catalog:resolve, tenant NONE |
| tenant-service → tenant-service | TenantProvisioningService/ResumeTenantProvisioning | provisioning / write,provisioning:write |
| tenant-service → workflow-service | WorkflowProvisioningService/ProvisionTenantWorkflow | provisioning / write,provisioning:write |
| tenant-service → billing-service | BillingProvisioningService/InitializeSubscription | provisioning / write,provisioning:write |
| tenant-service → issue-service | ProjectQuotaReadService/GetTenantTaskQuotaSummary | billing / read |

SERVICE identity совпадает с issuer; последние четыре связи tenant-bound.
`TENANT_MEMBERSHIP_READERS`, если переопределён, должен включать billing-service
для первичной проверки участников на public entitlement. Пользовательские связи,
первичное membership и обогащение списка профилями также
обязательны. Полный пример конфигурации для собственных фикстур —
[runner](../scripts/harness/tenant_management_e2e.py), это не deployment-конфигурация.

FREE creation дополнительно требует действующих identity/HMAC/purpose adapters из
[FREE eligibility](../tenant-service/FREE-ELIGIBILITY.md). TAS-536 не заменяет их
фиктивным разрешением. Без них FREE возвращает 503 до записи компании. PAID
провиженинг проходит существующие RPC и заканчивается AWAITING_PAYMENT, не ACTIVE.
Оплата, native вход, миграция существующих данных и активация общего стенда не
подтверждаются локальными тестами. Включение trusted режима отвергает прежние
unbound JWT/PAT, включая MCP-клиентов; нужен согласованный переход пользователей.

## Проверка

Gateway HTTP/projection tests проверяют контракты и owner fallback. Auth и tenant
PostgreSQL tests проверяют текущие scopes/ошибки; issue authority test ограничивает
служебный агрегат. Запускаются полные проверки затронутых модулей по
[матрице](../docs/agents/verification.md), включая явные auth/issue IT.

`python3 scripts/harness/tenant_management_e2e.py` поднимает семь приложений,
собственные базы и managed trust, вызывает 15 REST операций, проверяет отказы,
сохранность состояния, retry/версии и PROJECT_DELETE. FREE без внешних authorities
проверяется как отказ с сохранностью состояния; это не успешная FREE активация.
После финальных исправлений/review прогон повторяется. Результаты и секреты остаются
в приватном временном каталоге `taska-tenant-management-<checkout>` вне Maven target;
cleanup использует подписанное состояние запуска.

## Публикация TAS-573

Пятнадцать исходных операций отмечены в OpenAPI признаком x-tas-536-ready-contract. Дополненные cancel-creation, role, state, remove, leave и quotas сохраняют проверку сессии. Шлюз и до публикации этих маршрутов отклонял PAT и делегированные токены для неизвестных путей. Прежняя политика явно зафиксирована как x-pat-scope=session.

Изменение роли или состояния возвращает только факты членства. TenantMembershipChangeDto содержит пустые строки displayName и email, поскольку команда не запрашивает профиль у auth-service. Клиенту для показа профиля следует использовать listTenantMembers. Выход и удаление возвращают HTTP 202 и OperationDto. Проверка ApiContractIntegrationTest сверяет опубликованные документы, исходный состав пятнадцати операций, заголовки, схемы тел и ответов.
