# plan-terms-notices Specification

## Purpose

Предупреждать существующие компании об изменении опубликованных условий тарифа и применять их по проверяемой дате, сохраняя финансовую историю и данные компании.

## Requirements

### Requirement: Durable mandatory owner notice anchors warning
Система SHALL создавать обязательный inbox текущему owner (тип PLAN_TERMS_NOTICE) и email delivery при обнаружении новой версии выбранного тарифа. Additive receipt NotificationAdmission SHALL содержать mandatory_inbox_id и inbox_created_at. Единственный warning clock SHALL начинаться от durable inboxCreatedAt; default30 полных суток, общая настройка1..365 дней. Сбой email SHALL сохранять inbox и дату, оставляя повторяемую доставку.

#### Scenario: Потерянный receipt и повтор worker
- **WHEN** обязательный inbox создан, ответ потерян и worker повторяет notice после restart
- **THEN** возвращается исходный inbox receipt, новая запись/новый отсчёт не создаются; email retry не меняет дату

#### Scenario: Временный отказ notification authority
- **WHEN** текущий owner/contact или обязательный inbox недоступен
- **THEN** новые условия не применяются, pending notice сохраняется для retry; queued event не считается началом предупреждения

### Requirement: FREE and paid use their own effective boundary
Для существующей FREE-компании effectiveAt SHALL равняться inboxCreatedAt+warning. Для paid SHALL использоваться первая UTC monthly anchor boundary не раньше этой даты, с исходным anchor day/time и clamp для коротких месяцев. Новая компания SHALL сразу получать условия выбранной опубликованной версии.

#### Scenario: FREE без месячного ожидания
- **WHEN** warning заканчивается внутри календарного месяца
- **THEN** до effectiveAt действуют старые лимиты, на effectiveAt действуют новые без дополнительной границы

#### Scenario: Paid short month и точное равенство
- **WHEN** paid anchor day31, конец warning совпадает с clamped monthly boundary либо попадает после неё
- **THEN** effectiveAt равен совпавшей границе либо следующей индивидуальной границе соответственно; email/date retry его не меняет

### Requirement: Applying terms preserves independent state
Worker SHALL однократно применять опубликованные условия под subscription serialization. Invoices, paid period snapshots, money facts, voluntary plan-change operation, independent restrictions, memberships и lifetime usage SHALL сохраняться. Более новая применённая версия либо смена plan code SHALL исключать downgrade устаревшим notice.

#### Scenario: Concurrent apply and changed subscription
- **WHEN** два worker исполняют один due notice либо компания уже выбрала другой план
- **THEN** происходит один переход версии либо notice становится SUPERSEDED; нет двойного outbox/snapshot или возврата к старому плану

#### Scenario: Предел ниже текущего использования
- **WHEN** наступила дата новых лимитов и usage превышает новый предел
- **THEN** существующий evaluator возвращает READ_ONLY для ограниченных операций, данные и lifetime count сохраняются; разрешённые recovery actions остаются по общей policy

#### Scenario: Уже оплаченный будущий период стал текущим
- **WHEN** добровольный оплаченный период стал текущим одновременно со сроком старого уведомления каталога
- **THEN** подтверждённый выбор имеет приоритет; старое notice становится SUPERSEDED, финансовая история и независимые намерения сохраняются, повторная добровольная операция не создаётся

### Requirement: Announced conditions are visible separately
Subscription API (billing-catalog.proto и защищённый GET /api/v1/tenants/{tenantId}/billing/subscription) SHALL отдельно показывать currentTerms и объявленную версию announcedTerms с source=CATALOG_NOTICE, её цену/лимиты/capabilities и effectiveAt, не смешивая её с добровольной сменой плана. Текущие effective entitlement и frozen paid history SHALL оставаться различимыми.

#### Scenario: Read before and after effectiveAt
- **WHEN** авторизованный owner/scoped administrator читает subscription до и после effectiveAt
- **THEN** API показывает текущие и объявленные условия/дату, затем applied state; чужой tenant не получает этих данных

### Requirement: Worker authority and complete coverage
Автоматическая обработка SHALL охватывать зарегистрированные billing subscriptions ограниченными проходами с retry. PlanTermsService.Run/RunTenant и PlanTermsOwnerService.GetOwner SHALL использовать существующие registry guards сервисов. Каждый tenant effect SHALL требовать свежую exact-purpose SERVICE authority и RLS scope. Глобальный dispatch index SHALL раскрывать только routing UUID, без financial/profile payload; обычный web/PAT/OAuth не запускает worker.

#### Scenario: Wrong purpose and tenant binding
- **WHEN** вызывающий подменяет purpose, issuer, tenant или scopes worker RPC
- **THEN** отказ происходит до tenant effects; состояние A/B и очередь не меняются

#### Scenario: Bounded scan and unavailable tenant
- **WHEN** subscriptions больше одного batch, одна компания временно недоступна, процесс перезапущен
- **THEN** cursor проходит остальные компании и возвращается к retry; неподтверждённое notice не применяет условия
