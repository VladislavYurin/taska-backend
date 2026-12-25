# Design

## Context

См. proposal.md. BillingConfiguration уже повторно авторизует RPC, но вызывает actorMembershipForSelectedWebRead и для selectedWeb. ManagedDomainReads.denied не задаёт details.code. TenantMembershipMutationService использует generation из сессии даже для leave; selectedWeb намеренно не содержит generation.

## Goals / Non-Goals

Сохранить текущие подписи, primary роль/MFA/session, RLS и транзакционные границы. Не добавлять финансовых прав из entitlement, admin PAT self-leave, поиск каталога или новый API.

## Decisions

- Добавить getEntitlement в read-only target и пропускать только проверенный selectedWeb после guard.authorize. Обычные credentials продолжают primary membership check.
- ManagedDomainReads сообщает типизированный отказ членства без изменения прежнего details. Только NativeNotificationPolicy преобразует этот тип в MEMBERSHIP_INACTIVE. Ошибки primary и другие отказы не переклассифицируются; контракт выпуска PAT сохраняется.
- Добавить точный LeaveTenant в administrative native allowlist с mutation-уровнем. В доменной команде различать обычный административный обход и собственный выход из selectedWeb. Выход всегда проверяет активную строку собственного членства под существующим tenant/account lock.
- Для selectedWeb leave без If-Match использовать первичную версию строки в атомарном изменении, без вымышленного membershipGeneration. Отдельный digest v3 включает явный expectedVersion либо маркер отсутствия. Старый v1 обычных сессий сохраняется. Повтор старого ключа читает только собственную квитанцию и не удаляет новое членство.
- Время новой квитанции нормализуется до микросекунд до записи в PostgreSQL: первый ответ и replay совпадают целиком, включая timestamps.
- Сетевые проверки роли и сессии выполняются существующим RPC guard до транзакции. В транзакцию сетевые вызовы не добавляются.

## Risks / Trade-offs

- MEMBERSHIP_INACTIVE закрывал старый UI → зависимость UI #184 уже merged, rollout требует совместимой сборки.
- Admin session не имеет membership fence → current row проверяется под блокировкой; If-Match сохраняется, если явно передан; повтор защищён stable digest/receipt.
- Расширение generic allowlist → доменный слой по-прежнему запрещает self-leave admin integration и проверяет реальное членство.

## Migration Plan

Миграций и proto-изменений нет. Обновить общий grpc-common-lib и потребителей вместе; совместимый UI #184 должен быть установлен до backend. Стенд в рамках задачи не проверяется и не изменяется.
