# Design

## Context

База develop 075071b содержит source-bound private delivery, AccountSecurityKeys, durable web sessions и tenant membership writers. Глобального account fence нет. Данные и транзакции остаются в БД владельцев; RLS нельзя обходить app-ролью.

## Goals / Non-Goals

**Goals:** три REST/RPC операции TAS-461, отдельный код EMAIL/TELEGRAM, полный integrity recheck, одна восстанавливаемая операция, немедленный access closure и безопасный lost-response retry.

**Non-Goals:** физическая очистка и массовое удаление членств TAS-494/496/520, финансовый операторский UI TAS-482, rollout TAS-553. Без внешнего provider E2E нельзя заявлять доставку реального Telegram.

## Decisions

1. Auth владеет challenges, keyed proofs, start receipts/rates и account_deletion_operations. Operation intent commit предшествует remote fence; любые network calls выполняются вне SQL transactions. Повтор продолжает сохранённый intent. Неопределённый ответ не снимает fence.
2. Все три gateway маршрута используют точный service-signed ACCOUNT_SECURITY RPC с ограниченными scopes. Raw bearer передаётся только в закрытом RPC к auth. Для нового действия auth самостоятельно выполняет обычный GatewayCredentialResolver и проверяет web kind. Для уже сохранённого operation допускается только exact hash ранее проверенного bearer и command; это read/resume существующего подтверждённого intent, без расширения обычного resolver и без общей авторизации отозванной сессией. Новая idempotency key для того же intent возвращает прежний ID. Receipt proof ограничен retention 24 часа; секреты не сохраняются.
3. Tenant-service владеет account_offboarding. Узкие SECURITY DEFINER функции с fixed search_path, explicit context и EXECUTE grants выполняют cross-company checks. User guards берутся в UUID порядке до tenant locks; locks компаний также отсортированы. Последний admin считается с исключением всех durable closed fences. Ownership проверяется первым, включая DELETING/AUTO_CLOSED согласно TAS-557.
4. Фиксированный tombstone users.account_deleted_at + BLOCKED/auth_version increment закрывает существующие пути авторизации без изменения enum-контракта. DB guard запрещает снятие tombstone/активацию. Web/tenant/refresh rows отзываются атомарно; версии закрывают остальные credentials.
5. DELETE_ACCOUNT добавляется в append-only purpose enum. Канал private queue и prepared source фиксируются явно; для Telegram auth хранит только user/binding version, destination остаётся у notification-service. Channel discovery использует узкий service RPC. Worker повторно сверяет binding/bot и использует общую Telegram rate limit.
6. После fence auth повторно проверяет challenge versions/current destination и выполняет tombstone. Internal intent имеет state ACCEPTED; после закрытия доступа — REMOVING_MEMBERSHIPS, публичный Operation — RUNNING. Сохраняются membership_snapshot_version, steps и offboarding fence/version для TAS-494/496; retention snapshots остаются за TAS-520. Известный integrity отказ завершает operation как FAILED; release допустим только до tombstone и для того же operation. Отмена сохраняет CANCELLED guard с монотонными fence/version, старый release не открывает новую операцию.
7. Перед проверкой сессии берётся user row lock, затем выполняется отдельное свежее чтение с текущим Clock. Это исключает устаревшие session expiry/version после ожидания lock. Primary Telegram binding lease ограничен 5 секундами и перечитывается вне SQL при истечении. Reactor/transport timeout мутации отображается как 504 с UNKNOWN outcome, а исходный запрос остаётся пригодным для retry.

## Risks / Trade-offs

- Сага может оставить closed admission при сбое до auth commit: повтор обязан продолжить тот же intent; автоматический TTL release опасен и запрещён.
- Auth tombstone и tenant fence необратимы после 202; отдельные cleanup задачи обязаны продолжить operation, а не создавать новую.
- Полные counts и tenant locks дороже bounded UI samples; корректность важнее усечённого сканирования. Реальные PostgreSQL tests проверяют races/RLS/upgrades.
- Общая private delivery меняется аддитивно; старые producers получают EMAIL по умолчанию. Все потребители proto и существующие notification tests проверяются.
