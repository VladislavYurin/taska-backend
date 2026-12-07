# Proposal

## Why

TAS-326 завершает delivery слой после TAS-325: native admission сохраняет PENDING, но dequeue/retry отсутствует. Повтор не должен терять исходную компанию, менять адресата или выдавать неуспешный send за доставку.

## What Changes

- Добавить native tenant/account workers с durable lease epoch, accepted operation, bounded retry, отдельными channel outcomes и безопасными attempt codes.
- Перепроверять current contact, project recipients и owner перед каждой отправкой; fencing destination versions исключает перенаправление старого сообщения.
- Добавить private queue contract для tenant invitations и global recovery/security: только opaque source handle, current producer preparation, TTL, tenant/purpose dedup. Создание приглашения, recovery и login остаются TAS-335/327/328.
- Использовать проверенный signed ingress для повторов событий; malformed/unsigned broker/DLT не получает tenant по умолчанию. Не включать неподтверждённый Kafka transport автоматически.
- Добавить собственные PostgreSQL и fake transport проверки и воспроизводимый local E2E; classic compatibility сохраняется. Shared rollout TAS-553 остаётся открытым.

## Capabilities

### New Capabilities

- `notification-delivery`: tenant/account delivery leases, current destination, private handles, retries и channel outcomes.

### Modified Capabilities

Нет изменений требований admission/inbox TAS-325.

## Impact

notification-service native schema/runtime, private v1 proto и managed trust contracts, tests/harness/docs. Публичный REST не меняется. Внешний SMTP/Telegram сохраняет at-least-once семантику при crash после send; CAS обеспечивает единственный durable completion. Реальный shared deployment/native activation не является критерием этой задачи.
