## Why
При запуске IssueDetailsServiceIT на Linux без IPv6 первая попытка запуска gRPC завершилась с errno 97. Остальные девять тестов не смогли создать контекст Spring.

## What Changes
- Привязать тестовый сервер к IPv4 loopback с портом, выделенным системой.
- Завершать контекст после тестового класса вместе с его PostgreSQL.

## Capabilities

### New Capabilities
- `issue-details-test-server` — работа тестового сервера без IPv6 и фиксированного порта.

### Modified Capabilities
Нет.

## Impact
TAS-596. Только конфигурация тестового контекста issue-service. Схемы и конфигурация сервисов не меняются.
