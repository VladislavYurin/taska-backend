## Why
Оператор возвращает исходному плательщику весь нераспределённый остаток первой оплаты.

## What Changes
- Ввести returnUnallocatedReceipt для реестра банковских поступлений.
- Использовать существующие защиту остатка, календарь и журнал сверки.
- Поддержать раздельные решение, отправку и подтверждение без изменения подписки.

## Capabilities

### New Capabilities
- `wire-excess-return` — Оператор возвращает исходному плательщику весь нераспределённый остаток первой оплаты.

### Modified Capabilities
Нет.

## Impact
Gateway, auth-service, grpc-common-lib, billing-service, PostgreSQL и проверки.
