# Proposal

## Why

TAS-630: на develop a5afe23b billing-service уже закрывает профиль покупателя на время передачи владения кодом OWNERSHIP_TRANSFER_PENDING. Клиенты видят общий 409 без пояснения и без значения в ErrorCodeDto. Источник запроса — TAS-619 и UI PR #186. Состояние общего стенда не проверяется и не изменяется.

## What Changes

Документировать действующий конфликт для GET/PUT billing/profile, добавить обезличенные примеры и runtime-код в ErrorCodeDto. Сохранить общую форму ошибок, прочие конфликты, версии и права. Проверить настоящую локальную цепочку REST → RPC → БД на собственных фикстурах.

## Capabilities

### New Capabilities

Нет.

### Modified Capabilities

- `backend-client-contract-alignment`: документировать конфликт профиля покупателя и точное расширение базового перечня REST-кодов.

## Impact

OpenAPI gateway, контрактные/HTTP проверки и отдельный локальный E2E. JSON /v3/api-docs формируется из YAML при запуске; отдельного статического JSON нет. Production Java, proto, миграции, frontend, поведение операций и общая среда не меняются.
