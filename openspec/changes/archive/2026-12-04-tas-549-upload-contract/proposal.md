## Why
TAS-549: develop a1e4d0b теряет срок upload-url между storage, RPC и REST. Описания REST не различают действующие classic/native профили.

## What Changes
- Обязательное expiresInSeconds передаёт фактический срок producer в обоих профилях.
- Уточняются описания лимитов, повторов, аватаров и подключений OAuth без изменения их поведения.

## Capabilities
### New Capabilities
### Modified Capabilities
- `tenant-attachment-upload`: публичный срок действия upload-url.

## Impact
issue-service mapper, api-gateway mapper и OpenAPI, регрессионные проверки и локальные E2E. Proto уже содержит expires_in; миграции не нужны. Изменения ещё не слиты и не развёрнуты. Не меняются ACL, квоты, лимиты и семантика повторов. Нерешённых бизнес-вопросов нет.
