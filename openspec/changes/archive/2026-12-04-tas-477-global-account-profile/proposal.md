## Why
TAS-477 продолжает глобальный профиль на develop a1e4d0b после TAS-315/321. PATCH уже меняет единый auth-service.users.display_name, но classic допускает PAT/OAuth, native запрещает даже чтения ProfileService, а member-схемы ограничены 120 вместо принятого DisplayNames 128. Профиль читается из primary, однако отдельная внутренняя версия изменения не хранится.

## What Changes
- Ограничить изменение имени web-сессиями аккаунта/компании в REST и signed RPC; сохранять SESSION_REQUIRED при отказе интеграционных credentials.
- Разрешить чтения по существующим scope и owner/directory проверкам без открытия чужого профиля.
- Исправить подтверждённый classic PAT lookup: projection tenantId не является колонкой token table. Закрепить PersonalAccessTokenIT в обязательном harness/CI, не ослабляя запрет tenant-bound credentials на classic.
- Сохранить нормализацию 1–128 Unicode code points во всех схемах displayName; добавить внутреннюю монотонную profile_version без поля в публичных ответах и без изменения auth_version/membership.
- Получать необходимые данные ответа до записи, исключив дополнительный RPC после принятого обновления.
- Проверить A/B, свой/чужой actor, PAT/OAuth, версии, Unicode, конкурентность и отказ без изменения состояния на собственном контуре.

## Capabilities
### New Capabilities
- `global-account-profile`: единое имя аккаунта и права чтения/изменения.
### Modified Capabilities
- `native-project-harness`: приватное внешнее размещение артефактов при сохранении checkout/ownership и общего build lock.

## Impact
auth-service владеет данными и новой добавочной миграцией; gateway владеет REST, grpc-common-lib — проверкой signed claims. Схемы blueprint синхронизируются с действующим DisplayNames. Нативный и classic профили проверяются отдельно. Аватар, смена email/пароля, административное редактирование чужого аккаунта, merge и deployment не входят в TAS-477. TAS-366 выполняется отдельной задачей после готовности этого PR. Общий стенд не активируется.
