## Why
TAS-366 продолжает глобальный аватар на develop a1e4d0b. Сейчас ключ с owner prefix не доказывает server-issued upload, лимит берётся из общего storage-lib, classic разрешает PAT-запись, а confirm/delete могут потерять cleanup или вернуть ошибку после принятой замены.

## What Changes
- Web-only upload/confirm/delete в classic/native; единый ресурс аккаунта вне tenant quota, явные ошибки и независимый типизированный лимит 2000000 bytes.
- Серверный manifest, version-pinned staging/copy, проверка фактических bytes/MIME/content/checksum, атомарный current avatar и durable очистка/expiry с fencing и восстановлением.
- AVATAR_UPLOAD из current PlatformConfigurationSnapshotCache; GET профиля показывает allowed/disabledFlags/maxSizeBytes/contentTypes и недоступность источника без permissive default. Политика confirm после flag-off ждёт решения TAS-550; независимая работа продолжается.
- Подтверждённое чтение с текущим actor/directory ACL; защищённая API-ссылка вместо выдачи долговечной S3 capability согласно async-and-files §6. Новый контракт сообщается потребителям.
- Owned E2E: A/B/global, границы 2000000/2000001, чужой/неизвестный intent, повтор/конкуренция, S3 failure/restart, доступ и отсутствие tenant quota изменений.

## Capabilities
### New Capabilities
- `global-account-avatar`: единый аватар, серверная загрузка, атомарность, доступ и recovery.
### Modified Capabilities
- `native-project-harness`: приватное внешнее размещение local-артефактов без изменения provenance, как prerequisite из PR #351.

## Impact
Auth-service владеет avatar manifest, добавочной миграцией и cleanup. Gateway/OpenAPI и исходный profile.proto получают capability/read контракт; grpc-common-lib и storage-lib сохраняют проверку потребителей. Общий attachment cap не меняется. Нужные общие исправления из ещё не слитого PR #351 включаются минимально и одинаково; реализация имени/profile_version не переносится. B12 новый административный канал, account/company deletion, stage activation, merge/deploy сюда не входят. Это планируемая реализация, не сведения о развёрнутом стенде.
