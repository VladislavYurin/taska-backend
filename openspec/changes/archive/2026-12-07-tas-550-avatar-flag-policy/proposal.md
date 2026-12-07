# Proposal

## Why

TAS-550 устраняет противоречие для TAS-366: A164 требует запрета avatar confirm при выключенном AVATAR_UPLOAD, а docs/b2b/async-and-files.md распространяет правило завершения ранее принятого attachment intent также на аватар. Владелец выбрал вариант B: запрещать upload-url и confirm, сохранять прежний аватар, удалять временный файл по TTL.

На текущем develop ProfileServiceImpl использует прежний upload/confirm без полного target manifest и этой policy. TAS-366 находится у другого исполнителя; этот change фиксирует принятое требование и приёмку, не объявляет его реализованным или развёрнутым.

## What Changes

- Разделить attachment finish policy и global avatar policy в документации.
- Зафиксировать отказ confirm (в том числе повторов) при off, неизменность активного аватара, исходный TTL pending intent и восстановление только при действующем intent и текущем разрешении после on.
- Сохранить уже заданное TAS-366 исключение для проверенного административного канала GLOBAL_ADMIN; не выводить его из одной строки роли и не менять session/ownership ограничения.
- Добавить сценарии flag switch/retry/expiry в приёмку TAS-366 и передать решение в Jira.

## Capabilities

### New Capabilities

- `global-avatar-upload-policy`: принятое бизнес-правило AVATAR_UPLOAD для upload/confirm, сохранения текущего аватара и срока временного intent; реализация остаётся TAS-366.

### Modified Capabilities

Нет. Контракт изменения имени global-account-profile остаётся прежним.

## Impact

Меняются только docs/OpenSpec и связанные Jira-карточки. Владельцы будущей реализации: auth-service (avatar manifest/profile), storage-lib (объекты), gateway (REST errors). Public REST/proto/DB schema сейчас не меняются. Никаких изменений shared stage, данных, attachment policy, tenant quota или кода занятой TAS-366.
