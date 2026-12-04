## Context
ProfileServiceImpl.updateMyProfile вызывает один UPDATE users; UserRepository не хранит profile_version. Gateway сначала пишет имя, затем вызывает getMyInfo — отказ второго RPC может скрыть успешную запись. RpcMessageClaims применяет GLOBAL_SELF_SESSION_FOR_MUTATION к чтениям без учёта mutation. DisplayNames уже считает code points и допускает 128; TenantMemberDto и часть blueprint displayName допускают 120.

## Goals / Non-Goals
Единая identity, web-only изменение и текущая авторизация, совместимые схемы, отдельная версия и содержательная приёмка. Не вводить tenant-profile, публичную версию, новый путь управления чужими аккаунтами, загрузку аватара или новый механизм сессий.

## Decisions
- Сохранить существующий диапазон 128: совместимое расширение схем, без преобразования данных. Вопрос A166 решается выравниванием с работающим owner-контрактом.
- PATCH требует JWT_SESSION_REQUIRED и x-pat-scope=session. Native guard ограничивает mutation, возвращает структурированный SESSION_REQUIRED; own profile binds user_id к verified actor, чтение чужого avatar URL требует текущего tenant directory. Управление credentials остаётся web-only. WEB_GLOBAL получает отдельный account:write при выпуске/обновлении сессии, без добавления tenant write; старые JWT сохраняют прежние scopes до refresh.
- В users добавить profile_version default 1, positive bigint. Trigger одного UPDATE атомарно сравнивает имя и повышает версию только при изменении; read-only ORM property и trigger не позволяют другому account save сбросить версию. Не повышать auth_version и не инвалидировать рабочие сессии. Чтения уже идут в current primary, профиль не кэшируется.
- Gateway валидирует имя до сетевого чтения, читает необходимые поля ответа до UPDATE, затем подставляет подтверждённое имя без дополнительной сети после commit. Сетевых вызовов в SQL transaction не добавляется.
- Миграция auth добавочная. Общий guard проверяется у всех потребителей CI; public DTO не получает новое поле версии. Аватар не включается в этот PR.

- Classic PAT projection tenantId читается явным JOIN: это не физическая колонка personal_access_tokens. Обязательные PersonalAccessTokenIT покрывают выдачу, отзыв и lookup.
- Именованные E2E используют приватный системный temp store при недоступности ignored target через Docker Desktop; HMAC checkout, RUN ownership и общий Maven build lock не меняются.

## Risks / Trade-offs
Расширение чтений не должно открыть чужие user_id: добавить отрицательные signed claims и RPC tests. Last-write-wins имени сохраняется; атомарная версия не является новым CAS API. Версия bigint при исчерпании должна отказать без частичной записи. Общий stage не проверяется; owned E2E запускает реальные primaries и managed trust, отдельный classic сценарий проверяет gateway session boundary.
