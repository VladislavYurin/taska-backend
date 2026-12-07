# Единое имя аккаунта — TAS-477

`taska.users.display_name` принадлежит глобальной identity, не membership компании.
PATCH `/api/v1/users/me` меняет только собственное имя. `DisplayNames` допускает
1–128 Unicode code points, удаляет краевые пробелы, запрещает пустое имя,
управляющие символы, переносы строк и некорректные surrogate. Member/accept-invitation
схемы расширены до того же диапазона без сокращения ранее сохранённых имён.

## Полномочия

Изменение требует web-сессии аккаунта или компании. REST использует `x-pat-scope: session`
и `JWT_SESSION_REQUIRED`, signed RPC — текущие primary claims и actor payload binding.
PAT/OAuth не меняют имя: `PERMISSION_DENIED`, `details.reason=SESSION_REQUIRED`.
Одна роль TENANT_ADMIN/GLOBAL_ADMIN не позволяет заменить чужой actor через собственный
профиль. Смена пароля/email и новый административный маршрут сюда не входят.

Чтения ProfileService сохраняют `read`/`account:read`, без web-only ограничения записи.
`GetUserProfile` привязан к собственному user_id; чужой avatar URL в native требует
текущего tenant directory с проверкой actor и membership всех запрошенных участников.
Управление credentials остаётся web-only.

Classic PAT lookup явно читает token и связанную grant-проекцию tenant_id: производная
R2DBC выборка ошибочно искала эту колонку в personal_access_tokens и давала 500 на чтении.
Фильтр запрета tenant-bound PAT в classic сохраняется. `PersonalAccessTokenIT` включён
в обязательный auth harness/CI, вместе с `InvitedUnblockIT`.

WEB_GLOBAL получает отдельный `account:write` при выпуске/обновлении сессии, без tenant
`write`. Issuer, credential resolver и auth primary должны обновляться согласованно.
Старый JWT сохраняет прежние scopes до refresh. Изменение имени не повышает auth_version
и не отзывает сессии. Отсутствующий native OAuth вход/consent в gateway остаётся TAS-543;
правило signed USER_OAUTH проверяется отдельно от входа через OAuth provider.

Gateway валидирует имя до сетевого чтения, читает прочие данные ответа до UPDATE, затем подставляет подтверждённое имя без
дополнительной сети после commit. Публичный ответ не получает profileVersion.

## Версия и сохранность

Добавочная миграция `0017-global-profile-version.sql` задаёт положительную внутреннюю
profile_version, начиная с 1. Trigger одного UPDATE повышает её только при изменении имени,
не позволяет ORM или произвольному обновлению другой части аккаунта сбросить версию.
Повтор сохраняет версию/updated_at; конкурентные разные значения сериализуются строкой
аккаунта без потери increments. Overflow откатывает UPDATE целиком. Это не новый CAS API.
Чтения идут в current auth primary, отдельного кэша имени нет. Membership, права,
auth_version, tenant lifecycle и квоты UPDATE не затрагивает. Аватар — отдельная TAS-366.

## Проверки

```sh
python3 scripts/harness.py check --module auth-service
python3 scripts/harness.py check --module api-gateway
python3 scripts/harness.py check --module grpc-common-lib
python3 scripts/harness/account_profile_classic_e2e.py
python3 scripts/harness/account_profile_e2e.py
```

Classic проверяет web/PAT, Unicode и независимые аккаунты; native — имя A/B/global,
directory, внутреннюю версию, PATCH-отказы, direct RPC, чужой аватар, отзыв PAT и
сохранность membership. SQL acceptance проверяет конкуренцию/overflow, controller/claims
tests — OAuth policy. Это целевой local E2E, не полный OAuth authorization-code flow,
удаление компании или проверка shared stage. Lifecycle удаления компании проверяется отдельно.
Фикстуры используют signed run-state и ownership-checked cleanup. Эти два runner хранят
артефакты в приватном системном временном каталоге с checkout hash: Docker Desktop может
не экспортировать новые ignored target-файлы. HMAC остаётся привязан к исходному checkout,
общий Maven build lock сохраняется. Это не разрешает параллельный Maven clean/E2E.
Результаты и credentials остаются вне Git; после прерывания используйте соответствующий
`account_profile_classic_e2e.py --cleanup /absolute/owned/state.json` или
`account_profile_e2e.py --cleanup /absolute/owned/state.json`.
