# Backend E2E runner — TAS-454

Entry point: `python3 scripts/harness.py e2e`. Поддерживаемая среда runner — Linux/macOS (Windows через WSL), Python 3.9+, Git, Java 21+, Docker Engine и Compose v2. Используется существующий [MCP Compose fixture](../../mcp-server/src/test/compose/compose.yml). Runner не меняет бизнес-код, shared stage, B2B или deployment policy.

## Локальный запуск

Из корня чистого checkout:

```bash
python3 scripts/harness.py doctor --tier java
python3 scripts/harness.py e2e --tier local --scenario E2E-01 --scenario E2E-08
```

До provisioning runner проверяет совместимость сценариев с локальной fixture. Local E2E-08 получает **BLOCKED**: legacy Compose не предоставляет verified tenant context, необходимый project outbox envelope v2 (TAS-545). При выборе только E2E-08 Maven/Docker/HTTP не запускаются: exit code 3, testCount 0, пустые HTTP operations/ресурсы/pending writes, cleanup PASS. Tenant не подставляется искусственно. Для native project/outbox acceptance используйте [отдельный runner](#native-project-outbox-tas-545). В смешанном наборе выше выполняются чтения E2E-01, а общий результат остаётся BLOCKED.

При наличии исполнимого локального сценария runner собирает JAR текущего checkout через Maven wrapper (`package -DskipTests`), копирует их в каталог RUN, создаёт уникальный Compose project `taska-harness-<16 hex>` с динамическими loopback-портами. У каждого RUN собственные PostgreSQL tmpfs, Kafka, storage, service containers и network. Unit/IT эта сборка не заменяет: они выполняются отдельным `check`. Базовый JRE fixture — `eclipse-temurin:21-jre`; Docker получает образы обычным механизмом pull/cache. Фактические image IDs и SHA-256 JAR записываются в report.

Локальные A/M/V/O/G создаются только в собственной пустой fixture DB (как в исходном MCP E2E); дальнейшие сценарии используют публичный REST. Secrets генерируются заново и остаются в памяти/приватном временном compose-файле. Существующий `.env` не читается и не меняется. Docker cleanup удаляет только контейнеры и network с одновременно совпадающими Compose project и случайной ownership label. После успешной очистки приватный compose-файл и JAR snapshots удаляются.

`--run-id 0123456789abcdef` необязателен. Повторное использование RUN отвергается, в том числе при параллельном запуске. Для двух запусков используйте разные RUN; packaging и копирование JAR сериализуются build lock, сами стеки независимы. Активный RUN защищён lock от параллельного cleanup. Не запускайте Maven сторонним процессом в том же checkout во время packaging; параллельные агентные задачи используют отдельные worktree.

## Результаты и exit codes

Результаты находятся в ignored `target/harness-e2e/<RUN>/`: `report.json` и подписанный `state.json`, mode `0600`, каталог `0700`. Локальный `.state-key` связывает state с checkout; не переносите его в Git или другой checkout. Diagnostic при ошибке startup сохраняется приватно и не предназначен для Jira/PR. Публичный JSON не содержит токенов, персональных email, HTTP body или raw env.

Report содержит source head/tree, dirty marker, revisions до/после, scenario/check ID, фактическое число выполненных assertions, scope, cleanup и остаточные ресурсы. Для dirty checkout `sourceTree` — Git tree HEAD, **не снимок незакоммиченных файлов**; такой прогон нельзя выдавать за проверку чистого SHA. HTTP operation coverage отдельно от количества полностью пройденных сценариев.

Коды: `0` полный PASS; `1` FAIL/ошибка cleanup; `2` неверный вызов; `3` BLOCKED (предпосылка/неавтоматизированный выбранный сценарий); `4` PARTIAL. Исполнимые E2E-01, local E2E-24 и stage E2E-08 выполняют содержательные поднаборы и возвращают PARTIAL, даже если все реализованные assertions прошли. Local E2E-08 возвращает BLOCKED до provisioning. Смена revision также PARTIAL; BLOCKED имеет приоритет над PARTIAL. Это не «зелёная полная приёмка» всех backend-сценариев.

## Cleanup и восстановление

Cleanup выполняется в `finally`, включая Ctrl-C/SIGTERM. SIGKILL и выключение машины не позволяют выполнить finally; сохранённый state позволяет повторить:

```bash
python3 scripts/harness.py cleanup --run-state target/harness-e2e/0123456789abcdef/state.json
```

Команда идемпотентна. Она не исполняет argv/compose path из state и не принимает произвольные Docker project names. Подмена HMAC, пути, checkout, environment или ownership отклоняется. Для local сохраняется наблюдаемый Docker daemon ID: смена context/DOCKER_HOST на другой daemon запрещает cleanup, даже если в нём не найдено контейнеров RUN. При потере `.state-key` автоматическая очистка недоступна: оператор отдельно сопоставляет реальные Docker labels и владельца; не создавайте фиктивный state.

Для создания проекта сначала сохраняется pending intent, затем отправляется единственный POST. После transport timeout повтор записи не выполняется. Stage cleanup ищет свой projectKey и createdBy через публичный список, проверяет также уникальный creation marker из исходного POST description, сохраняет найденный ID и архивирует. Совпадения actor/projectKey недостаточно: старый проект с другим marker не принимается в registry. При явном отказе 4xx intent удаляется; после timeout/5xx сохраняется для безопасного reconcile. Если запись ещё не видна, pending intent остаётся unresolved: повторите cleanup позже. Отсутствие объекта сразу после timeout не считается доказательством отсутствия записи.

## Native directory (TAS-321)

```sh
python3 scripts/harness/tenant_directory_e2e.py
python3 scripts/harness/tenant_directory_e2e.py --cleanup /absolute/owned/run/state.json
```

Собственные auth-service, gateway и tenant-service проверяют REST → managed mTLS:
пагинацию участников, композицию глобального профиля, изоляцию списка и поиска,
hasMore и отказ после отзыва membership. Публичный список участников обращается
к Root через `taska.capabilities.tenant-host/tenant-port`; runner задаёт для своего
контура `tenant-service:9090`, сохраняя production defaults. Загрузка/замена аватара
не входят в этот сценарий. Cleanup и evidence используют тот же подписанный run-state.

## Native project outbox (TAS-545)

```sh
python3 scripts/harness/project_outbox_e2e.py
python3 scripts/harness/project_outbox_e2e.py --cleanup /absolute/owned/run/state.json
```

Runner использует существующую `IssueAclLocal` fixture: семь настоящих приложений с последовательным startup, собственные DB/app LOGIN/RLS и mTLS/JWS. Проверяет создание в двух tenants и provenance, один `ProjectCreated` в outbox, replay/conflict без изменения project/member/outbox/quota, отказ MEMBER без мутации при native создании, а также компенсацию bootstrap без проекта/занятой квоты и без успешных `ProjectCreated`/`ProjectAdmissionOpened`. Историческое событие `ProjectProvisioned` сохраняется; проверяется workflow cancellation tombstone. HTTP-код отказа соответствует текущему `RestErrorMapper`. Cleanup использует подписанный state; shared stage не затрагивается.

Фикстура проверяет синхронную компенсацию с пустым recovery worklist. Scope ограничен перечисленными сценариями: конкуренция с recovery, агрегация context, полный project ACL, Kafka delivery и активация стенда требуют отдельных проверок. Согласование fixture/ожиданий широкого `project_acl_e2e.py` отслеживается в [TAS-546](https://jira.ozero.dev/browse/TAS-546).

## Native project ACL / quota (TAS-340)

TAS-546: базовая project fixture объявляет SERVICE source grants для project/workflow/issue и membership lookup; workflow/issue наследники используют тот же граф без повторного объявления. Identity, purpose, tenant binding и минимальные scopes проверяются regression suite `test_native_fixture_sources.py`. Root sources остаются в capabilities fixture.

```sh
python3 scripts/harness/project_acl_e2e.py
python3 scripts/harness/project_acl_e2e.py --cleanup /absolute/owned/run/state.json
```

This separate local-only tier packages seven real applications and creates owned native databases, app LOGIN/RLS, mTLS/JWS and fixtures. It checks project REST and direct RPC/batch/stats, current roles/generations, MFA/audit, quota/initialization, compensation and recovery after initiating-credential revocation/flag-off. Cleanup uses the signed harness state. Extra gRPC ports bind only to loopback for the owned read-only probe. See [native project API](../../project-service/TENANT-API.md) for setup, contracts and boundaries.

Негативные сценарии различают исчерпанную FREE quota (HTTP 400 действующего project mapper) и настоящий конфликт projectKey (409 после подтверждённого MFA bypass). В обоих случаях проверяется неизменность project/member/outbox и отсутствие утечки reservation. Подтверждённый отказ bootstrap и неизвестный transport outcome используют разные собственные компании: первая проверяет освобождение квоты, CANCELLED tombstone и сохранение только исторического ProjectProvisioned, вторая — удержание исходного CREATING и его завершение worker. При остановленном workflow допустимы только 503 UNAVAILABLE или 504 DEADLINE_EXCEEDED; проверки quota, видимости и однократного ProjectCreated обязательны в обоих случаях.

Общий protected readiness helper делает только GET и ограниченно ожидает после 503/504 холодных primary/RPC. Остальные неожиданные статусы, включая 401/403, завершают проверку сразу; постоянная недоступность не считается готовностью. Deadline и правила повторов mutation не расширяются.

Issue consumer учитывает actor-specific watched_by_me в чтении TAS-363 отдельно от frozen create receipt, строго сравнивая остальные поля. Его негативные сценарии сверяют действующий legacy mapper: VERSION_CONFLICT даёт 409, lifetime quota — 400; machine cause читается из details. После отказов обязательны неизменность issue/history и issue/history/outbox/lifetime соответственно.

Обычный local `e2e --scenario E2E-08` блокируется до записи из-за несовместимой legacy fixture; stage сохраняет прежний поднабор и собственные prerequisites. This native tier does not prove Kafka delivery, full workflow/issue CRUD, real payments or shared-stage rollout. After shared transport changes also run `python3 scripts/harness/trusted_rpc_e2e.py` for the legacy regression.

## Native attachment lifecycle (TAS-367)

`python3 scripts/harness/attachment_lifecycle_e2e.py` запускает собственный контур семи приложений. Проверяются list, download path, GET/HEAD/Range, отзыв доступа во время живого потока, foreign tenant/path, VIEWER delete, чтение при upload flag off, отказ delete при storage READ_ONLY, durable S3 failure/restart, продолжение SERVICE после отзыва uploader и однократный release. Исходное 300s PUT window сохраняется, поэтому прогон требует нескольких минут. Проверяются сохранность нового файла/другого tenant/avatar sentinel и отсутствие версий удалённых manifest keys. Fault injection применяет pause/unpause только собственного S3 и restart собственного issue-service; после restart наблюдаются до трёх обычных retry-интервалов без изменения продуктовых deadlines.

Run-state и evidence находятся в ignored target; cleanup после прерывания: `python3 scripts/harness/attachment_lifecycle_e2e.py --cleanup /absolute/path/to/state.json`. Это не весь E2E-22 и не проверка общего стенда. Контракты/метрики/повторный запуск — [runbook](../../issue-service/ATTACHMENT-LIFECYCLE.md).

## Project/workflow capabilities (TAS-493)

`python3 scripts/harness/project_workflow_capabilities_e2e.py` проверяет финансовый
READ_ONLY, direct RPC guards, FREE/global flags, применимость прежнего графа,
текущую административную MFA и честный учёт bypass, archive и project delete/replay.
Используются собственные native сервисы и fixtures; общий стенд не меняется.
[Матрица сценария и границы](../testing/project-workflow-capabilities.md).

## Opt-in stage

Stage не запускается без `--tier stage --config FILE`. До запуска владелец среды выделяет пять разных ACTIVE actors A/M/V/O/G, разрешает создание и архивирование собственных проектов и принимает остаточные archived projects (публичного удаления проекта нет). Обычный JWT нужен для G; GLOBAL_ADMIN не заменяет project ADMIN. Runner не создаёт/блокирует пользователей на stage, не читает secrets из DB и не выполняет fault injection.

Конфигурация хранится **вне Git**, принадлежит пользователю и имеет mode `0600`. Пример структуры (значения заменяет владелец среды; приведённый пример не является готовым доступом):

```json
{
  "environmentId": "approved-stage-sandbox",
  "origin": "https://stage.example.invalid",
  "allowedOrigins": ["https://stage.example.invalid"],
  "allowProjectArchiveResidue": true,
  "actors": {
    "A": {"id": "11111111-1111-4111-8111-111111111111", "tokenEnv": "HARNESS_A_TOKEN"},
    "M": {"id": "22222222-2222-4222-8222-222222222222", "tokenEnv": "HARNESS_M_TOKEN"},
    "V": {"id": "33333333-3333-4333-8333-333333333333", "tokenEnv": "HARNESS_V_TOKEN"},
    "O": {"id": "44444444-4444-4444-8444-444444444444", "tokenEnv": "HARNESS_O_TOKEN"},
    "G": {"id": "55555555-5555-4555-8555-555555555555", "tokenEnv": "HARNESS_G_TOKEN"}
  },
  "revisionPaths": {
    "api-gateway": "/harness-revisions/api-gateway",
    "auth-service": "/harness-revisions/auth-service",
    "project-service": "/harness-revisions/project-service",
    "workflow-service": "/harness-revisions/workflow-service",
    "issue-service": "/harness-revisions/issue-service",
    "notification-service": "/harness-revisions/notification-service"
  }
}
```

`revisionPaths` — требуемая внешняя capability: каждый same-origin read endpoint отвечает `{"revision":"immutable-sha-or-digest"}`. **Taska не предоставляет эти example routes автоматически.** Владелец среды должен предоставить read-only наблюдение revisions (например, через свой deployment gateway); статические строки в config не являются наблюдением. Без такой интеграции stage остаётся BLOCKED. Этот PR не добавляет продуктовых endpoint или инфраструктуру стенда.

Токены безопасно загрузить в указанные env names через approved secret manager/клиент; не вводить literal tokens в shell history и не публиковать `env`. Пример запуска после настройки:

```bash
python3 scripts/harness.py e2e --tier stage --scenario E2E-08 --config "$HARNESS_STAGE_CONFIG"
python3 scripts/harness.py cleanup --run-state target/harness-e2e/0123456789abcdef/state.json --config "$HARNESS_STAGE_CONFIG"
```

HTTP redirects не следуются, origin строго HTTPS и точно совпадает с allowlist. Перед записью `/users/me` подтверждает UUID каждого actor, health и observed revisions. При cleanup origin/environment/actors должны совпасть с подписанным state; живой объект повторно проверяется по createdBy, projectKey и роли ADMIN. Архивирование оставляет объект в `remainingOwnedResources` как `archived-project` — это ожидаемый согласованный остаток, не физическое удаление.

Для [приёмки первого инкремента](../testing/first-increment-release.md) проверять положительную запись в поддерживаемой среде. Один успешный отказ в `classic` не закрывает положительный сценарий. При запуске через Python используйте `-B`, чтобы не оставлять `__pycache__` в исходниках перед сверкой версии.

## Карта сценариев

Источник критериев — [backend E2E](../testing/backend-e2e-scenarios.md). Реализованные поднаборы:

| ID | Actors / budget / cleanup | Автоматизировано | Не закрыто |
|---|---|---|---|
| E2E-01 | A; только чтение; cleanup не нужен | Контракт JSON/YAML доступен, meta auth, ETag/304/invalid ETag, no-store auth methods | Семантическое равенство YAML/JSON, полные словари, fault fixture неизвестных downstream enum, Swagger UI |
| E2E-08 | Local: BLOCKED до provisioning/записи. Stage: A/M/V/O/G; 2 проекта, 2 членства, 4 отказа создания; archive | Stage subset: создание/дубликат/валидация, сохранность после отказа, PATCH omit/null, роли, отзыв, последний ADMIN, outsider/global-admin ACL, список/context/stats | Local legacy fixture без verified tenant несовместима с outbox v2; stage требует согласованных capabilities. Неактивный signup/BLOCKED membership; содержательная сверка stats/context; cross-project issue/label/link/search isolation |
| E2E-24 | Только local classic; M/O собственного RUN; seed 45 уведомлений в owned notification_db; общий Compose cleanup | Шаг 4: default GET, точные страницы/offset, общий unreadCount, чужой PATCH 404 без изменений, свой PATCH/повтор, read-all 40/0, пустой unread, сохранность readAt и inbox O | Настройки, создание уведомлений из событий, email/Telegram send и backlog; stage остаётся manual BLOCKED |

Все остальные IDs из исходного документа runner распознаёт, но возвращает **BLOCKED / manual**, не молча пропускает. Список ниже generated из заголовков документа при реализации; при добавлении сценария обновлять эту карту и tests.

| ID | Ручной сценарий / нужная capability |
|---|---|
| E2E-02 | Вход, профиль и ротация сессии |
| E2E-03 | Приглашение и активация |
| E2E-04 | Самостоятельная email-регистрация |
| E2E-05 | Социальный вход и регистрация |
| E2E-06 | PAT, scope и канал действий |
| E2E-07 | Каталог пользователей |
| E2E-09 | Реестр типов, оформление и порядок |
| E2E-10 | Собственный workflow и граф |
| E2E-11 | Перенос типов между workflow и выбор workflow нового типа |
| E2E-12 | Начальный статус и удаление статуса/workflow |
| E2E-13 | Удаление непустого типа с переносом задач |
| E2E-14 | Создание задачи, идемпотентность и чтение |
| E2E-15 | Изменения задачи и оптимистичная блокировка |
| E2E-16 | Назначение, переходы и история |
| E2E-17 | Списки, поиск и статистика |
| E2E-18 | Доска, unplaced и курсор колонки |
| E2E-19 | Комментарии и счётчик |
| E2E-20 | Worklogs и суммарное время |
| E2E-21 | Связи, метки и наблюдатели |
| E2E-22 | Вложения и аватар через object storage |
| E2E-23 | Удаление задач и архив проекта |
| E2E-25 | Подключение Telegram и webhook |
| E2E-26 | Глобальное администрирование пользователя |
| E2E-27 | Data, аудит и outbox |
| E2E-28 | Изоляция, повтор после сбоя и границы полного прогона |
| E2E-29 | Подключённые OAuth-приложения |
| E2E-30 | Повторный старт auth-service и сохранность истории миграций |
| E2E-31 | Страницы OAuth: вход, согласие, отказ и смена аккаунта |
| E2E-32 | Социальный вход в OAuth browser session |
| E2E-33 | Публичный OAuth ingress и приватные HTTPS endpoints |
| E2E-34 | Полный OAuth flow настоящего MCP Inspector |
| E2E-35 | Scopes, отзыв одного grant и изоляция OAuth владельцев |
| E2E-36 | Гонки создания и оптимистичного изменения задачи |
| E2E-37 | Idempotency replay после изменения прав |
| E2E-38 | Курсор с удалённым anchor и крайние страницы |
| E2E-39 | Конкурентные worklogs и чужой идентификатор записи |
| E2E-40 | Unicode: code points, UTF-16 и неизменность после отказа |
| E2E-41 | OAuth: отклонённый token request не расходует code |
| E2E-42 | MCP: поддельный канал, scopes и публичная история |
| E2E-43 | GLOBAL_ADMIN не заменяет проектную роль |
| E2E-44 | Квота выдачи PAT и независимость владельцев |

Email/Telegram/social позитивные пути остаются непроверенными без реально согласованных mailbox/bot/provider. Действие с отсутствующей capability не подменяется отказом API или локальным mock. Полные quota/lockout/concurrency/fault сценарии выполняются только в собственном fixture environment, не на shared stage.

## Classic inbox и read-all (TAS-210)

```sh
python3 -B scripts/harness.py e2e --tier local --scenario E2E-24
```

Существующий `Local` создаёт собственный classic Compose. Перед заполнением
фикстуры runner сверяет локальную среду и пользователей с подписанным состоянием
RUN. Штатная проверка `Local.revisions()` подтверждает Docker daemon, версии и
владение контейнерами, включая контейнер базы данных. В пустые списки уведомлений M/O вставляются
41 непрочитанное и одно прочитанное уведомление M, два непрочитанных и одно
прочитанное O. Значения createdAt различаются в пределах каждого пользователя.
SQL выполняется только через собственный
Compose; общего стенда и существующего `.env` сценарий не касается.

Поведение проверяется публичным REST: GET без параметров как у UI, точные страницы
20/20/2 и offset за концом, маленькие unreadOnly-страницы и общий счётчик 41.
Чужой PATCH возвращает 404 без побочных эффектов; свой PATCH и повтор сохраняют
readAt. Один POST read-all обновляет оставшиеся 40, повтор возвращает 0.
Проверяются пустой unread, неизменность старых readAt и полного inbox O.
Очистка удаляет только собственный Compose со всеми 45 тестовыми записями.

Результат всего E2E-24 остаётся PARTIAL/4: шаги 1–3, 5–6 (настройки, генерация,
реальная email/Telegram-доставка и backlog) этим прогоном не подтверждаются.
Stage E2E-24 сохраняет manual BLOCKED и не выполняет заполнение БД или HTTP-записи.

## Проверка и расширение runner

```bash
python3 -B -m unittest discover -s scripts/harness -p 'test*.py'
python3 scripts/harness.py docs-check
```

Для нового сценария сохранить stable ID, объявить preconditions/actors, число и тип записей, ожидаемые success/errors, bounded polling и cleanup. Сначала реализовать write-ahead registry и отказ при missing capability, затем позитивный путь и проверку сохранности после отказа. В tests моделировать Docker/HTTP только своей fixture; дополнительно выполнить реальный local run. Не менять итоговый PARTIAL на PASS до покрытия всех пунктов исходного сценария.

## Токены одной компании (TAS-542)

```sh
python3 scripts/harness/tenant_tokens_e2e.py
```

Отдельный local-only runner расширяет owned capabilities fixture: семь приложений,
собственные PostgreSQL, mTLS/JWS и managed trust. Проверяет production Source при включённом
модуле auth, REST issuance/replay с тем же секретом, foreign-tenant denial без записи,
метаданные компании, запрет выпуска по PAT, отзыв и причины двух флагов.
Состояние и cleanup следуют `trusted_rpc_e2e.py`; shared stage не используется.
Подключения OAuth проверяются отдельными HTTP/gRPC и owner-store regressions;
браузерный выбор компании и consent bridge остаются TAS-543.

## Единое имя аккаунта — TAS-477

`python3 scripts/harness/account_profile_classic_e2e.py` проверяет web-only PATCH,
Unicode и PAT-отказ в стандартном профиле. `python3 scripts/harness/account_profile_e2e.py`
проверяет native A/B/global, текущие primaries, версии, directory и signed RPC.
[Scope и границы](../../auth-service/GLOBAL-PROFILE.md). Оба RUN имеют собственные Compose
и cleanup, выполняются последовательно с Maven checks; shared stage не используется.

## Общий аватар аккаунта — TAS-366

`python3 scripts/harness/account_avatar_e2e.py` поднимает classic и native auth/gateway,
общий Root, billing и versioned S3. Проверяет загрузку и чтение в classic, отключение
источника флага и восстановление действующего intent, три шага браузерной загрузки, видимость A/B/global,
AVATAR_UPLOAD на confirm и его повторе, исходный срок intent, откат при отказе БД после copy,
повторный PUT и конкурентное восстановление после перезапуска, PAT-отказ, удаление и tenant quota.
`python3 scripts/harness/admin_avatar_login_e2e.py` проверяет в одном контуре пароль, доставку
кода в локальный SMTP, выдачу сессии, замену аватара при выключенном флаге и идемпотентность аудита.
Оба сценария поддерживают `--cleanup` с подписанным состоянием своего запуска.
[Контракт и условия включения](../../auth-service/GLOBAL-AVATAR.md).

## Native notification inbox (TAS-325)

```sh
python3 scripts/harness/notification_inbox_e2e.py
```

Собственные восемь сервисов, REST/mTLS/PostgreSQL и signed cleanup. Scope и ограничения:
[notification inbox](../../notification-service/TENANT-INBOX.md#повторяемая-проверка).
Admission/PENDING не доказывают SMTP, Telegram send или Kafka bridge TAS-326.

Фактическую отправку в локальный SMTP проверяет `python3 -B scripts/harness/notification_delivery_e2e.py`.
Отдельный прогон TAS-600 `python3 -B scripts/harness/private_company_mail_e2e.py`
проверяет имя компании в письмах об удалении, проектах и финансах, повтор с тем же
Message-ID и отсутствие отправки после отзыва доступа.

## Published terms notices (TAS-483)

```sh
python3 scripts/harness/plan_terms_e2e.py
```

Owned eight-service REST/mTLS/PostgreSQL/private SMTP, including notification and
password-recovery regressions. Live admission verifies the future inbox clock and
frozen email retry. A separate historical-receipt fixture verifies due application,
READ_ONLY and unchanged counters; mutable-clock PG tests cover the full calendar.
See [plan terms](../../billing-service/PLAN-TERMS.md). No shared native activation.

## Подтверждённая смена email (TAS-479)

`python3 scripts/harness/account_email_change_e2e.py` запускает owned local контур
с REST, mTLS/JWS, PostgreSQL и fake SMTP. Код извлекается только из nonce-защищённого
почтового ящика. Проверяются fresh SOCIAL session fixture без пароля, code attempts и
повтор ошибки, resend без продления срока, смена кода, параллельный same-key confirm,
сохранение identity/сессий/memberships, отказ старого recovery proof и однократное
уведомление прежнего адреса без кода/ссылки. Это не внешняя OAuth-provider проверка.
Включены регрессии plan terms/recovery/native notifications. Password re-auth, GA,
occupied email, expiry/versions/concurrent uniqueness покрывают PostgreSQL/RPC/HTTP
тесты, их не следует выдавать за отдельные E2E сценарии. Общий стенд не переключается.
После прерывания: `python3 scripts/harness/account_email_change_e2e.py --cleanup /absolute/path/to/state.json`.
