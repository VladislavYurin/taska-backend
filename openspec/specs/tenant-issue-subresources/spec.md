# tenant-issue-subresources Specification

## Purpose

Изолированные комментарии и учёт времени задач в границах компании и проекта. REST-контракт задаёт `api-gateway/src/main/resources/static/openapi.yml`, RPC — `grpc-common-lib/src/main/proto/v1/issue-service.proto`, таблицы — owner migration `issue-comments-worklogs.sql`. В RPC передаются `project_id`, `expected_version` и `idempotency_key`; MCP add_comment/log_work передают обязательный ключ команды в REST.

## Requirements
### Requirement: Nested scope and authority
Система SHALL проверять tenant/project/issue/resource цепочку и актуальные права до чтения или записи.
#### Scenario: Foreign nested identifier
- **WHEN** UUID проекта, задачи или дочернего ресурса принадлежит другой области
- **THEN** запрос получает отказ без раскрытия данных и без записи
#### Scenario: Revoked membership or archived issue
- **WHEN** caller removed/suspended либо обычная mutation направлена в архивную/удалённую задачу
- **THEN** запись и её побочные эффекты не выполняются
### Requirement: Atomic mutations and replay
Система SHALL сохранять данные, версии, totals, историю, outbox, аудит и receipt атомарно.
#### Scenario: Concurrent version
- **WHEN** два изменения используют одну ожидаемую версию
- **THEN** успешно ровно одно и totals меняются однократно
#### Scenario: Explicit replay key
- **WHEN** REST-мутация в доверенном tenant-режиме или MCP add_comment/log_work вызвана без явного idempotency key
- **THEN** запрос отклоняется до записи, новый HTTP requestId не подменяет ключ команды
#### Scenario: Classic REST compatibility
- **WHEN** прежний classic-клиент вызывает REST-мутацию без Idempotency-Key
- **THEN** запрос сохраняет прежнюю семантику без durable idempotency; отсутствие заголовка само по себе не даёт отказ
#### Scenario: Repeated worklog command
- **WHEN** тот же actor повторяет ключ с тем же payload
- **THEN** возвращается сохранённый результат без второго изменения totals
#### Scenario: Failed effect
- **WHEN** запись outbox/аудита не удалась
- **THEN** дочерний ресурс, задача и totals остаются прежними
### Requirement: Author privacy and ownership
Система SHALL брать автора из verified actor и не раскрывать прежний профиль удалённого автора.
#### Scenario: Deleted author
- **WHEN** профиль автора отсутствует или больше не доступен через текущий directory
- **THEN** комментарий/история сохраняются, автор показан как «Удалённый пользователь», свободный текст не переписывается
#### Scenario: Foreign author mutation
- **WHEN** обычный участник изменяет чужой комментарий или worklog без manage-worklog права
- **THEN** операция отклоняется без записи

### Requirement: Existing worklog validation
Система SHALL сохранять действующие ограничения worklog при переходе в tenant-storage.
#### Scenario: Future work date
- **WHEN** дата при создании или изменении позже текущей даты плюс настроенный maxFutureDays
- **THEN** запрос получает INVALID_ARGUMENT без изменения записи, totals, истории и receipts
#### Scenario: Empty worklog update
- **WHEN** в UPDATE не переданы минуты, дата и комментарий
- **THEN** запрос получает INVALID_ARGUMENT без изменения состояния

### Requirement: Explicit comment write compatibility refusal
Система SHALL отклонять legacy-команду создания, изменения или удаления комментария без проверенного tenant-контекста до вызова доменной записи. RPC возвращает FAILED_PRECONDITION с details.code=TENANT_REQUIRED; classic REST — HTTP 400 с теми же details.

#### Scenario: Classic comment mutation
- **WHEN** аутентифицированный classic-клиент отправляет валидную команду комментария без проверенного tenant-контекста
- **THEN** ответ явно сообщает TENANT_REQUIRED, а комментарии, история, watchers и outbox остаются неизменными

#### Scenario: Invalid request remains invalid
- **WHEN** у classic-команды отсутствует обязательное поле либо невалиден UUID
- **THEN** прежний INVALID_ARGUMENT сохраняется, запись не вызывается

#### Scenario: Native success remains supported
- **WHEN** проверенный native caller с актуальными tenant/project правами отправляет валидную команду с ключом
- **THEN** комментарий и его история/outbox сохраняются атомарно по действующему контракту

#### Scenario: Classic reading remains available
- **WHEN** classic-клиент читает существующий комментарий с разрешённым project ACL
- **THEN** guard записи не препятствует чтению, приватность текста и автора сохраняется
