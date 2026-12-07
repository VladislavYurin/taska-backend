## ADDED Requirements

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
