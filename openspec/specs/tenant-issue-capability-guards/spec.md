# tenant-issue-capability-guards Specification

## Purpose

Применять текущие независимые ограничения компании и authoritative квоты к изменениям задач и новым вложениям с сохранением целостности и принятых операций.

## Requirements

### Requirement: Current quota restrictions guard content writes
Система SHALL объединять актуальные task/storage excess с независимыми root и коммерческими причинами перед ordinary issue mutations и новыми uploads, одинаково для REST и прямого RPC.

#### Scenario: Exact lifetime threshold
- **WHEN** FREE project имеет ровно 50 lifetime созданий и нет иных ограничений
- **THEN** новое создание запрещено, а разрешённые редактирование, комментарий и переход сохраняются

#### Scenario: Excess or independent restriction
- **WHEN** максимум живого проекта превышает текущий lifetime limit либо storage used+reserved превышает текущий limit
- **THEN** ordinary CRUD/transition/assign/comment/worklog/label/watch/link и новые uploads запрещены без изменения issue/history/outbox/usage

#### Scenario: One cause resolves
- **WHEN** устранено превышение одной квоты
- **THEN** независимые pause/block/dispute/financial и другие quota причины продолжают запрещать соответствующие действия

### Requirement: Primary authority is mandatory
Система SHALL проверять actor/credential/scopes/tenant/project ACL до quota admission и SHALL отказывать при неизвестных или несовместимых текущих источниках. Наличие GLOBAL_ADMIN в payload SHALL NOT давать bypass.

#### Scenario: Missing source or inconsistent version
- **WHEN** quota primary недоступен либо его entitlement version отличается от текущего решения
- **THEN** запись отклоняется без эффекта; кешированное allow и fake zero не используются

#### Scenario: Verified administrative exception
- **WHEN** текущий auth primary подтверждает разрешённый административный bypass
- **THEN** бизнес-ограничение обходится с аудитом и фактическим учётом, а tenant/ACL/integrity остаются обязательными

### Requirement: Attachment lifecycle remains purpose bound
Система SHALL применять общий guard к новым uploads и прямому удалению вложения, сохраняя разрешённое завершение ранее принятого upload и отдельный project cleanup.

#### Scenario: Upload flag switches off
- **WHEN** upload принят до выключения ATTACHMENT_UPLOAD
- **THEN** его confirm следует сохранённому lifecycle; новая загрузка запрещена, а отдельное удаление в READ_ONLY не становится способом очистки
