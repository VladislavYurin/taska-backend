# tenant-restrictions Specification

## Purpose

Сохранять независимые причины ограничений компании, проверять текущие полномочия и версии команд и применять эти причины к доступу и новым автосписаниям без изменения оплаченного периода.

## Requirements

### Requirement: Independent versioned tenant restrictions

Сервис SHALL хранить причины owner pause и platform block независимо и SHALL изменять только причину, которой управляет текущий actor.

#### Scenario: Owner pauses and platform blocks
- **WHEN** owner устанавливает паузу, а проверенный администратор платформы устанавливает block
- **THEN** действуют обе причины; снятие platform block не снимает owner pause и не меняет оплату

#### Scenario: Forbidden or stale command
- **WHEN** чужой, отозванный actor, ordinary tenant admin либо stale version пытается изменить причину
- **THEN** команда отклоняется без изменения restrictions/version/audit success/outbox

#### Scenario: Replay after another change
- **WHEN** текущая разрешённая authority повторяет ключ с тем же payload
- **THEN** возвращается frozen ответ без повторного эффекта; другой payload под тем же ключом даёт IDEMPOTENCY_CONFLICT

### Requirement: Current restrictions control access

Capabilities SHALL объединять текущие root restrictions и коммерческий entitlement; pause/block SHALL закрывать новые записи, а READ_WHILE_RESTRICTED SHALL определять content read ordinary участников.

#### Scenario: Content read disabled under restriction
- **WHEN** компания paused или blocked и READ_WHILE_RESTRICTED=false
- **THEN** ordinary content read отклоняется с причиной, но разрешённое управление состоянием и финансовое чтение остаются доступны

#### Scenario: One reason is cleared
- **WHEN** снята только одна причина
- **THEN** остальные ограничения и billing expiry продолжают определять доступ

### Requirement: Financial state is independent

Pause/resume SHALL NOT списывать деньги, продлевать покрытие или снимать platform block; новые autopay admissions SHALL проверять root ограничения, а принятые операции SHALL сверяться.

#### Scenario: Resume after paid period expiry
- **WHEN** owner снимает свою паузу после expiry
- **THEN** период не продлевается, новый платёж не создаётся и ограничение оплаты сохраняется

#### Scenario: Pause before a new autopay attempt
- **WHEN** company pause/block установлена перед новым dispatch
- **THEN** новый внешний charge не допускается, а существующая accepted/UNKNOWN попытка остаётся в reconciliation

### Requirement: Versioned command contracts

REST-команды pauseTenant/resumeTenant/setPlatformBlock и одноимённые RPC SHALL проверять tenant target, UUID ключ повтора и ожидаемую версию; pause и platform block SHALL требовать подтверждение. Публичные ответы SHALL исключать свободный административный reason.

#### Scenario: Missing or stale REST version
- **WHEN** авторизованная команда не передаёт If-Match либо передаёт устаревшую версию
- **THEN** ответ имеет соответственно 428 либо 412 без изменения tenant state; другой payload под прежним ключом даёт 409

### Requirement: Fresh primary restriction authority

MembershipSnapshot, MembershipValidationBatch и TenantPaymentState SHALL возвращать текущие independent restrictions и положительную canonical restriction_version. Потребители доступа и новых autopay admissions SHALL отклонять неполный или несовместимый primary ответ вместо разрешения по старому пустому набору причин.

#### Scenario: Old or invalid root response
- **WHEN** обязательная версия отсутствует, причина неизвестна либо membership snapshots не согласованы с tenant и batch
- **THEN** потребитель возвращает UNAVAILABLE и не выполняет разрешаемую запись или новое списание

### Requirement: Project и workflow применяют общие ограничения в домене
Система SHALL проверять текущие capabilities в handlers создания, изменения, архивирования, удаления, project membership и настройки workflow/типов, включая прямой RPC. TENANT_ADMIN SHALL иметь эффективный project ADMIN без финансового bypass; FREE SHALL использовать общие configuration flags без отдельного paywall.

#### Scenario: Финансовый READ_ONLY и прямой RPC
- **WHEN** обычный администратор компании вызывает запрещённую запись в финансовом READ_ONLY через REST или прямой подписанный RPC
- **THEN** отказ сохраняет project/workflow данные, версии, receipts и квоты; тот же actor может работать в независимой компании B

#### Scenario: Удаление и архивирование сохраняют учёт
- **WHEN** текущий разрешённый actor удаляет проект при финансовом READ_ONLY либо архивирует разрешённый проект
- **THEN** удаление освобождает committed project usage один раз при replay, а архив сохраняет usage

#### Scenario: Флаг конфигурации выключен
- **WHEN** workflow/type configuration flags выключены
- **THEN** новые изменения конфигурации отклоняются без эффекта, а чтение и использование существующего графа разрешаются при остальных текущих правах

#### Scenario: Текущий администратор платформы
- **WHEN** auth primary подтверждает GLOBAL_ADMIN и требуемую web MFA/административную authority
- **THEN** разрешённый bypass бизнес-флагов и квот сохраняет аудит и честный usage; одна строка роли или неподтверждённый канал не даёт bypass

### Requirement: Native изменение типа сохраняет целостность lifecycle
Система SHALL активировать изменение metadata/порядка и создание/удаление native типов под текущим domain guard. Публикация нового типа SHALL следовать подтверждённой привязке workflow; удаление с переносом SHALL следовать однократному issue migration receipt. Tenant, actor и source/target generations SHALL связывать operation и retries; сетевые действия SHALL не удерживать транзакцию БД другого владельца.

#### Scenario: Повтор и неизвестный ответ создания
- **WHEN** actor повторяет свой ключ с прежним payload после принятого создания
- **THEN** сохраняются type generation, binding и результат без второго типа; изменённый payload конфликтует, ошибка binding не публикует видимый тип

#### Scenario: Удаление типа с задачами
- **WHEN** текущий разрешённый actor удаляет тип с выбранным target и mapping
- **THEN** собственные задачи переносятся однократно под frozen target graph, история/outbox и версии согласованы, другая компания не меняется; без target непустой тип не удаляется

#### Scenario: Конкурентная настройка или чужая операция
- **WHEN** операция уже занимает project type gate либо запрос ссылается на чужие actor/tenant/project/generation
- **THEN** конфликт/отказ сохраняет registry, граф, задачи и receipts; закрытие операции освобождает только собственные pins

#### Scenario: Сбой после принятого переноса или binding
- **WHEN** issue или workflow уже сохранил APPLIED, а project commit не состоялся
- **THEN** registry не публикуется частично, gate сохраняется до подтверждения cleanup, ограниченный worker завершает исходную операцию без второго переноса, history или outbox

#### Scenario: Отзыв исходных полномочий
- **WHEN** membership исходного actor приостановлено либо его настоящий USER_PAT отозван после APPLIED
- **THEN** новые пользовательские вызовы отклоняются, сохранённые actor/auth/membership/grant generations остаются неизменными, а техническое восстановление завершает прежний эффект без права нового Apply

#### Scenario: Поздняя доставка после отмены
- **WHEN** восстановление закрыло неизвестную операцию CANCELLED и приходит поздний Apply или Reserve
- **THEN** постоянные receipt и closure не допускают повторного эффекта или pin; обе очередности конкурентных Apply/Cancel сохраняют единственный результат
