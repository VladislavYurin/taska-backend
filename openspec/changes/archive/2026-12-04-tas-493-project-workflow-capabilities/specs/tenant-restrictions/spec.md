## ADDED Requirements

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
