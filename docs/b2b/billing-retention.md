# TAS-571. Архивные копии billing-service

Реализация следует [ES_V1](retention-policy.md) из TAS-520. Миграция 0093 добавляет отдельное хранилище закрытых копий с RLS и контрольной точкой. В исходных счетах, платёжных операциях и ledger ничего не меняется. Выдача документов остаётся отдельной операцией TAS-482. Хранилище BLOCKED_LEGAL в этот контур не подключать.

## Проверенный источник

Без одобренного поставщика BillingRetentionConfiguration.Authority задача возвращает HELD. Приложение не подставляет дату импорта, текущую дату, тестовый ключ или подключение business-роли. Для подключения требуются выделенное соединение taska_billing_job, публичный ключ Ed25519 утверждённого источника и независимый перечень точных Target с повторным включением неподтверждённых действий. Планировщик запускается каждый час. Источник отвечает за полноту ежедневного перечня. Подключение этих реквизитов и импорт реальных закрытий в локальном режиме отсутствуют.

Владелец данных материализует только явно разрешённую зашифрованную копию. Подписывается точное UTF-8 сообщение AccountingEvidence.Source.message(). Поля разделены LF без заключительного перевода строки. По порядку идут строка taska-billing-retention/ES_V1, tenant UUID, dataset, record UUID, case UUID, десятичная версия источника, SHA-256 закрытой копии в lowercase hex и оригинальное JSON evidence. Приватный ключ находится у источника. Закрытая копия недоступна на чтение ролям приложения, администратора и job.

В JSON обязательна положительная disposition ERASE_AUTHORIZED и sourceEvidenceRef. Для финансовых фактов нужны bookId, fiscalPeriodId, closingRevision, closed, lastEntryAt, precision, fiscalZone, extensionsVerified, extensions и ossApplies. Сохранить исходное значение lastEntryAt. Для INSTANT используется UTC instant. Для DATE применяется исключительная граница следующих суток в зоне источника. Не переносить исправление на другие факты. Для изменения опорной даты увеличить closingRevision, проверить допустимость срока и повысить source_version только связанных записей. Изменение книги или периода той же строки запрещено. Входные налоговые и claim-продления должны включать все действующие требования.

- Для invoice, строк, credit notes, ledger, платежей, возвратов, споров и financial_approval_evidence применяется максимум шести календарных лет и проверенных продлений. В последний класс входят подтверждающие subscription_plan_changes и subscription_command_receipts с coverage. Для claimRetentionUntil нужен идентификатор claimCase. Пустая карта означает подтверждённое отсутствие продлений только при extensionsVerified=true.
- Для OSS требуются явная применимость и operationAt. Срок вычисляется до начала года через десять лет от ближайшей следующей границы фискального года. Для отдельного oss_transaction_records применяется anchor OPERATION_YEAR_END_AT. Для финансовой копии продление входит в specialTaxRetentionUntil. Неразрешённая налоговая применимость блокирует обработку.
- Только raw_provider_payload после подтверждённого settlementState TERMINAL получает собственные 30 суток от terminalAt. При UNKNOWN, открытом споре или отсутствии подтверждения такое разрешение выдавать нельзя.

## Исполнение и повтор

В доверенном графе нужен подписанный mTLS вызов из billing-service в tenant-service к ru.taska.b2b.v1.RetentionControlService/Process. Значения SERVICE, RETENTION, tenantMode NONE, processRetentionStep, retention:process и mutation=true. Для точечного hold указывать owner_service billing-service, subject_kind FINANCIAL_FACT, subject_id компании и точный dataset и recordId, как в [правилах TAS-520](retention-policy.md). Контроль запрашивается отдельно для каждой копии.

SNAPSHOT и ADMIT идут вне транзакции владельца. Проверяются совпадение срока, disposition ERASE, версия политики, поколение hold и квитанция. До удаления владелец повторно проверяет привязку, SHA-256, подпись, версии и срок под блокировкой строки. Изменение после допуска требует ручной сверки. Один UPDATE очищает только sealed_copy и одновременно сохраняет decision_id, applied_at и точные поля CONFIRM без контекста авторизации. При потере ответа владелец повторяет CONFIRM с новой подписью контекста по сохранённой квитанции. Перезапуск не создаёт платёжных команд. Стандартный доступ к закрытым данным не предоставляется.

Откат начинается с остановки выдачи новых Target. Сохранить журнал и повторить подтверждения принятых действий под теми же идентификаторами. Не откатывать чекпоинты и не восстанавливать уже удалённые копии из прежнего backup.

## Локальная проверка

Команды для двух сервисов выполняются последовательно. Вторая команда дополнительно выбирает интеграционные тесты, которые не входят в обычный verify.

```bash
./mvnw -B -ntp -pl billing-service -am test -Dtest=AccountingEvidenceTest,BillingRetentionIntegrationTest,InvoiceIntegrationTest -Dsurefire.failIfNoSpecifiedTests=false
./mvnw -B -ntp -pl tenant-service -am test -Dtest=RetentionControlIT,RetentionPolicyTest -Dsurefire.failIfNoSpecifiedTests=false
```
