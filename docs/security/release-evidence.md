# TAS-379. Проверка готовности выпуска

Проверку запускает оператор в чистой рабочей копии. Нужен доверенный каталог,
куда результаты передал сборщик CI с контролем происхождения артефактов. Исключите
ручное редактирование, права записи для авторов PR и подстановку чужих результатов.
Инструмент проверяет содержимое, SHA и среду. Он не подтверждает личность поставщика
и не заменяет независимую подпись ответственного за безопасность.

```sh
python3 -B scripts/operations/release_gate.py --environment isolated --receipts "$RECEIPTS"
```

Выберите существующий каталог без символьной ссылки. При отсутствии каталога или подмене его файлом
проверка вернёт `receipts=INVALID`. Если в каталоге нет отдельного отчёта, он получит `MISSING`.
Некорректный тип поля даёт `INVALID`, а неуспешная проверка в корректном отчёте даёт `FAIL`.
Для решения GO рабочая копия должна оставаться чистой на одном SHA до и после чтения отчётов.

Доступны isolated, stage и live-candidate. Одна команда относится к одной среде.
Команда не читает переменные с ключами, не запускает deployment и ничего не отправляет.
Код 0 означает GO. При NO_GO возвращается 1. Недостающие доказательства блокируют выпуск.

## Контракт квитанций

Один обычный файл UTF-8 JSON на группу, до 128 КиБ, имя равно check с расширением
`.json`. Поля sourceSHA и environment должны совпадать с Git HEAD и параметром команды.
Статус status и каждое значение checks должны быть PASS. Необязательный массив findings
содержит категории CRITICAL, HIGH, MEDIUM, LOW или INFO. Первые две всегда блокируют выпуск.
Описание находок и рабочие данные остаются у поставщика. Отчёт агрегирует только счётчики.

| Файл | Ключи checks |
| --- | --- |
| TAS-377.json | list, search, count, aggregate, runtimeRlsPool |
| auth.json | forgedPath, forgedHeader, forgedService, staleGrant, revokedGrant, readAdminMutation, grantWithoutMfa |
| files.json | revokedDownload, revokedExport |
| jobs.json | workerScope, replay, outbox |
| TAS-378.json | grpc-common-lib.verify, billing-service.verify, notification-service.verify, cleanStart, restore, latePaymentAfterRestore |
| provider.json | tampering, duplicates, reordered, unknown, timeout, refund, dispute |
| ui.json | TAS-287, TAS-292 |
| cutover.json | dryRun, resume |
| restore.json | restoreAlongsideOtherTenant, lateEvents |
| policy.json | documents, commercial, retention, liveReadiness |

Для TAS-378 используйте JSON полной приёмки платежей на том же SHA. Статус LOCAL_PASS
и прежний отчёт без трёх проверок восстановления не позволяют продолжить выпуск.
Для остальных групп
поставщик приводит фактические результаты к этой схеме. Файл с фиктивным успехом
не является результатом теста. Незавершённые проверки оставьте отсутствующими.
Если экспорт в данной версии не реализован, подтвердите блокировку соответствующего
действия на уровне общих правил доступа и отсутствие действующих ранее выданных ссылок.
Для выпуска в live дополнительно нужны утверждённые политики и явное разрешение оператора.

## Регрессии

PR CI запускает `scripts/harness/test_release_gate.py` вместе с другими тестами harness.
В `CapabilityEvaluatorTest` отдельно проверяется отзыв скачивания и экспорта, отсутствие
выдачи расширения полномочий без MFA и запрет изменений для READ. В
`AttachmentLifecycleIntegrationTest` проверяются реальные отказы после отзыва доступа.
`ProviderInboxIntegrationTest` проверяет подпись, чужого продавца и среду до записи
в журнал. Эти тесты покрывают часть доказательств, необходим полный набор от поставщиков.
