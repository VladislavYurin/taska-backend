# Счёт и операторская выдача (TAS-482)

## Скачивание

`GET /api/v1/tenants/{tenantId}/billing/invoices/{invoiceId}/document` выдаёт PDF выставленного счёта. Номер документа присвоен при выпуске. Кассовый чек и корректировка в эту операцию не входят. Публичных ссылок, поиска по адресу и выдачи данных профиля через архив нет.

Добавить в доверенную конфигурацию связь api-gateway → billing-service для `ru.taska.b2b.v1.BillingService/DownloadInvoiceDocument`, действие `downloadInvoiceDocument`, scope `read`, режим `BOUND`, только для тех же типов учётных данных, что и GetBillingProfile. Для Global Admin через web нужна сессия с проверенной MFA и выбранная компания. Billing проверяет полномочия онлайн до запроса документа и перед передачей. Gateway проверяет тип, целостность потока и размер до 2 МиБ, возвращает attachment с private, no-store.

После TAS-356 установить 0024. Для ранее выставленных счетов появится PENDING. При новом выпуске в той же транзакции резервируется документ. Успешная генерация сохраняет закрытый объект в PostgreSQL, версия 1, ID равен invoiceId и допустим только в паре с tenantId. Включены RLS и проверка неизменности. Ошибка записи отменяет незавершённую транзакцию. Ошибка адаптера оставляет PENDING. Повторный GET пробует завершить генерацию из исторического снимка. Неподтверждённая конфигурация и отсутствие коммерческих данных старого счёта дают 503. Проверять очередь в рамках одной компании по `invoice_documents.state`. Не переписывать исходные снимки.

Встроенный шаблон счёта `doc-v1` поддерживает текст, доступный в Liberation Sans. Для SANDBOX документ получает отметку SANDBOX. Для LIVE оператор должен предварительно одобрить макет и задать точную пару `billing.documents.live-seller-template=<sellerProfileVersion>/doc-v1`. По умолчанию LIVE закрыт. Иное оформление требует отдельного адаптера и версии. Готовый PDF остаётся доступен при отключении выпуска. Перед откатом закрыть маршрут, сохранить миграцию и архив.

## archive-case

Процедура [D253 / ES_V1](../docs/b2b/retention-policy.md) выполняется на изолированной операторской машине. Не добавлять операторские ключи в запущенный admin-service. В БД admin требуется применённая миграция TAS-350. Нужен отдельный клиент со строго ограниченными ролями. Роль аудита читает и добавляет квитанции в `taska.admin_audit_log` на primary, без UPDATE и DELETE. Роли архива разрешено USAGE схемы taska и только EXECUTE функции `taska.archive_invoice(uuid,uuid,bigint)` в billing. Эту функцию нельзя вызывать от имени приложения. Разрешение функции выдаётся отдельно при вводе в эксплуатацию. Не предоставлять SELECT таблиц или доступ к учётным записям. Секреты и подписи не передавать через аргументы shell, Git, терминал и журналы.

Сборка — `./mvnw -pl admin-service -am package`. По умолчанию запускается локальный JAR, в поставке можно задать ARCHIVE_CLI_JAR. Сервисные файлы и доверенные адреса задаются операторской средой вне Git.

| Параметр | Назначение |
|---|---|
| ARCHIVE_AUDIT_JDBC, ARCHIVE_BILLING_JDBC | Раздельные PostgreSQL URL без параметров, SSL verify-full обязателен |
| ARCHIVE_AUDIT_USER, ARCHIVE_BILLING_USER | Раздельные operator logins |
| ARCHIVE_AUDIT_PASSWORD_FILE, ARCHIVE_BILLING_PASSWORD_FILE | Пути к закрытым файлам |
| ARCHIVE_AUDIT_CA, ARCHIVE_BILLING_CA | Корневые сертификаты БД |
| ARCHIVE_IAM_PUBLIC_DER | Доверенный открытый RSA ключ субъекта подписи IAM, X.509 DER |
| ARCHIVE_PERMIT_PIPE | FIFO с правами 0600 владельца процесса в его закрытом каталоге. Читатель передаёт секрет только в защищённый процесс выдачи |
| ARCHIVE_DELIVERY_HTTPS | Утверждённый оператором URL без перенаправлений, query и credentials |
| ARCHIVE_TLS_KEYSTORE, ARCHIVE_TLS_PASSWORD_FILE | PKCS12 клиента mTLS и закрытый файл пароля, сервер проверяется системным trust store JVM |

Для каждой команды доверенная IAM выдаёт свежий RS256 JWT. В первой строке stdin поступает только он. Профиль подписи `typ=taska-archive+jwt`, `iss=taska-operator-iam`, `aud=archive-case`, срок между iat и exp до 60 секунд. Поля jti, sub, caseId, tenantId и элементы documentIds — UUID. sub обозначает действующую операторскую идентичность. Привязка к command, положительной authVersion, financialCaseAllowed=true, source=FINANCIAL_ARCHIVE и role=SERVICE либо role=GLOBAL_ADMIN с webEmailMfa=true. Заблокированный профиль как источник запрещён.

1. `scripts/archive-case plan` фиксирует цель FINANCIAL_DOCUMENT_REQUEST, компанию и от одного до восьми конкретных ID счетов. Право на выбранные документы подтверждает оператор, удалённая учётная запись не используется.
2. `scripts/archive-case verify` требует тот же набор и текущий signed outcome. Для DOCUMENT_ADDRESSEE проверить исходный канал и независимую финансовую ссылку, verificationMethod=CHANNEL_AND_REFERENCE. При утрате канала либо для CURRENT_REPRESENTATIVE требуется MANUAL_AUTHORITY с проверкой действующего основания. IAM указывает результат в authority, отдельно проверенные verifiedRecipientRef и deliveryChannelRef (UUID), от двух до четырёх разных privateEvidenceRefs (UUID) и recipientKey (base64 X.509 DER RSA от 2048 бит). В FIFO один раз передаются две строки, permitId и секрет. В журнале только привязанный хеш секрета и срок 600 секунд.
3. `scripts/archive-case deliver` повторяет проверку с теми же доказательствами, получателем, ключом, каналом и permitId в новом JWT. На второй строке stdin ожидается секрет из защищённого процесса. COMMIT уникальной DELIVERY_PERMIT_CONSUMED предшествует чтению содержимого и STREAM_STARTED. Для каждого документа проверяется SHA-256. Передача через mTLS POST с Idempotency-Key=permitId и X-Delivery-Channel. Тело application/jose — compact JWE RSA-OAEP-256/A256GCM для отдельного ключа адресата. Внутри JSON с caseId, permitId, recipient, channel и documents, в котором каждому ID соответствует base64 PDF. Подтверждение канала — HTTP 204 с X-Confirmed-Permit, равным permitId. Подтверждать только завершённую передачу. Plaintext на диск не сохраняется.
4. При отказе сверить квитанции на primary. При неизвестном результате потребления клиент перечитывает квитанцию и поток не запускает. Для нового разрешения после DELIVERY_FAILED либо не ранее чем через 120 секунд после истечения прежнего без результата IAM обязана отдельно подтвердить отсутствие фактической выдачи, noPriorDeliveryVerified=true. Подтверждённая выдача закрывает case. Очистка проверочных материалов, правовое блокирование, сроки обращения и аудит регулируются D253 и отдельным процессом retention. Журнал и разрешение не содержат исходного email, документов, доказательств и ключей доставки.

Доступность live-реквизитов, операторской IAM и внешнего подтверждающего канала локально не проверяется. Для проверки использовать синтетические материалы, команду `python3 scripts/harness/invoice_documents_e2e.py` и ArchiveCaseIntegrationTest.
