# TAS-572. Совместная проверка backend

[Состав](tas-572-sources.json) содержит базу develop и отдельно проверенные головы исходных PR. Номер PR и ключ Jira различаются. Кандидат строится в feature/TAS-572 от TAS-378 с сохранением Git-истории входных веток. Развёртывание и изменение develop в проверку не входят.

### Проверка исправлений после ревью

- Для банковского продления обеспечить одновременное подтверждение одного уведомления несколькими обработчиками. Проверить ровно одну квитанцию и один результат записи. Другая запись inbox или другое время создания не должны считаться успешным повтором.

- В общей истории billing сверить неизменность предыдущих changeset и наличие 0094 после 0093. Списание должно связываться только с одним зачётом. Проверить два частичных списания, повторное обращение и недостаточный остаток. Исторические списания по незавершённым резервам без подтверждённой привязки требуют сверки до применения 0094.
- В проверках отправителя приглашения сохранить причины ограничений компании и повторную проверку прав. После ожидания блокировок устаревшие данные не должны разрешить выдачу членства.
- Для фоновых заданий проверить сохранение назначенного срока повтора при ошибке, классификацию ошибок в метриках и диагностику неоднозначной отправки. Проверить, что общий пул подключений сохраняет контекст оператора и компании до завершения транзакции и не передаёт его следующему запросу.
- Для шлюза отдельно проверить отмену, отказ при резервировании и ошибку освобождения ресурса. Проверить запрет повторного вызова обработчика при повторной подписке и отказ при отзыве глобальной сессии из контекста компании.

### Отдельная проверка API биллинга

[TAS-574](https://jira.ozero.dev/browse/TAS-574), [TAS-575](https://jira.ozero.dev/browse/TAS-575) и [TAS-576](https://jira.ozero.dev/browse/TAS-576) проверяют отдельно. В этом кандидате их нет. Для [PR 418](https://github.com/VladislavYurin/taska-backend/pull/418) на cd8012ae предварительная сверка с 7612c562 выявила два конфликта:

- В AdministrativeAccess.java при отдельной проверке учитывать уже существующие операции getTenantExport и downloadTenantExport. Для чтения финансовых фактов в PR 418 добавлены listSubscriptionPeriods, listInvoices и getInvoice. Команды изменения подписки и выставления счёта не должны получить доступ по праву чтения.
- В docs/testing/backend-e2e-scenarios.md оба изменения добавляют сценарии в одну позицию. Проверки остаются в своих ветках.

### Зависимая проверка квот

[TAS-577](https://jira.ozero.dev/browse/TAS-577) открыта отдельным [PR 423](https://github.com/VladislavYurin/taska-backend/pull/423) поверх кандидата. Её проверяют после обновления TAS-572. Включение коммита этой ветки в её собственную базу преждевременно закрыло бы PR.

## Состав и миграции

Получить полную историю и в корне кандидата выполнить команду:

```bash
python3 scripts/verify_backend_candidate.py
```

Скрипт проверяет, что HEAD содержит каждый выбранный SHA. Для изменённых native changelog сравниваются id и author, содержимое и относительный порядок changeset каждой исходной ветки. Для SQL сравнивается объект Git с текущим файлом. При добавлении PR сверить новый SHA, обновить состав и повторить проверку. Порядок задаётся changelog владельца, числовой суффикс не является ключом Liquibase.

- Новые JDBC/R2DBC-эффекты выполняются только в собственных тестовых базах. В Tenant публикация очередей следует за созданием dispatch-таблиц. Для Notification сохраняются как подтверждения удаления, так и пробуждение очередей. Monitoring использует уже созданные очереди.
- Схемы с protect-table.sql и явные tenant_guard сверяются по каталогу PostgreSQL под ролью приложения. Технические таблицы с доступом только выделенной роли проверяются собственными тестами владельца. Отдельная проверка Billing исключает выдачу зашифрованной копии административной и прикладной ролям.
- При изменении регистрации вызова сверить метод, выпуск контекста, issuer, scope, проверку получателя и запрет для иной компании. В частности, чтение состояния экспорта и загрузка допускают выбранную компанию, создание экспорта изменяет состояние и требует отдельного права.

## Последовательность

```bash
OPENSPEC_TELEMETRY=0 openspec validate --all --strict --no-interactive
OPENSPEC_TELEMETRY=0 openspec validate --archived --no-interactive
python3 scripts/harness.py docs-check
python3 scripts/harness.py check --group harness
python3 docs/b2b/contracts/validate_contracts.py
python3 -B scripts/verify_backend_candidate.py --contracts
python3 scripts/verify_retention_policy.py
./mvnw -B -ntp test-compile
```

Для Python-зависимостей см. [проверку контрактов](../b2b/contracts/README.md). Параметр `--contracts` сравнивает метод и путь каждого operationId в публичной схеме и B2B с исходными ветками. Для каталога gRPC сверяет политику каждого маршрута целиком, в том числе audience, обязательность компании и тип операции. Публичная схема находится в [api-gateway](../../api-gateway/src/main/resources/static/openapi.yml). Проверить её опубликованные операции и каталог MCP совместно с проверками доступа. Дополнительно к CI выбрать изменённые классы, включая IT, и сверить результаты Surefire с фактическим списком. McpComposeE2EIT требует отдельного стека и включается отдельно.

```bash
base=$(git rev-parse --verify "$(python3 -c 'import json; print(json.load(open("docs/agents/tas-572-sources.json"))["base"])')")
selectors=$(git diff --name-only "$base"...HEAD | awk -F / '/\/src\/test\// && /(Test|IT)\.java$/ && !/McpComposeE2EIT/{sub(/\.java$/,"",$NF); print $NF}' | sort -u | paste -sd ',' -)
test -n "$selectors" && ./mvnw -B -ntp -fae test -Dtest="$selectors" -Dsurefire.failIfNoSpecifiedTests=false
```

В собственном Docker последовательно запустить нужные сценарии из [реестра проверок](verification.md). Дождаться успешной очистки каждого запуска. Не использовать общий стенд. Протоколы и креденшелы остаются вне Git.

```bash
python3 -B scripts/harness/clean_start_e2e.py
python3 -B scripts/harness/cutover_drill.py
python3 -B scripts/harness/restore_drill.py
python3 -B scripts/harness/tenant_management_e2e.py
python3 -B scripts/harness/issue_subresources_e2e.py
python3 -B scripts/harness/tenant_invitation_acceptance_e2e.py
python3 -B scripts/harness/tenant_invitation_lifecycle_e2e.py
python3 -B scripts/harness/administrative_invitations_e2e.py
python3 -B scripts/harness/tenant_work_e2e.py
python3 -B scripts/harness/tenant_cleanup_e2e.py
python3 -B scripts/harness/billing_acceptance.py
```

Зафиксировать SHA, фактическое количество тестов и состояние очистки в PR. После изменения состава повторить затронутые сценарии. Провести независимую проверку CI и открытых замечаний. Успешная локальная сборка не является разрешением на выкладку.
