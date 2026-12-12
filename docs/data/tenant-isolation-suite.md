# Общая проверка tenant isolation — TAS-309

Suite `TenantIsolationContractIntegrationTest` связывает executor TAS-307 с настоящими SQL templates TAS-308. Это проверки общей PostgreSQL/R2DBC инфраструктуры; сервисные repositories, project ACL, HTTP/gRPC, jobs/events/files и полный релизный gate остаются в доменных задачах и TAS-377.

## Исполнимая матрица изоляции TAS-377

[Сопоставление операций](../../scripts/harness/tenant_isolation.json) связывает 225 записей
[TAS-303](../b2b/inventory/api-operations.json), 93 действия и восемь назначений фоновых
задач [TAS-304](../b2b/inventory/access-matrix.json), 25 событий с областью TENANT и
обязательные проверки модулей. Для API взяты записи с targetPolicy TENANT_* или ADMIN_*.
В инвентаре есть исторические имена. Привязка по семейству указывает на общий механизм
проверки доступа, она не подтверждает существование одноимённого публичного endpoint.
Исключённые продукты не приобретают API. Сценарии оплаты идут отдельно в TAS-378.

В дополнение к историческому реестру три обязательных проверки обходят живые контракты.

* `TrustedGatewayContextTest` строит запрос по методу и шаблону каждого защищённого пути OpenAPI. Сверяет политику PAT и проверяет, что подмена контекста и отзыв полномочий не вызывают обработчик.
* `RpcContextSecurityTest` использует все политики RpcRoutePolicies с обязательной компанией. Проверяет допуск, отсутствие компании, чужую компанию и устаревшее поколение при контролируемом ответе источника полномочий.
* `McpToolPolicyTest` берёт имя и scope каждого инструмента из ToolRegistry. Проверяет вызов обработчика с достаточным правом и отказ после его отзыва.

Это проверки границы запроса. Для фиксации вызова используется тестовый обработчик. Изменения данных и отсутствие побочных эффектов в БД проверяют доменные сценарии. Полный сетевой вызов каждой операции из этого прогона не следует.

### Выполнение

```sh
python3 scripts/harness.py check --group harness
python3 scripts/harness.py check --module common-lib
python3 scripts/harness.py check --module grpc-common-lib
python3 scripts/harness.py check --module issue-service
```

Первая команда проверяет полноту сопоставления с инвентарём. Остальные команды запускают
реальные выборки модулей. Полный PR CI запускает `check --module` для каждого модуля из
[манифеста](../../scripts/harness/verification.json). В проверках с суффиксом `.it` имена IT
передаются Maven явно. Прогон требует изолированных контейнеров и тестовых данных.
Вывод harness и отчёты Surefire в target хранятся вне Git.

Для каждого класса из `requiredCases` нужен новый отчёт и каждый указанный успешный метод.
Пропуск, сбой, подмена метода соседним тестом и оставшийся XML прошлого запуска исключают PASS.
Параметризованные случаи проверяются с учётом сигнатуры, групповые счётчики учитывают все ошибки
и пропуски. При переименовании теста обновите ожидаемое имя и сохраните его утверждения.

- Общая проверка RLS ниже использует runtime-роль, одинаковые ключи и одновременные соединения.
- Gateway проверяет заголовки и привязку пути, Auth проверяет реальное членство и отзыв доступа.
  Проверки CapabilityEvaluator повторяют каждое действие над проектным содержимым и уведомлениями
  с правильной, чужой и устаревшей привязкой. Права владельца проверяются повторно после отказа.
- Проекты, задачи и workflow сверяют видимость данных, счётчики, вложенные ID, идемпотентность
  и откат при ошибках. Тесты вложений проверяют чужой путь, запрет удаления без задания
  и сохранность версии. Уведомления, повторы outbox и OAuth проверяют собственные границы.
- Сохранение состояния проверяют сервисные сценарии, включая отказ до записи. Для проверки
  конкретного сетевого пользовательского пути дополнительно нужны соответствующие сценарии
  из [каталога E2E](../testing/backend-e2e-scenarios.md).

## Фикстура и повторное использование

`TenantIsolationFixture` запускает собственный PostgreSQL16 Testcontainers. Bootstrap выполняется оператором, пример схемы — LOGIN deployer с явным SET ROLE migrator, затем обе таблицы защищаются shipped protect-table и проверяются shipped audit. Запросы suite используют отдельный LOGIN `taska_project_app` с временным случайным паролем. `session_user=current_user=taska_project_app` проверяется явно; superuser не используется для тестируемых бизнес-запросов.

Оператор используется только для подготовки данных, ANALYZE и наблюдения pg_stat_activity. reset удаляет исключительно таблицы своего контейнера. Один проект и три задачи на каждую из A/B имеют одинаковый project_key и номера задач 1..3, разные tenant/project/id. FK `(tenant_id,project_id)` ссылается на составной ключ проекта. Это позволяет обнаружить утечку даже при совпадающих бизнес-ключах. Контекст создаётся test-only helper в пакете verifier: production API формирования доверенного контекста не расширяется.

Fixture экспортируется в отдельном `common-lib-1.0-SNAPSHOT-tests.jar` (только `TenantIsolationFixture*.class`, без executable tests). Сервис может подключить её test dependency:

```xml
<dependency>
  <groupId>ru.taska</groupId><artifactId>common-lib</artifactId>
  <version>${project.version}</version><type>test-jar</type><scope>test</scope>
</dependency>
```

Обычная dependency common-lib также нужна для executor и SQL resources. Test dependencies не транзитивны: потребителю нужны JUnit Jupiter, Testcontainers PostgreSQL, r2dbc-pool, reactor-test и PostgreSQL driver (см. common-lib/pom.xml). Собирать reactor через `verify`/`install`, чтобы classifier был создан на package phase. Подключение к существующим сервисам не делается автоматически.

В сервисном тесте `try (var fixture = new TenantIsolationFixture(1))` создаёт изолированный стенд, `reset(3)` наполняет его, `as(A, fixture.executor.execute(db -> ...))` запускает операцию под доверенным test context. При адаптации к реальной схеме сервиса применяйте его собственные новые migrations и repositories; общая fixture использует только учебные projects/issues TAS-308. Не подключать её к стенду/production и не заменять ею доменные проверки. Класс fixture присутствует только в test classifier и не попадает в production jar.

## Проверяемые сценарии

- JOIN, EXISTS, aggregate/count, window functions: оба tenant получают ровно свои строки/счётчики; явный foreign predicate возвращает пустой результат. Запросы без tenant predicate намеренно проверяют резервную защиту RLS; production SQL обязан содержать явный tenant predicate.
- INSERT, INSERT SELECT, UPDATE/DELETE и writable CTE с RETURNING: собственные изменения успешны, чужие строки недоступны. WITH CHECK отвергает чужой INSERT/смену tenant (42501), composite FK — ссылку на чужой проект (23503). Состояние обеих компаний проверяется после отказов.
- R2DBC Statement.add с bind-параметрами: пакет с foreign второй записью полностью откатывается, собственный пакет возвращает только A.
- Nested execute работает в одной transaction/connection; смена компании в nested scope отменяет все записи, даже если ошибка поймана.
- Повтор снаружи execute после SQL error 22012 создаёт новую transaction, первая запись откатывается, повтор с тем же id успешно создаёт ровно одну запись. Context следующего B не содержит A.
- Отмена после успешного batch во время pg_sleep: наблюдается реально запущенный SQL, затем выполняется cancellation, проверяется rollback, чистый slot и освобождение PostgreSQL locks. Дополнительные случаи cancellation/error/commit failure уже находятся в `TenantTransactionExecutorIntegrationTest` и `TenantTransactionExecutorFailureTest`.
- Pool maxSize=1 детерминированно проверяет A/B reuse и отсутствие transaction-local tenant/actor вне scope. Pool maxSize=2 запускает 24 A/B операции с concurrency=2; latch требует реального одновременного владения двумя разными backend PID. После операций обе physical sessions удерживаются одновременно и проверяются на отсутствие tenant/actor.

## Планы и объём данных

Плановый сценарий создаёт 20 000 issues на компанию (40 000 всего), выполняет ANALYZE, затем под app role для каждой компании запускает `EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)` выборки по tenant/project и диапазону issue_number 10..20. Seqscan не отключается, planner settings не форсируются. Допускается Index Scan, Index Only Scan или Bitmap Index Scan/Bitmap Heap Scan; конкретное имя/тип индекса не фиксируется. Ожидается индексный доступ с tenant-leading ключом и ровно 11 фактическими строками. JSON plans сохраняются в ignored `common-lib/target/tenant-isolation-plans/`; timing не является порогом CI. Это воспроизводимый smoke для selective query, а не гарантия планов всех сервисных запросов или production latency. Доменные задачи фиксируют свои планы на реалистичном объёме.

## Запуск и CI

```sh
./mvnw -B -ntp -pl common-lib -am verify
python3 scripts/harness.py check --module common-lib
# Только suite во время разработки:
./mvnw -B -ntp -pl common-lib -am test \
  -Dtest=TenantIsolationContractIntegrationTest -Dsurefire.failIfNoSpecifiedTests=false
```

Нужен работающий Docker daemon. Отсутствие Docker — ошибка, тесты не превращаются в skip. Suite входит в стандартный Surefire, а manifest common-lib.verify требует его отдельный свежий ненулевой XML report сверх общей wildcard-проверки. Поэтому удалённый/невыбранный/skipped/упавший suite ломает check в PR CI. Дополнительного ручного workflow не требуется.
