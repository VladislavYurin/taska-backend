# Нативные список задач, поиск и доска — TAS-344 и TAS-597

`TenantIssueGrpc` обслуживает ListIssues, SearchIssues и ListIssuesForBoard в профиле tenant-storage.
Арендатор, actor, scopes и action берутся из проверенного message-bound RPC-контекста.
Tenant/project predicates применяются до count, window, cursor и LIMIT. Пустая страница
сохраняет total исходной отфильтрованной области. Сетевой отказ authority не подменяется
нулевым результатом. Перед возвратом результата срок всех permits проверяется повторно.

## Список задач проекта

В режиме `tenant-storage` запрос `GET /api/v1/projects/{projectId}/issues` использует
подписанный RPC `ListIssues` с действием `listIssues`. Для чтения коллекции требуется
разрешение на проект (`issue.search`). Переменная `ISSUE_LIST_ROLES` действует
только в classic. При переходе с изменённой конфигурации classic нужно сверить
права чтения, включая VIEWER. Проект, которого нет в доступной области
пользователя, возвращает HTTP 404. При ошибке проверки прав перехода в classic нет.

Нумерация страниц начинается с нуля. По умолчанию размер равен 20. Конфигурация
`IssueProperties.pagination` задаёт размер по умолчанию и верхнюю границу,
при этом предел хранилища составляет 100 задач на страницу. Некорректные UUID,
ключ статуса вне формата `[A-Z][A-Z0-9_]{1,63}`, отрицательная страница или размер
вне диапазона возвращают HTTP 400.

Условия `status`, `assigneeId` и `labelId` действуют одновременно. В ответе `items`
содержит активные задачи в порядке `created_at DESC, id DESC` при любом сочетании
фильтров. Сортировка classic без фильтра по метке была по возрастанию времени создания
и в этом изменении сохраняется. Поле `totalCount` отражает число совпадений до
разбиения на страницы. Все активные метки каждой задачи возвращаются в порядке
`name ASC, id ASC`, в отсутствие меток возвращается пустой массив. Задачи, метки
и число совпадений читаются в одном снимке PostgreSQL.

## Поиск и доска

Поиск без projectId получает полный текущий ListMyProjects из project-service и проверяет
права пакетами по 100, без усечения первой страницей. Внутренний запрос включает
include_archived=true; producer подтверждает includes_archived=true. Старый producer без
подтверждения даёт UNAVAILABLE вместо скрытого усечения доступных архивных проектов. Публичный размер страницы и минимальная
длина query берутся из IssueProperties; сортировка created_at/id убывающая. Метаданные типов
и ключ проекта поступают тем же scoped batch от владельца, без глобального enrichment.
Фильтры tenant/project, типа, статуса, исполнителя, автора, приоритета и текста применяются
в SQL; %, _ и ! в тексте ищутся буквально.

Доска использует текущие категории workflow; done_status_keys клиента не задают права
или категорию DONE. includeDone и doneSince применяются до window. column_ordering задаёт
порядок объединённых колонок, не меняя категорию и фильтрацию DONE. Курсор created_at/id
возрастающий либо updated_at/id убывающий в соответствии с порядком выбранной колонки.
Labels фильтруются до агрегатов с исключением удалённых меток. Native responses содержат
status_total_count, total_count/has_more для выбранного статуса и board_read_version=1.

Возвращаемые метки и watchers ограничены выбранными задачами и актуальными полномочиями.
Подтверждённые вложения считаются одним scoped SQL-запросом для выбранных задач. Репортёр
не обогащается прежними данными профиля. Перед запросом профилей исполнителей в gateway
проверяется текущее membership этих UUID одним ограниченным batch; удалённое членство
не приводит к запросу глобального профиля. Native comments пока не активированы (TAS-362),
поэтому в этом профиле нет созданных через поддерживаемый API комментариев; счётчик равен нулю.
Это не реализация CRUD комментариев и не перенос legacy данных.

Дополнительная миграция индексов не меняет ранее применённые changesets.
До операторской активации нужны managed trust edges issue-service → project-service
ListMyProjects/GetProjectInfoBatchInternal, workflow GetWorkflowForProject и membership
batch tenant-service; gateway → issue SearchIssues/ListIssuesForBoard. Обычный профиль
не переключается автоматически, общий стенд не изменяется.

## Проверки

```sh
python3 scripts/harness.py check --module issue-service
python3 scripts/harness.py check --module api-gateway
python3 scripts/harness/issue_queries_e2e.py
```

PostgreSQL-тесты проверяют LOGIN/RLS, scoped totals/window/cursors, фильтры, отзыв/expiry,
аудит и планы индексов. Native E2E использует собственные PostgreSQL/Kafka/S3, реальные
REST/mTLS/JWS и прямой RPC; подписанная очистка затрагивает только ресурсы прогона.
