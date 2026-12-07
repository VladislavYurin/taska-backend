# Нативные связи задач — TAS-364

Профиль `tenant-storage` реализует существующие `ListIssueLinks`, `CreateIssueLink`,
`DeleteIssueLink` и поле `links` в `GetIssueDetails`. REST — `/api/v1/issues/{issueId}/links`
и `DELETE /api/v1/issues/{issueId}/links/{linkId}`; источники полей — OpenAPI gateway и
`grpc-common-lib/src/main/proto/v1/issue-service.proto`. Classic adapter этим изменением
не переключается на native хранилище.

Actor берётся из verified context и сравнивается с телом RPC. Primary authority проверяет
оба конца через `link.read/create/delete`, текущее членство, проект и его архивацию.
Межпроектная связь по-прежнему запрещена, в native режиме она маскируется как 404 вместе
с чужим tenant/неизвестным UUID. VIEWER читает, MEMBER/PROJECT_ADMIN и администратор своей
компании работают по существующей capability policy. Глобальная роль требует проверенного
административного scope/MFA; обходы записываются в аудит.

`issue-links-tas364` добавляет `taska.issue_links`: tenant/project, source/target, тип,
created_by/created_at/deleted_at. Составные FK обоих концов запрещают чужой tenant/project;
FORCE RLS и app LOGIN используют штатные protect/audit scripts. Активные BLOCKS/DUPLICATES
уникальны по направлению, RELATES_TO — по неупорядоченной паре в tenant. ON DELETE CASCADE
обеспечивает штатную физическую очистку собственных задач проекта. Старые changesets не меняются.

Обе задачи блокируются по стабильному порядку UUID. Связь, увеличение обеих версий,
две записи истории, два outbox события ISSUE и обязательный аудит коммитятся вместе.
Ошибки или истёкшее разрешение откатывают всё. Поле `version` может поэтому измениться
у обоих концов; обычный PATCH со старым If-Match получает конфликт. Контракт связей не
вводит idempotency key: повтор create — ALREADY_EXISTS/409, повтор delete — NOT_FOUND/404.
Обратная directed-связь допустима, обратная RELATES_TO считается дубликатом.
При гонке create/delete порядок определяется блокировкой пары. Если первым выполняется
create при существующей активной связи, он получает 409 без эффектов, затем delete удаляет
связь. Если delete коммитится первым, create создаёт новую активную строку. Ошибка 409
не означает принятую команду создания. Версия каждого outbox ISSUE относится к его
aggregateId: у двух концов могут быть разные версии, общей версии пары нет.

Список упорядочен `created_at,id`, без отдельной пагинации/total в существующем DTO.
List/details исключают удалённые цели до формирования коллекции. History фильтрует
LINK_CREATED/LINK_DELETED по linkId, обеим активным задачам и тому же tenant/project;
история остальных событий сохраняется. Очистка связи с мягко удалённой целью разрешена
после проверки обеих задач и проекта. Payload history/outbox содержит идентификаторы,
тип, actorUserId и версию; summary, описание и профили авторов туда не копируются.
Отказ ACL конкретной цели скрывает её; недоступность primary authority возвращает
UNAVAILABLE для всего чтения, чтобы временная ошибка проверки не выглядела пустым списком.

Проверки: `TenantIssueLinkIntegrationTest` использует настоящий Postgres app LOGIN,
FK/RLS, конкуренцию и откат эффектов. `python3 scripts/harness/issue_links_e2e.py`
проверяет REST, текущие primary ACL и native wiring на собственном Compose с cleanup.
Это не подтверждение состояния общего стенда или доставки уведомлений.
