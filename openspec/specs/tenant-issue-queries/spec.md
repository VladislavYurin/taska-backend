# tenant-issue-queries Specification

## Purpose
Обеспечить поиск, доску и агрегаты задач только в актуальной разрешённой области компании и проектов, сохраняя публичные фильтры, курсоры и безопасное обогащение.

## Requirements

### Requirement: Scope before aggregation
Система SHALL применять tenant и актуальные project ACL до страниц, totals, групп и лимитов колонок.
#### Scenario: Foreign company
- **WHEN** пользователь A ищет совпадающие ключи или метки компаний A/B
- **THEN** строки и агрегаты содержат только разрешённые данные A
#### Scenario: Readable archived project
- **WHEN** глобальный поиск выполняется без projectId и доступный проект архивирован
- **THEN** его задачи не теряются из scope; обычный список проектов сохраняет прежний фильтр архива
#### Scenario: Revoked authority
- **WHEN** membership или project permission отозваны
- **THEN** REST и прямой RPC отказывают без раскрытия данных и без записи

### Requirement: Board contract
Система SHALL сохранять фильтры, порядок, курсоры и ограничения колонок; DONE определяется workflow authority.
#### Scenario: Published board boundaries
- **WHEN** доска запрошена с query из одного символа или pageSize=200
- **THEN** сохраняется опубликованный контракт без ограничения размером страницы поиска
#### Scenario: Obsolete own status
- **WHEN** статус своей задачи отсутствует в текущем workflow её типа
- **THEN** задача и её total остаются в unplaced, а не исчезают
#### Scenario: Empty cursor page
- **WHEN** курсор находится за последней задачей колонки
- **THEN** страница пуста, total отражает полный разрешённый фильтр, hasMore=false

### Requirement: Bounded enrichment
Система SHALL обогащать только разрешённые результаты без раскрытия прежнего профиля удалённого автора.
#### Scenario: Deleted author
- **WHEN** у выбранной задачи удалён автор
- **THEN** ответ не раскрывает прежние имя, email или аватар
