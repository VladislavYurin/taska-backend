## ADDED Requirements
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
#### Scenario: Empty cursor page
- **WHEN** курсор находится за последней задачей колонки
- **THEN** страница пуста, total отражает полный разрешённый фильтр, hasMore=false
### Requirement: Bounded enrichment
Система SHALL обогащать только разрешённые результаты без раскрытия прежнего профиля удалённого автора.
#### Scenario: Deleted author
- **WHEN** у выбранной задачи удалён автор
- **THEN** ответ не раскрывает прежние имя, email или аватар
