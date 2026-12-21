# Tasks

## 1. Local runner и сохранность

- [x] 1.1 Добавить owned seed, local-only dispatch и REST assertions E2E-24; проверить несколько точных страниц, offset за концом, общий счётчик, свой/чужой PATCH, точные 40/0 read-all и readAt через unit fixture.
- [x] 1.2 Добавить регрессии повреждённого JSON/schema/count/state и stage BLOCKED; выполнить harness.tests без Maven/Docker.
- [x] 1.3 Обновить карту E2E, описание частичного шага 4 и проверки; выполнить docs-check и strict OpenSpec validation.

## 2. Итоговая проверка

- [x] 2.1 Выполнить реальный local Docker E2E через CLI и проверить evidence/cleanup на окончательных файлах.
- [x] 2.2 Проверить итоговый diff и замечания review, повторить затронутые unit/docs и зафиксировать точные ограничения.

## Workflow follow-up

- После готовности синхронизировать specs и архивировать change по правилам проекта; проверить archived validation.
