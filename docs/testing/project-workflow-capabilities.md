# Приёмка project/workflow capabilities

[TAS-493](https://jira.ozero.dev/browse/TAS-493) проверяется на собственном local
контуре из семи приложений с реальными auth/root/billing primaries,
PostgreSQL RLS и managed mTLS/JWS. Изменения общего стенда не требуются.

```sh
python3 scripts/harness/project_workflow_capabilities_e2e.py
python3 scripts/harness/project_workflow_capabilities_e2e.py --cleanup /absolute/owned/run/state.json
```

Runner использует стандартные signed run-state, блокировку активного прогона и
ownership-checked cleanup из harness. Подробности и ограничение последовательного
запуска Maven clean/E2E — в [руководстве](../agents/e2e.md).

## Проверяемое поведение

| Состояние / actor | Операции | Ожидание |
| --- | --- | --- |
| FREE, общие configuration flags включены | workflow и типы проекта | Изменения разрешены без дополнительного paywall |
| TENANT_ADMIN без project grant | чтение и разрешённые записи проекта | Эффективная project ADMIN-роль |
| Финансовый READ_ONLY | создание/изменение/архив/восстановление проекта, project membership, workflow и типы | 403 с `details.code=READ_ONLY`; доменные данные, receipts и квоты сохраняются |
| Та же identity в независимой B | изменение проекта B | Ограничение A не переносится в B |
| Configuration flags выключены | новая конфигурация workflow/типов, создание проекта при PROJECT_CREATION=false | 403 с `details.code=CAPABILITY_DISABLED` без эффекта |
| Configuration flags выключены | валидация перехода по существующему графу | Прежний граф остаётся применимым при остальных текущих правах |
| GLOBAL_ADMIN без подтверждённой MFA | запись | Одна строка роли не даёт административный bypass |
| Текущий GLOBAL_ADMIN с web MFA | configuration flag и PROJECT quota bypass | Успех, durable audit владельцев, реальный used увеличивается |
| Обычный разрешённый actor в READ_ONLY | безвозвратное удаление проекта и повтор | Очистка заканчивается; PROJECT usage освобождается один раз |
| Разрешённый архив | archive/restore | PROJECT usage сохраняется |

Прямые подписанные RPC `UpdateProject` и `UpdateWorkflow` проверяются через
[Java-probe](../../scripts/harness/ProjectWorkflowCapabilitiesProbe.java), минуя
REST guard. Probe берёт policy из действующего `RpcRoutePolicies` и использует
собственные mTLS/JWS credentials. При выключенных флагах прямой
`ValidateTransition` проверяет существующий граф.

После каждого финансового отказа сравниваются snapshots project/workflow
и issue таблиц, audit/command receipts, неизменяемого payload outbox, quota reservations,
effects и used/reserved counters. Mutable поля доставки outbox в это сравнение
не входят. Перед мутациями проверяется readiness чтений; timeout неизвестной
мутации не превращается в слепой повтор. Контракты и product deadlines не
ослабляются ради теста.

## Lifecycle и восстановление типов

[Дополнительные сценарии](../../scripts/harness/project_type_scenarios.py) входят
в тот же owned RUN:

- создание/replay сохраняют generation и workflow; удаление пустого типа,
  запрет последнего типа и точный `issueCount` проверяются через REST;
- перенос CUSTOM → TODO меняет issue один раз: version, history и `IssueUpdated`
  outbox согласованы, отказ без mapping сохраняет issue;
- повтор старого DELETE после воссоздания кода не удаляет новое поколение;
  устаревший/пропущенный required generation отклоняется;
- прямой поздний Reserve после CANCELLED отклоняется, поздний Apply возвращает
  тот же CANCELLED; пользовательский Recover не получает служебных полномочий;
- собственная CHECK-инъекция останавливает project commit после issue APPLIED;
  настоящий worker завершает тот же перенос при SUSPENDED membership исходного
  actor, без вторых history/outbox;
- аналогичный сбой после binding APPLIED не публикует registry до project commit,
  затем worker доводит создание вперёд;
- остановка **только собственного** workflow контейнера оставляет неизвестное
  создание; после старта worker закрывает его CANCELLED. Прямой поздний binding
  Apply не публикует тип и не создаёт pin;
- настоящий USER_PAT создаёт, редактирует и удаляет тип; после сбоя project commit
  его отзыв запрещает новый запрос, а worker завершает уже APPLIED binding с
  сохранёнными grant ID/generation. FREE-флаг выдачи PAT включается только в fixture.

Инъекции не редактируют signed run-state и не меняют общие данные. Возраст
собственного journal выставляется более 60 секунд, чтобы проверить реальную
выборку worker без минутного ожидания. После смены membership generation fixture
получает новую собственную web session; старое доказательство не превращается в
новую пользовательскую authority.

SQL acceptance дополнительно проверяет лимит 5000 живых source rows, откат всех
изменений при отказе history/outbox, tenant-bound proof/receipt и immutable closure
против позднего резервирования. Это не подмена сквозной проверки unit-тестами.

Cancel сначала возвращает существующий receipt, поэтому PENDING + APPLIED (включая
пустое удаление) сохраняет APPLIED. Fences намеренно действуют до terminal source:
раннее снятие допустило бы запись исходного типа до удаления registry. Worker сначала
переводит неизвестный source в CANCELLING, читает тот же APPLIED, завершает project commit
и повторяет cleanup. Без receipt техническая отмена PENDING запрещена; новый Apply от
технического actor также запрещён. Эти варианты проверяются в PostgreSQL acceptance.

## Границы

Это предметная приёмка capabilities, а не весь набор публичных E2E и не проверка
реальной оплаты, почты, Kafka delivery или deployment. Финансовое состояние
получается настоящим billing primary из собственной FREE/PAID subscription без
подмены ответа сервиса. Публичный HTTP-контракт сохраняется; внутренний RPC
дополняется доказательством исходных поколений и ограниченным восстановлением,
а состояние операций — новыми миграциями;
финансовый allowlist удаления отделён от запрещённого archive.

Отчёты и состояние фикстур хранятся вне Git в ignored `target/harness-e2e`.
В репозитории сохраняется только повторяемый сценарий. Наличие runner не
свидетельствует об успешном выполнении: перед передачей проверяются фактические
source head/tree, dirty, результаты сценариев и cleanup отчёта.
