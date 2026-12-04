## Context
TenantProjectApi и ProjectCreation используют TenantDecisionFacts/CapabilityEvaluator, TenantWorkflowApi проверяет workflow/type actions. Удаление выделено в ProjectDeletions. Финансовое состояние выдаёт billing primary; флаги — platform configuration; actor проверяется auth primary, membership — root.

## Goals / Non-Goals
Закрыть критерии TAS-493 реальными первичными сервисами и прямыми подписанными RPC. Сохранить реактивные транзакции, ACL, CAS и receipts. Не подменять primary mock-ответами в E2E, не увеличивать deadlines ради теста, не добавлять отдельный тарифный запрет конфигурации FREE.

## Decisions
Готовить собственные A/B проекты с нативными FREE subscriptions, затем менять только собственную subscription на истёкший PAID для READ_ONLY. Сравнивать snapshots доменных таблиц и квот после каждого отказа. Проверять REST и прямые RPC; при выключенных configuration flags отдельно проверять использование существующего графа. Проверенный GLOBAL_ADMIN получает bypass только после primary MFA/role проверки; проверяются durable audit и реальный usage. Проверить project delete с replay в READ_ONLY и сохранение квоты при archive.

## Risks / Trade-offs
Изолированный семисервисный стек требует чтения readiness до мутаций и последовательных прогонов. Новая проверка может обнаружить ранее существовавший дефект; исправление ограничивается подтверждённым критерием этой задачи. Сетевые действия не переносятся внутрь SQL-транзакций. Изменения ещё не слиты и не развёрнуты.

## Уточнение после первого owned прогона
Native CreateProjectIssueTypeWithWorkflow возвращает transport UNAVAILABLE; TENANT-API.md назначает type mutation activation этой карточке. Legacy координаторы не используют tenant-aware repositories и держат сетевые вызовы в @Transactional, поэтому простое открытие транспорта недопустимо.

Metadata/reorder выполняются под project lock с текущим ISSUE_TYPE_CONFIGURE guard и operation gate, совместно с settings и аудитом. Creation хранит actor-bound intent и frozen type generation, получает durable binding receipt workflow, затем атомарно публикует registry type. Delete хранит source/target generations и mapping, pin целевого графа, получает однократный issue migration receipt, затем удаляет registry generation и закрывает pins. Сеть остаётся вне SQL-транзакций каждого владельца. Текущие tenant/actor/ACL проверяются и для прямого RPC/повтора; business flag pin допустим только для своей сохранённой операции. Ошибка/отзыв/конкурентная команда не открывают новую операцию; неизвестный remote outcome остаётся для reconciliation. Техническое завершение ограничивается сохранённым intent/receipt и не выдаёт новые пользовательские полномочия.

Используются имеющиеся tenant-scoped repositories, journals, composite FK/RLS и действующие typed RPC. Внутренний lifecycle дополняется только при нехватке существующего контракта; applied миграции не переписываются. Дополнительные проверки: own/foreign generations, concurrent/replayed create/delete, binding failure без visible registry entry, отказ type updates при активном operation gate, release pin и сохранение истории/состояния после отказа.

Создание удерживает project gate до подтверждённого освобождения workflow pin: удаление проекта не может опередить очистку удалённого владельца. Техническое завершение использует существующий purpose `provisioning`, отдельный scope `type:recover`, identity `project-service` и явные разрешённые RPC. Worklist компаний по умолчанию пуст, максимум 100 компаний; выбирается не более 20 операций старше 60 секунд, отметка попытки обеспечивает ротацию. Техническому контексту запрещён Apply, разрешены только чтение сохранённого журнала, Cancel и завершение той же операции.

Issue-owner сохраняет неизменяемые receipts переноса и отдельные fences поколений. Обычные изменения issue удерживают совместимую блокировку счётчика проекта, перенос — исключительную; создание уже удерживает этот счётчик при выделении номера. Проверка fence выполняется в той же транзакции перед записью. Отказ откатывает также номер, lifetime usage, idempotency claim, историю и outbox. Исходный журнал, история и события не содержат текста issue или токенов.
