# global-account-deletion Specification

## Purpose

Закрывать собственный глобальный аккаунт через подтверждённый web-запрос, сохраняя целостность всех компаний, одноразовость подтверждения и возможность безопасно повторить неоднозначный запрос.

## Requirements

### Requirement: Текущий собственный web actor и полные предварительные условия
Система SHALL принимать три account deletion операции только от собственного WEB_GLOBAL/WEB_TENANT actor. PAT/OAuth и payload чужого actor SHALL отклоняться. Prerequisites SHALL возвращать 200 также без членств: полные authoritative counts, bounded samples до 1000 ID и имён, hasMore, policyReady, channels и machine reason.

#### Scenario: Политика всех компаний
- **WHEN** аккаунт проверяет возможность удаления во всех своих компаниях
- **THEN** Ownership SHALL проверяться во всём registry, включая отсутствующее членство; OWNER_CANCELLED/DELETED не блокируют, остальные lifecycle включая AUTO_CLOSED/DELETING блокируют. После ownership SHALL проверяться последний ACTIVE TENANT_ADMIN с исключением закрытых offboarding. Чужие pause/block/dispute SHALL не препятствовать личной операции.

#### Scenario: Lifecycle и приоритет
- **WHEN** есть DELETING owned компания и последнее admin членство в другой компании
- **THEN** allowed=false с OWNER_MEMBERSHIP_PROTECTED; только после DELETED проверяется LAST_ADMIN

#### Scenario: Полная выборка и пустой аккаунт
- **WHEN** блокер расположен после первых 1000 компаний либо членств нет
- **THEN** count и allowed учитывают весь набор; пустой набор возвращает 200 с нулевыми counts

### Requirement: Отдельное подтверждение и destination version
Challenge SHALL иметь purpose DELETE_ACCOUNT, account/auth/contact versions, 8 цифр, TTL 10 минут, максимум 5 ошибок. Код SHALL храниться только в виде keyed proof и восстанавливаться для source-bound private send. Новый challenge SHALL отменять предыдущий; лимиты старта 5/min/IP и 10/hour/account SHALL проверяться до создания.

#### Scenario: Выбор канала и повторная проверка
- **WHEN** запрошен challenge или подтверждается удаление
- **THEN** Канал EMAIL SHALL требовать verified email; TELEGRAM SHALL требовать существующую глобальную привязку, с фиксацией её версии, без fallback. При старте и confirm SHALL повторяться prerequisites. Отказ SHALL сохранять компанию, доступ и чужие challenges.

#### Scenario: Неверный, просроченный и чужой код
- **WHEN** код неверен, допущена пятая ошибка, срок истёк либо challenge чужой/использован/другого purpose
- **THEN** соответственно 400 VALIDATION_FAILED field=code, 422 CONFIRMATION_EXPIRED или 404 RESOURCE_NOT_FOUND без удаления

#### Scenario: Контакт изменён
- **WHEN** email/contact version или Telegram binding изменились после старта
- **THEN** прежний код/назначение не разрешают удаление и не перенаправляются

#### Scenario: Повтор ошибки и новая попытка
- **WHEN** повторены неверный code с тем же key/body либо изменён code при прежнем ключе
- **THEN** точный повтор возвращает прежний failure без расхода попытки; изменённое тело даёт 409 IDEMPOTENCY_CONFLICT и требует нового ключа

### Requirement: Глобальный fence и последний администратор
Tenant-service SHALL владеть durable account_offboarding и общими user admission guards. Writers членства, создания компании и назначения владельца SHALL брать guards по стабильному UUID порядку до tenant lock. Admission close SHALL в одной транзакции заблокировать все текущие компании по стабильному порядку, повторно проверить ownership и surviving ACTIVE admins свежим READ COMMITTED чтением, затем сохранить fence.

#### Scenario: Назначение после закрытия admission
- **WHEN** аккаунту с закрытым admission пытаются назначить новое членство или полномочия
- **THEN** Новые membership/admin/owner назначения закрытому аккаунту SHALL отклоняться. Невыполненные integrity prerequisites SHALL не создавать fence.

#### Scenario: Два администратора одновременно удаляются
- **WHEN** два последних администратора параллельно подтверждают удаление либо один удаляется, а другой выходит
- **THEN** завершиться может только безопасная операция; минимум один администратор остаётся учитываемым

#### Scenario: Конкурентное назначение
- **WHEN** создание компании, promotion или ownership transfer конкурируют с admission close
- **THEN** изменения сериализуются guards: либо deletion видит новый блокер, либо назначение получает отказ

### Requirement: Одна операция и немедленное закрытие доступа
Auth SHALL атомарно потребить код и сохранить durable deletion intent. После tenant fence и повторной проверки SHALL атомарно сохранить необратимый tombstone, увеличить auth_version и отозвать web/tenant/refresh credentials. 202 SHALL возвращаться только после этого commit. При неоднозначном remote результате intent/fence SHALL сохраняться для retry, без автоматического timeout release.

#### Scenario: Известный отказ и необратимость tombstone
- **WHEN** prerequisites достоверно нарушены до tombstone либо обычный unblock пытается оживить уже закрытый аккаунт
- **THEN** При известном отказе до tombstone SHALL сохраняться failureCode и сниматься только fence этой операции. Tombstoned аккаунт SHALL не восстанавливаться обычным unblock/login/recovery.

#### Scenario: Потерян ответ и новый ключ
- **WHEN** клиент не получил ответ либо получил 408/5xx/504 и повторил исходный запрос с тем же или новым ключом
- **THEN** замороженный bearer/body proof возвращает ту же операцию, не выполняя новую мутацию; несовпадающий запрос не получает чужой receipt

#### Scenario: Сбой между сервисами
- **WHEN** процесс исчез после intent, fence либо tombstone
- **THEN** повтор продолжает ту же durable операцию без второго подтверждения и без открытия admission

### Requirement: Границы очистки и приватность
Операция SHALL явно различать access closure и физическую очистку. TAS-494/496/520 SHALL получать durable operation/offboarding state для последующего удаления; действующие company work data SHALL сохраняться. D253 active copies ≤30 дней и backups ≤35 дней от capture SHALL не изображаться уже выполненными. Logs, events и ошибки SHALL не содержать code, bearer, raw destination. Mutation deadline SHALL отображаться 504, с явной возможностью повторить неоднозначный запрос.

#### Scenario: Закрытие аккаунта
- **WHEN** deleteAccount возвращает 202
- **THEN** сессии уже не дают доступ, операция имеет неизменный ID, cleanup ещё различим, а данные компаний и финансовые архивы не стираются этой командой

### Requirement: Реальная готовность политики и канала
Публичная policyReady SHALL отражать кольцо account security keys, dispatch и конфигурацию доступной доставки. Отсутствие настройки SHALL давать 503 POLICY_NOT_CONFIGURED с outcome NOT_APPLIED до создания challenge или intent. TELEGRAM SHALL не требовать maskedDestination; локализованный placeholder SHALL отсутствовать.

#### Scenario: Нет настройки
- **WHEN** ключи, dispatch либо выбранный транспорт не настроены и удаления ещё не принято
- **THEN** prerequisites имеет policyReady=false при отсутствии любого готового канала; команда даёт POLICY_NOT_CONFIGURED/NOT_APPLIED без SQL эффектов

#### Scenario: Telegram без handle
- **WHEN** собственная текущая Telegram привязка доступна
- **THEN** channels и challenge не содержат maskedDestination, а binding version остаётся обязательной внутренней проверкой

### Requirement: Явный исход временного отказа
Каждый 503 удаления SHALL включать details.outcome UNKNOWN или NOT_APPLIED. UNKNOWN SHALL сохраняться при неопределённом результате записи или наличии intent. Ошибка настройки SHALL не выдавать NOT_APPLIED для ранее принятой операции. Настройка транспорта SHALL не обещать доступность внешнего провайдера.

#### Scenario: Remote timeout после intent
- **WHEN** tenant fence не отвечает после принятого intent
- **THEN** 503/504 имеет UNKNOWN, повтор исходного запроса продолжает ту же операцию, fence не освобождается по timeout

### Requirement: Различимый повтор принятого удаления
Команды закрытому admission SHALL возвращать 409 ACCOUNT_DELETING. В пределах proof TTL точный frozen bearer/body SHALL возвращать ту же операцию; изменённый код при том же bearer или проверенный текущий actor этой операции SHALL получать 409 ACCOUNT_DELETING. Чужой либо непроверяемый другой bearer SHALL получать 404 без сведений об операции.

#### Scenario: Правка кода после потерянного ответа
- **WHEN** владелец повторяет принятый challenge с прежним bearer и другим кодом
- **THEN** возвращается ACCOUNT_DELETING без второго intent и без расхода попытки; исходный code по-прежнему возвращает исходную операцию

#### Scenario: Чужой bearer
- **WHEN** другой субъект знает challenge принятой операции
- **THEN** он не получает операцию или факт её существования

### Requirement: Выполнимые resolutions для создания компании
Prerequisites SHALL давать пустые resolutions для PROVISIONING. CANCEL_CREATION SHALL предлагаться только для PAID AWAITING_PAYMENT/AUTO_CLOSED без принятого первого платежа. DELETING SHALL сохранять WAIT_FOR_DELETION.

#### Scenario: Создание ещё выполняется
- **WHEN** пользователь владеет PROVISIONING компанией
- **THEN** удаление аккаунта блокируется ownership, но недопустимая отмена создания не предлагается
