## ADDED Requirements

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
