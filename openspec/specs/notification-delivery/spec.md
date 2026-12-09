# notification-delivery Specification

## Purpose

Безопасно доставлять tenant и account сообщения с сохранением назначения, независимыми результатами каналов, восстановлением lease и проверкой актуальных полномочий.

## Requirements

### Requirement: Durable work preserves tenant purpose and identity
Очередь SHALL сохранять tenant или явный global purpose, исходные eventId/producer и адресата. Claim/reclaim SHALL выдавать новый lease epoch; completion SHALL проверять текущие epoch/state и срок lease. Retry SHALL NOT создавать новое доменное событие или inbox.

#### Scenario: Crash and stale completion
- **WHEN** worker исчезает после claim, lease истекает и другой worker повторно забирает запись
- **THEN** старый completion не меняет результат, новый сохраняет исходные tenant/event/purpose; каналы завершаются независимо

### Requirement: Current authority fences every send
Перед business send система SHALL проверять current membership/lifecycle/project ACL либо current owner и текущий contact/binding version. Отозванное назначение SHALL подавляться без перенаправления на новый адрес. Недоступность authority SHALL давать retry без отправки.

#### Scenario: Removed member former owner and changed destination
- **WHEN** ожидающий получатель теряет доступ, owner меняется либо contact/Telegram version отличается
- **THEN** старое назначение не отправляется и не считается delivered; другой tenant/channel сохраняет своё состояние

### Requirement: Ordinary acceptance and channels remain independent
Система SHALL принимать ordinary send только при текущих flags/preferences. Конкретный accepted send SHALL сохраняться при выключении ordinary flag; принятый send SHALL по-прежнему проверять доступ и destination. Mandatory/account/private purposes SHALL иметь отдельную политику.

#### Scenario: Switch and mandatory retry
- **WHEN** flag выключается после acceptance либо mandatory email временно не доставлен
- **THEN** accepted retry сохраняет идентичность; новый ordinary send запрещён без backlog после on; mandatory inbox не дублируется и не удаляется

### Requirement: Private invitation and account delivery are source bound
Private queue SHALL принимать только зарегистрированный source identity, точный purpose и scope, opaque secret handle и expiry. Tenant invitation key SHALL включать tenant/invitation/event; recovery/security SHALL иметь отдельный global purpose. Перед каждой отправкой source SHALL подтвердить актуальное назначение и срок, возвращая секрет только по защищённому RPC.

#### Scenario: Same email two companies and expired invitation
- **WHEN** A и B приглашают один email, повторяется событие либо приглашение истекает между claim и send
- **THEN** A/B не подавляют друг друга, handles не смешиваются; expired/cancelled source не отправляется и stale completion не оживляет его

### Requirement: Unsafe replay and transport errors expose no secrets
Система SHALL отвергать malformed/unsigned broker/DLT без default tenant и SHALL повторять signed ingress с исходными eventId/tenant. Ошибки, логи и попытки SHALL содержать только безопасные коды без raw token, destination или SMTP body. Network send SHALL иметь ограниченный timeout, бюджет и backoff.

#### Scenario: Fake transport rejection and replay
- **WHEN** transport возвращает ошибку с секретом либо повторно приходит изменённый/повреждённый envelope
- **THEN** секрет отсутствует в журнале; retry не является delivered; изменённый payload не меняет исходный receipt

### Requirement: Смена email разделяет новый и прежний каналы
Auth SHALL доставлять код CHANGE_EMAIL только на зафиксированный pending email через защищённый private source с текущими версиями, purpose, revision и сроком. После confirm SHALL атомарно сохраняться source-bound уведомление EMAIL_CHANGE_SECURITY на зафиксированный прежний адрес без кода/ссылки/нового адреса.

#### Scenario: Два назначения
- **WHEN** start подтверждён корректным кодом
- **THEN** код доставляется только новому адресу, security notice только прежнему без секрета

### Requirement: Событие смены контакта не раскрывает адрес
Для подтверждённой смены email outbox и broker SHALL содержать opaque references и USER_EMAIL_CHANGED с contact version, без raw code/password/email. Событие SHALL инвалидировать старые queued адресные назначения без ожидания следующего чтения preferences. Отключение ordinary notifications SHALL не блокировать эти private purposes.
#### Scenario: Старое назначение и повтор события
- **WHEN** email подтверждён до dequeue старого ordinary/recovery сообщения либо private admission повторяется после потери ответа
- **THEN** устаревшие назначения подавляются, security notice остаётся на прежнем адресе и не содержит секрет; retry сохраняет event/identity и не создаёт дубликат

### Requirement: Подтверждение удаления выбирает один глобальный канал
DELETE_ACCOUNT SHALL доставляться только от auth-service через opaque source identity. EMAIL SHALL использовать зафиксированный verified contact; TELEGRAM SHALL использовать ранее привязанный глобальный destination с текущей binding version и bot. Перед отправкой SHALL проверяться source/current binding; смена или отвязка SHALL подавлять старое назначение без fallback. Ordinary preferences SHALL не блокировать private code. Telegram SHALL сохранять общую bot rate limit и bounded send deadline.

#### Scenario: Отвязка и обычный opt-out
- **WHEN** ordinary notifications выключены, но private code ожидает отправки, либо Telegram отвязан перед worker
- **THEN** opted-out private отправка допустима только на всё ещё актуальное назначение; отвязанная отменяется без email fallback и без утечки кода
