## Purpose

Изолировать сообщения и ordinary preferences компаний, проверять текущего получателя и отдельно хранить обязательные tenant/account уведомления и состояния каналов.

## ADDED Requirements

### Requirement: Inbox and preferences are tenant scoped
Система SHALL ограничивать inbox/list/read-one/read-all/unread count и ordinary opt-ins фактическими tenant и actor; текущие membership/project ACL SHALL проверяться до выдачи данных и подсчётов.

#### Scenario: Same account in two companies
- **WHEN** пользователь изменяет preferences или read-all в A
- **THEN** inbox/preferences B не меняются; чужой notification ID даёт NOT_FOUND без preview

#### Scenario: Recipient loses access
- **WHEN** membership удалено/приостановлено либо отозван project ACL
- **THEN** новые закрытые данные не создаются для получателя и существующие не раскрываются в list/count/read-one; чужой scope не используется как fallback

### Requirement: Producer bound idempotent admission
Система SHALL принимать события только из текущего авторизованного source scope и SHALL дедуплицировать по tenant/producer/event; тот же ключ с другим payload SHALL давать конфликт без частичного эффекта.

#### Scenario: Concurrent duplicate and another producer
- **WHEN** параллельно повторяется событие и тот же UUID используется другим разрешённым producer/tenant
- **THEN** повтор создаёт один набор эффектов, а независимые producer/tenant не подавляются; rollback не оставляет receipt без сообщений

### Requirement: Ordinary flags do not disable mandatory notices
Система SHALL независимо применять текущие INBOX/EMAIL/TELEGRAM и per-tenant opt-ins к новым ordinary admissions. Обязательный owner inbox SHALL создаваться один раз независимо от ordinary flags/preferences с отдельным pending email state.

#### Scenario: Mandatory notice with all ordinary channels off
- **WHEN** действительный billing source создаёт notice для текущего owner при выключенных ordinary каналах
- **THEN** один inbox и один email request сохраняются; последующий email failure не удаляет inbox и не считается delivered

#### Scenario: Owner changes or ordinary flag switches
- **WHEN** прежний owner теряет полномочия либо ordinary flag off сменяется on
- **THEN** старому owner не выдаются новые финансовые данные; ранее skipped событие не превращается в ретроспективную рассылку

### Requirement: Account bindings and security remain global
Система SHALL хранить contact/Telegram binding и account security inbox/dedup отдельно от tenant ordinary preferences; изменение opt-in A SHALL NOT перепривязывать Telegram или изменять B.

#### Scenario: Global binding and per-company opt-in
- **WHEN** пользователь подтверждает глобальный Telegram и отдельно включает ordinary канал в A
- **THEN** binding один для аккаунта, B сохраняет своё opt-in; company inbox не содержит global security сообщений

#### Scenario: Forged email or stale contact
- **WHEN** RPC payload содержит чужой email либо задержанный snapshot пытается откатить contact version
- **THEN** сохраняется актуальный contact от auth primary; чужой адрес не становится адресатом

### Requirement: Contracts and activation preserve boundaries
REST SHALL аддитивно поддерживать inAppEnabled/effective availability/tenantId; private ingress/contact RPC SHALL требовать точные managed identity/purpose/scope. Native storage SHALL требовать чистую БД и непривилегированную app-role/FORCE RLS.

#### Scenario: Missing authority or unsafe database
- **WHEN** primary/trust edge недоступен либо включён native профиль на непроверенной существующей БД/небезопасной роли
- **THEN** операция или startup закрываются без permissive provider, присвоения старым данным tenant или отправки сообщения
