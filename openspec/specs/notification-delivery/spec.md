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

### Requirement: Приватное подтверждение регистрации без компании

Система SHALL выдавать одинаковый HTTP 202 для разрешённых запросов регистрации независимо от статуса адреса и доставлять письмо через приватный канал аккаунта без tenant. В общих событиях, уведомлениях и журналах не должно быть токена.

#### Scenario: Регистрация и вход

- **WHEN** новый пользователь запрашивает регистрацию на native
- **THEN** письмо содержит ссылку, одно подтверждение активирует аккаунт и позволяет открыть веб-сессию и создать FREE

#### Scenario: Повтор и конкуренция

- **WHEN** разрешён повтор после паузы либо доставка повторяется после потери ответа
- **THEN** повтор доставки сохраняет идентификатор события, а новая регистрационная ссылка отзывает старую. Из двух параллельных активаций успешна только одна

#### Scenario: Смена контакта или отказ

- **WHEN** контакт изменён, аккаунт заблокирован, токен отозван, использован или истёк
- **THEN** старое назначение не раскрывает адрес и секрет. Отказ записи очереди откатывает выпуск токена

#### Scenario: Существующий аккаунт

- **WHEN** регистрацию запрашивают для ACTIVE или LOCKED
- **THEN** письмо предлагает вход без секрета активации. Статус и пароль сохраняются

#### Scenario: Незавершённое приглашение в компанию

- **GIVEN** приглашённый пользователь задал пароль, а активация после вступления в компанию ещё не выполнена
- **WHEN** пользователь запрашивает публичную регистрацию на тот же адрес, в том числе после истечения использованного разрешения
- **THEN** действуют обычный ответ и лимит повторов. Система не отправляет письмо, не меняет токены и пароль и сохраняет возможность закончить регистрацию по приглашению

#### Scenario: Обычное приглашение администратора

- **WHEN** приглашённый администратором пользователь без незавершённой регистрации в компании запрашивает повтор после паузы
- **THEN** пользователь получает обычную ссылку приглашения

#### Scenario: Блокировка при очистке очереди

- **WHEN** другая транзакция удерживает просроченное письмо
- **THEN** очистка пропускает его, продолжает удалять свободные просроченные письма и не задерживает выдачу действующих. После снятия блокировки очередной проход удаляет пропущенное письмо

### Requirement: Оформленные письма Taska

Каждая отправка SMTP SHALL содержать согласованные text/plain и text/html в стиле Taska. Действие, адрес и срок определяются исходным назначением. Тема, скрытый текст предпросмотра HTML и журнал не должны содержать секрет.

#### Scenario: Предпросмотр письма с кодом или одноразовой ссылкой
- **WHEN** клиент показывает начало text/plain или видимого текста HTML после свёртывания пробельных символов
- **THEN** первые 160 символов каждой части не содержат даже начала кода или одноразового адреса
- **AND** обе части письма указывают исходный срок действия в UTC с точностью до секунды

#### Scenario: Подтверждение кодом
- **WHEN** получатель подтверждает вход, контакт, действие владельца или удаление
- **THEN** обе части содержат тот же копируемый код и исходный срок UTC без переноса кода в ссылку

#### Scenario: Действие по ссылке
- **WHEN** отправляется приглашение, регистрация или восстановление
- **THEN** кнопка и резервная ссылка ведут на тот же проверенный адрес, что в тексте. Динамические имена экранированы

#### Scenario: Информационное письмо
- **WHEN** отправляется финансовое, обычное уведомление или сообщение безопасности
- **THEN** пользователь видит понятное описание. На старый адрес после смены почты не передаются код, ссылка или новый адрес

#### Scenario: Повтор и изоляция
- **WHEN** письмо повторяется после отказа SMTP либо одновременно отправляются разные коды
- **THEN** повтор сохраняет Message-ID, сообщения не смешивают назначения и секреты. Просроченное разрешение не допускает отправки

### Requirement: Настраиваемое имя продукта в письмах

Оба режима доставки SHALL брать одно имя продукта для тем, шапки, содержимого и подвала, независимо от имени рабочего пространства.

#### Scenario: Смена марки
- **WHEN** оператор задаёт новое имя и перезапускает notification-service
- **THEN** все письма используют его в HTML и тексте, включая название Admin. Названия компаний, задач, ссылки и коды неизменны

#### Scenario: Совместимость и безопасность
- **WHEN** настройка отсутствует или пустая
- **THEN** письмо сохраняет имя Taska. Разметка имени экранируется, перенос строки не может добавить заголовок
