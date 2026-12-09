## ADDED Requirements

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
