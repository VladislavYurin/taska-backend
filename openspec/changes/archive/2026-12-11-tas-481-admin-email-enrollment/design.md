## Context
Переиспользуем проверенную приватную доставку EmailChange, разделяя purpose и authority.
## Goals / Non-Goals
Подключение существующего GA и восстановление нового адреса. Роль не выдаётся; сессия не выдаётся при подтверждении.
## Decisions
Оператор taska-operator с ADMIN_EMAIL_RECOVERY, без tenant/actor; операторский reference обязателен в теле и аудите. Альтернатива — другой GA с актуальной WEB_GLOBAL ADMIN_EMAIL_MFA сессией. Код действует 10 минут, 5 попыток; новая выдача отзывает предыдущую. Receipt связывает инициатора, target, reason и тело. Неправильные попытки сохраняются. После подтверждения auth/contact version растут, все старые sessions/grants отзываются. Публичный REST/MCP отсутствует.
## Risks / Trade-offs
Оператор выполняет проверку личности вне программы; доступ выдаётся точными mTLS/JWS trust edges, отключён по умолчанию. Согласованная выкладка auth/notification/proto.
## Migration Plan
Аддитивная миграция; старые changesets не меняются. Нужен настроенный delivery worker и account-security keys.
## Open Questions
Нет.
