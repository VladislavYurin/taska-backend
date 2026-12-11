# Почта GLOBAL_ADMIN: подключение и восстановление

Операторский backend adapter TAS-481 работает только с существующим активным GLOBAL_ADMIN.
Он не создаёт роль и не выдаёт сессию. После подтверждения адреса пользователь проходит
обычный вход с паролем/social и отдельным ADMIN_LOGIN кодом.

## Операторская процедура R03

1. Вне программы проверить личность и право восстановления, записать номер обращения.
   Поле reason — безопасный ASCII reference (3–512 символов), без адреса, OTP и персональных данных.
2. Использовать отдельные operator mTLS и JWS credentials из внешнего хранилища. Инициатор
   `taska-operator`, purpose `ADMIN_EMAIL_RECOVERY`, credential kind `SERVICE`,
   tenant отсутствует, scope строго `admin-email:recover`. Trust edges выдаются отдельно:
   `ru.taska.b2b.v1.AdminEmailEnrollmentService/Start` → `startAdminEmailEnrollment`,
   `.../Confirm` → `confirmAdminEmailEnrollment`, audience `auth-service`.
   Никакого wildcard или публичного REST/MCP маршрута для этих команд нет.
3. Подготовить приватный JSON-файл с правами 0600:
   `material` (внешний каталог с public/trust.json и taska-operator/{ca.crt,tls.crt,tls.key,active.signing.json}),
   `environment` (контур сертификата), `issuer: "taska-operator"`, `authPort`
   (локальный порт согласованного защищённого туннеля к auth-service), `mode: "start"`,
   `user` (UUID существующего GA), `email`, `reason`, `key` (UUID).
4. Запустить `java --class-path '/private/operator-libs/*' scripts/operations/AdminEmailOperator.java /private/start.json`.
   operator-libs содержит BOOT-INF/lib из auth-service.jar той же версии. Используется
   localhost endpoint с проверкой mTLS audience auth-service. Все ключи и файлы остаются вне Git.
   Вывод содержит challengeId, purpose, maskedDestination и expiresAt.
5. Получатель подтверждает владение новым адресом кодом из приватного письма. Оператор
   передаёт этот код в защищённый confirm-файл с `mode: "confirm"`, `user`, `challenge`,
   `code`, новым UUID `key` и теми же transport-настройками. Запустить тот же adapter.
   Не передавать OTP через аргументы shell, чат, Jira или логи.
6. При потере ответа повторить тот же файл и ключ. Новый JWS assertion создаётся автоматически.
   Результат подтверждения сохраняется 24 часа. Новый ключ не использует consumed proof повторно.
   Удалить приватные request-файлы по операторской политике после завершения.

Код имеет отдельный purpose ADMIN_EMAIL_ENROLLMENT, срок 10 минут и пять попыток.
Неверный код с тем же key не расходует попытку повторно. Новая выдача отзывает предыдущий
pending challenge; для новой выдачи нужен новый key. Повтор старого Start возвращает прежнюю
квитанцию и не оживляет старый код. Доставка использует account-security keys, outbox,
notification-service и повторную проверку актуальных account/contact/password versions.
Нужны настроенные приватные delivery edges из [MFA](ADMIN-EMAIL-MFA.md),
`taska.b2b.account-security.dispatch-enabled=true` и notification native delivery worker.
При смешанной версии notification-service новое назначение не поддерживается: выкладывать
auth и notification согласованно до использования процедуры.

Другой действующий GLOBAL_ADMIN может использовать тот же backend RPC через доверенный
WEB_GLOBAL context со scope account:write; сервер повторно проверяет текущую роль,
подтверждённую почту и активную ADMIN_EMAIL_MFA web session. Самостоятельная смена своего
адреса через этот вариант запрещена. Обычный пользователь, PAT/OAuth, tenant session и
неполная MFA не дают разрешения. Публичный gateway route для этого варианта не добавлен. Adapter поддерживает этот вариант с issuer api-gateway и token действующей MFA-сессии в приватном JSON; он получает primary binding и сужает scopes до account:write. mTLS/JWS ключи доверенного gateway остаются у оператора backend, не у пользователя. Нужен отдельный WEB_GLOBAL trust edge с purpose USER и scope account:write для обоих RPC.

Подтверждение атомарно увеличивает contact/auth version, подтверждает новый адрес,
отзывает web/tenant/refresh sessions, integration grants, recovery tokens и MFA challenges.
Обычный self-service email flow по-прежнему отказывает GLOBAL_ADMIN.
Аудит taska.admin_email_audit содержит target, challenge, initiator, reference и результат,
без адресов/кодов. Operator service identity указывает технического инициатора, а reference
связывает его с операторской записью конкретного сотрудника. Аудит переживает очистку
challenge; его отдельная retention policy здесь не вводится.

Проверки на собственной PostgreSQL и SMTP-фикстуре:

```sh
python3 scripts/harness/admin_email_enrollment_e2e.py
```
