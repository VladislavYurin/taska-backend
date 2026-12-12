## 1. Контракт и identity
- [x] 1.1 Зафиксировать поддерживаемые административные маршруты и session/catalog contract
- [x] 1.2 Реализовать primary current-role/MFA/session/target authority и аудит
## 2. Домены
- [x] 2.1 Подключить общий facts adapter к поддерживаемым project/issue/workflow/tenant операциям
- [x] 2.2 Сохранить квоты и integrity, разрешив актуальный административный read/write без membership
## 3. Проверки
- [x] 3.1 Проверить PostgreSQL, forged scope, revocation, MFA, read-only grant и ordinary ACL
- [x] 3.2 Пройти E2E, CI и нейроревью финального кода
