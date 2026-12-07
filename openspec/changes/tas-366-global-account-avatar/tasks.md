## 1. Независимые границы
- [x] 1.1 Закрыть classic avatar mutations для PAT/OAuth, выровнять x-pat-scope и причины SESSION_REQUIRED.
- [x] 1.2 Добавить отдельные типизированные decimal size/MIME guards без изменения storage-lib attachment cap; проверить actual size и сохранность старого current.
- [x] 1.3 Реализовать account manifest/generation, pinned copy, atomic replace/delete, durable expiry/cleanup и recovery.
## 2. Policy и контракт чтения
- [x] 2.1 Получить решение TAS-550 и согласованно обновить flag-off confirm/recovery сценарии.
- [ ] 2.2 Подключить current AVATAR_UPLOAD/identity, avatarUpload capability в profile, unavailable fail-closed, выдачу downloadUrl после ACL с сохранением формата клиента и потребителей proto/OpenAPI.
## 3. Проверки и передача
- [ ] 3.1 Выполнить harness auth-service/api-gateway/grpc-common-lib/storage-lib и consumer CI, явные PostgreSQL IT, docs-check/workflow smoke/OpenSpec.
- [ ] 3.2 Создать отдельный PR, устранить подтверждённые замечания current-head CI/нейроревью.
- [ ] 3.3 Повторить owned avatar E2E после ревью (A/B/global, metadata, ACL, overwrite, concurrency, restart, cleanup, quota); синхронизировать specs/архив и передать Jira без merge.
