## Context
Storage producer classic возвращает PresignedUploadResult.expiresIn; AttachmentMapper не заполняет существующий expires_in. Native producer уже заполняет поле. Gateway игнорирует его. REST владеет OpenAPI, DTO генерируются.

## Goals / Non-Goals
Передавать фактическое число секунд без собственной константы gateway. Не менять длительность ссылок, транзакции, ACL, размер загрузки или схему БД.

## Decisions
Восстановить classic mapping и добавить общий gateway mapping. expiresInSeconds — required int64. Проверить разные значения producer, REST сериализацию и реальные owned upload-url в обоих профилях. Описать classic 2097152 bytes и native тарифный лимит, native-only Idempotency-Key, presigned avatar URL, строку OAuth на пару приложения и компании.

## Risks / Trade-offs
Аддитивное поле ответа совместимо с существующими клиентами. Потребители с жёсткой схемой должны обновить DTO. Откат — возврат версии сервисов; данные не изменяются.
