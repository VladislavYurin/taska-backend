# Design

## Context

В ProfileServiceImpl текущие upload/confirm опираются на user existence, owner prefix и storage metadata; target owned manifest/durable cleanup реализует отдельная TAS-366. Поэтому изменение касается принятого контракта, а не утверждений о готовом runtime. Auth-service владеет активным avatar generation и pending intent; storage хранит временные байты. Avatar остаётся ресурсом глобального аккаунта и не расходует tenant storage quota.

## Goals / Non-Goals

**Goals:** согласовать AVATAR_UPLOAD для upload-url и confirm, сохранность активного аватара, retry/TTL/re-enable и будущую E2E-приёмку.

**Non-Goals:** реализация TAS-366, миграции, новый REST/proto, изменение attachment finish policy, административных исключений или общего стенда.

## Decisions

Выбран владельцем вариант B. Для обычного разрешённого web actor оба запроса повторно проверяют текущий флаг; сохранённое ранее admission не разрешает confirm при off. Ответ — 403 CAPABILITY_DISABLED с указанием AVATAR_UPLOAD, без замены active generation, изменения profile version или создания нового publish/cleanup активного аватара.

Отказ по off не отменяет pending intent немедленно и не продлевает его исходный TTL. Это следует из выбранного cleanup по TTL: уже выданный PUT может физически завершиться, но временный объект не становится аватаром. После on неистёкший intent допускает обычный confirm с повторной проверкой identity/ownership, актуальной policy, содержимого и версии. После TTL нужен новый upload intent; включение флага не воскрешает истёкший или очищенный объект.

Идемпотентность не обходит policy: пока off, повтор confirm получает тот же отказ. Если confirm завершился до off, отказ повтору не откатывает уже опубликованный аватар. Существующее исключение GLOBAL_ADMIN из TAS-366 требует проверенного административного канала; TENANT_ADMIN и строка глобальной роли сами по себе не дают override.

Будущая реализация сохраняет WebFlux, DB owner и атомарную публикацию avatar generation; сетевые storage effects не помещаются внутрь DB transaction. Компенсация/TTL cleanup действует только на pending generation, с durable retry, и не удаляет действующий аватар. Конкретный manifest и version/lease fencing остаются в TAS-366.

## Risks / Trade-offs

- Уже выданный presigned PUT нельзя считать отозванным выключением флага: запрет относится к API admission/publication; временные байты обслуживает TTL cleanup.
- Документация задаёт target behaviour; отсутствие runtime/E2E в этом docs-only PR явно отражается в Jira и сценариях TAS-366.
- Старый текст объединяет attachment и avatar. Разделение сохраняет право завершить принятый attachment intent и запрещает переносить его на avatar.
