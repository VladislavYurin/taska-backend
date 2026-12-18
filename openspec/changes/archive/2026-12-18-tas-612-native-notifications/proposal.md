## Why

В TAS-612 операции с задачами и участниками сохраняются, но native notification-service не получает события для обычных уведомлений.

## What Changes

Сохранять отдельные записи transactional outbox для назначения, смены статуса, нового комментария и добавления участника проекта. Доставлять их по существующему подписанному RPC. Для штатных сообщений использовать англоязычные тексты, описывающие действие.

## Capabilities

### Modified Capabilities

- `tenant-notification-inbox`: доставка событий из issue-service и project-service.

## Impact

Issue-service, project-service и notification-service. REST и protobuf сохраняют форматы. Общий стенд принимает изменения после обычной поставки, проверяем локальный изолированный контур.
