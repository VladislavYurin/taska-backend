# Единое имя продукта — TAS-615

Общая настройка `app.product-name`, переменная окружения `APP_PRODUCT_NAME`, задаёт
имя в принадлежащих бэкенду текстах. По умолчанию используется **Ladzu**.
Передавайте одно значение notification-service, auth-service, oauth-server и mcp-server.
Настройка применяется при запуске процесса; этот PR не изменяет общий стенд.

Порядок выбора: непустое `app.product-name`/`APP_PRODUCT_NAME`, затем прежние
`notification.brand.product-name`/`NOTIFICATION_BRAND_PRODUCT_NAME`, затем Ladzu.
Старый почтовый параметр сохраняется как alias для совместимости. При переходе
на общую настройку её значение имеет приоритет; отдельное имя для почты не требуется.
Управляющие символы, включая переносы строк и Unicode-разделители строк, отклоняются
без вывода значения в ошибку. Пробелы по краям имени удаляются.

Настройка используется в приветствиях classic, native-уведомлениях безопасности,
почтовых шаблонах, кнопке и системных сообщениях Telegram, отказе OAuth `SIGNUP_REQUIRED`,
страницах login/consent и ошибок 4xx/5xx OAuth AS, а также брендированных сообщениях/описаниях/промптах MCP.
Брендированные тексты и собственные ошибки, подсказки и Markdown MCP — на английском. Промпты MCP сохраняют прежние правила доверия,
чтения до записи, подтверждения пользователя и язык ответа агента.

HTML получает имя через экранируемые поля шаблона либо `textContent`.
OAuth AS отдаёт публичную JS-конфигурацию `/assets/product-name.js` с JSON-экранированием,
UTF-8 и `Cache-Control: no-store`; в ней есть только имя продукта.
Пользовательские названия, тела, имена компаний и ссылки не проходят общую замену строк.
Сохранённые данные массово не переписываются.

Имя сервера MCP `taska`, URI `taska://`, имена инструментов и ресурсов, JSON-ключи,
OAuth-коды, cookie, scopes, домены, ссылки и callback-адреса сохраняются.
Настройка не меняет ACL, токены, idempotency, доставочные квитанции и Message-ID.

Проверки: `ProductBrandAutoConfigurationTest`, `EmailProductNameTest`, `TelegramSenderTest`,
`NativeDeliveryIntegrationTest`, `OAuthProductBrandTest`, `ProductBrandScriptControllerTest`,
`OAuthProtocolIntegrationTest`, `ProductBrandMcpTest` и снимки каталога MCP.
Node-проверки `infra/tests/product-brand.test.js` входят в harness `infra.node`.
Локальные прогоны проверяют собственные данные, общее имя, безопасные повторы
и неизменяемые идентификаторы протоколов:

```sh
python3 -B scripts/harness/notification_delivery_e2e.py
python3 -B mcp-server/src/test/compose/run.py
```

Runner MCP требует Python 3.10+ и проверяет версию до подготовки окружения.
Выберите подходящий интерпретатор перед запуском. Cleanup остаётся доступен
с прежним интерпретатором для очистки уже созданного собственного контура.

Изолированный MCP-контур проверяет готовность capabilities и workflow чтением до
первой команды. Восемь локальных JVM используют heap 192 MiB, SerialGC и TieredStopAtLevel=1; для project/issue
RPC gateway фикстуры задано 12 секунд. Production-дедлайны не изменяются. Подготовка проекта может восстановиться после
503/504 с теми же телом и Idempotency-Key; проверяются один проект, одна операция,
один ProjectCreated и расход квоты 1/0. Команды SDK автоматически не повторяются.

Контур уведомлений до первой публикации проверяет capabilities и участников
собственного проекта защищённым чтением, затем читает текущий контакт через
разрешённый NOTIFICATION_CONTACT. Публикация события автоматически не повторяется.

Профиль памяти применяется только к двум собственным функциональным контурам:
notification-delivery и native-mcp. Лимиты общего Docker и production JVM не меняются.
