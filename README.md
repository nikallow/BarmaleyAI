# BarmaleyAI

Персональный ИИ-ассистент с собственным агентным циклом, общей очередью CLI и Telegram, долговременной памятью
и изолированным исполнением инструментов.

Документация находится в [docs/README.md](docs/README.md). [Архитектура реализации](docs/implementation.md) описывает
структуру Python и контракты. [SQL и транзакции](docs/sql-transactions.md) описывает физическую модель хранения.

## Окружение

Python 3.14.10 устанавливает uv 0.13.13. Mise устанавливает uv и dbmate.
Для полного окружения нужны Docker Engine, PostgreSQL с pgvector, LiteLLM и Jaeger.
Поддерживаются Linux и WSL2. PowerShell исполняется внутри Linux-контейнера.

```bash
mise install
mise run check
```

`mise run check` включает установку по lock-файлу. После изменения зависимостей выполните `mise run lock`.

## Инфраструктура

Скопируйте `.env.example` в `.env`, а `deploy/.env.example` в `deploy/.env`. Заполните реальные настройки.
Ключ приложения LiteLLM должен быть ограниченным virtual key. Upstream credentials задаются в `deploy/.env`.

```bash
mise run up
mise run migrate
mise run sandbox-build
mise run check-config
```

Для применения baseline нужна чистая база приложения. При наличии старой схемы используйте отдельную
development-базу с pgvector.

`mise run serve` запускает daemon. `mise run chat` открывает CLI-клиент.
Структурированные JSON Lines логи выводятся в `stderr`, поэтому диагностику можно фильтровать отдельно от CLI:

```bash
ASSISTANT_LOG_LEVEL=DEBUG mise run serve 2> >(jq .)
```

При заданной переменной `OTEL_EXPORTER_OTLP_ENDPOINT` (по умолчанию `http://127.0.0.1:4318`) приложение экспортирует трассировки по OTLP/HTTP protobuf на `/v1/traces` и добавляет `trace_id` и `span_id` в JSON-логи. После запуска сервисов (`mise run up`, `mise run check-config`, `mise run serve`) и выполнения запроса в отдельном терминале (`mise run chat`) трассировки сервиса `barmaley-ai` доступны в Jaeger UI по адресу `http://127.0.0.1:16686`. Пустое значение `OTEL_EXPORTER_OTLP_ENDPOINT` отключает экспорт.

Состояние интеграций описано в [архитектуре реализации](docs/implementation.md).

## Telegram

Создайте отдельного бота через [BotFather](https://t.me/BotFather) и укажите `TELEGRAM_BOT_TOKEN`,
`TELEGRAM_USER_ID` и `TELEGRAM_CHAT_ID` в локальном `.env`. Порядок проверки идентификаторов описан в
[конфигурации Telegram](docs/configuration.md#telegram). После запуска `mise run serve` откройте приватный чат
с ботом и отправьте `/start`.

Выберите диалог через `/new` или `/list` и `/use <id>`, затем отправьте обычное сообщение. Бот покажет Task ID
после регистрации, а результат придёт через outbox. Статус можно проверить через `/status <id>`.
Выбранный в Telegram диалог не зависит от CLI. После перезапуска выберите его заново.

Для действия нажмите **Review** в результате задачи или отправьте `/confirm <proposal_id>`. Проверьте все
аргументы и нажмите **Confirm** под предпросмотром. Длинные предложения подтверждаются через CLI.
Напоминания создаются и отменяются обычными запросами. Наступившие напоминания доставляются в Telegram
независимо от канала, в котором их создали. Полный список команд описан в [M01](docs/modules/01-channels.md).

## Проверки

```bash
mise run check
mise run audit
mise run test-integration
mise run test-docker
```

Для SQL-тестов задайте `TEST_DATABASE_URL` выделенной одноразовой базы `test_*` с установленным pgvector.
Для Docker-тестов нужны локальный daemon, собранный образ sandbox и локальный MCP-образ.
`mise run verify` последовательно запускает все четыре задачи.
