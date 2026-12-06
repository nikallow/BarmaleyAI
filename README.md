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

## Инфраструктура и развёртывание

Подробные параметры и ограничения описаны в [документации по конфигурации](docs/configuration.md).

1. Скопируйте `deploy/.env.example` в `deploy/.env` и задайте пароли PostgreSQL, `LITELLM_MASTER_KEY`,
   `LITELLM_SALT_KEY` и параметры chat upstream (`UPSTREAM_CHAT_BASE_URL`, `UPSTREAM_CHAT_MODEL`,
   `UPSTREAM_CHAT_API_KEY`).
2. При необходимости embeddings скопируйте `deploy/litellm/config.embeddings.example.yaml`, укажите путь в
   `LITELLM_CONFIG_PATH` и заполните `UPSTREAM_EMBEDDING_*` в `deploy/.env`. Без этого Proxy запускается в
   минимальной chat-only конфигурации.
3. Запустите PostgreSQL, LiteLLM Proxy и Jaeger:

```bash
mise run up
```

4. Создайте ограниченный virtual key в LiteLLM Dashboard (`http://127.0.0.1:4000/ui`) или через `POST /key/generate`
   с `LITELLM_MASTER_KEY`, ограничив список разрешённых моделей (`["assistant-chat"]`, при включённых embeddings —
   также `assistant-embedding`) и финансовый бюджет. Не передавайте `LITELLM_MASTER_KEY` в `.env` приложения.
5. Скопируйте `.env.example` в `.env`, укажите полученный virtual key в `LITELLM_API_KEY`, фактический размер окна
   модели в `ASSISTANT_CONTEXT_WINDOW` и выделенный абсолютный путь `ASSISTANT_WORKSPACE_PATH`.
6. Примените миграции, соберите sandbox и проверьте синтаксис конфигурации:

```bash
mise run migrate
mise run sandbox-build
mise run check-config
```

Для применения baseline нужна чистая база приложения. При наличии старой схемы используйте отдельную
development-базу с pgvector. Команда `mise run check-config` проверяет синтаксис настроек, а не доступность
PostgreSQL, LiteLLM, Telegram или Jaeger.

7. Запустите daemon и в отдельном терминале откройте CLI:

```bash
mise run serve
```

```bash
mise run chat
```

## Наблюдаемость

Наблюдаемость разделена на три независимых механизма:

| Система | Назначение |
| --- | --- |
| JSON logging (`stderr`) | События приложения, идентификаторы задач и безопасная диагностика |
| Jaeger (`http://127.0.0.1:16686`) | Связанные traces сервиса `barmaley-ai` и длительность операций |
| LiteLLM Dashboard (`http://127.0.0.1:4000/ui`) | Usage, разрешённые модели, расходы и финансовые бюджеты |

Структурированные JSON Lines логи выводятся в `stderr`, поэтому диагностику можно фильтровать отдельно от CLI:

```bash
ASSISTANT_LOG_LEVEL=DEBUG mise run serve 2> >(jq .)
```

После выполнения контрольного запроса в CLI найдите запись с нужным `task_id` в `stderr` (например, `task_started`
или `task_finished`), возьмите `trace_id` и откройте соответствующий trace в Jaeger UI (`http://127.0.0.1:16686`,
сервис `barmaley-ai`). Usage и расходы по virtual key и alias модели отображаются в LiteLLM Dashboard
(`http://127.0.0.1:4000/ui`).

При пустом значении `OTEL_EXPORTER_OTLP_ENDPOINT` экспорт трассировок отключён. Недоступность Jaeger не прерывает
работу Worker, Model Gateway, PostgreSQL, Telegram и Scheduler. Состояние интеграций описано в
[архитектуре реализации](docs/implementation.md).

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
