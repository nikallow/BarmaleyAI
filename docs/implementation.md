# Архитектура реализации

Приложение использует один процесс daemon и отдельный CLI. Предметные типы не зависят от транспорта, базы данных или контейнерной среды. Конкретные клиенты создаются в composition root.

## Структура репозитория

```text
.
├── compose.yaml
├── deploy/
│   ├── .env.example
│   ├── litellm/config.yaml
│   ├── postgres/init.sql
│   └── sandbox/
│       ├── Dockerfile
│       ├── fs_helper.py
│       └── shell_helper.py
├── migrations/20261206120000_baseline.sql
├── src/assistant/
│   ├── __main__.py
│   ├── bootstrap.py
│   ├── config.py
│   ├── log_context.py
│   ├── tracing.py
│   ├── domain/
│   ├── application/
│   ├── agent/
│   ├── tools/
│   ├── extensions/
│   ├── channels/
│   └── infrastructure/
│       ├── postgres/
│       ├── litellm/
│       ├── docker/
│       ├── telegram/
│       ├── telemetry/
│       └── local_lock.py
└── tests/
    ├── unit/
    ├── architecture/
    └── integration/
```

Compose находится в корне. Миграции принадлежат приложению, а не сервису развёртывания PostgreSQL. В `deploy/postgres/init.sql` находятся только создание баз, ролей и расширения. Изменения предметной модели не вносятся в init.sql.

Приложение использует собственное окружение `.env`. Compose получает `deploy/.env`. Upstream credentials и master key не попадают в процесс daemon или CLI. Секреты не помещаются в workspace.

## Зависимости Python

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/diagrams/system/python-dependencies.dark.svg">
  <img src="assets/diagrams/system/python-dependencies.light.svg" alt="Направления зависимостей Python">
</picture>

<details>
<summary>Текстовое представление схемы</summary>

```text
bootstrap → config, application, agent, tools, extensions, channels, infrastructure
domain → стандартная библиотека
application → domain, agent.ports
agent → domain, agent.ports
tools → domain, tools.ports, tools.catalog
extensions → domain, tools.catalog
channels → domain, application
infrastructure → domain, contracts from application, agent, tools, extensions
infrastructure.telegram → channels.telegram.models, channels.telegram.ports
```

</details>

Границы проверяются тестом `tests/architecture/test_imports.py`. Импорты внутри пакета допустимы. Внешние клиенты остаются в infrastructure. Конкретные реализации не импортируются из Agent Core, Application Service и Tool System. Для сквозной корреляции логов и трассировки прикладным пакетам, кроме `domain`, точечно разрешён импорт `assistant.log_context`, `assistant.tracing` и `opentelemetry.trace` API. Использование `opentelemetry.sdk` и `opentelemetry.exporter` ограничено `infrastructure/telemetry/`.

## Предметные типы

| Файл | Типы и назначение |
| --- | --- |
| `domain/identity.py` | Authorization, Scope, RequestKey, Grant, Channel |
| `domain/tasks.py` | Conversation, TaskView, Proposal, TurnJob, EffectJob, TurnResult, TaskOutcome, ApplicationEvent |
| `domain/messages.py` | TextMessage, AssistantMessage, ToolMessage, ToolCall, Transcript, ModelResponse, Usage |
| `domain/memory.py` | HistorySnapshot, HistoryItem, Summary, Embedding, MemoryRecord, MemoryHit, MessageRef |
| `domain/extensions.py` | Instruction, Skill, ExtensionState |
| `domain/tools.py` | ToolResult, OperationResult, EffectObservation, WorkspaceRequest, EffectIntent, ApprovedResult |
| `domain/reminders.py` | Reminder, ReminderDraft, проверка времени |
| `domain/delivery.py` | Delivery, SendResult |
| `domain/json.py` | Ограниченное представление JSON, разбор, сериализация и fingerprint |
| `domain/time.py` | Монотонный Deadline |
| `domain/errors.py` | Failure, AssistantError, ConflictError, UnavailableError, PersistenceError, ProtocolError, FatalExecutionError |

Идентификаторы задач имеют тип `int`, остальные идентификаторы сущностей используют `UUID`. `datetime` для хранения содержит timezone. `Deadline` не записывается в БД, он вычисляется при начале задачи из абсолютного дедлайна. `ExtensionState` принадлежит только одному Turn. `Proposal` хранит аргументы и предпросмотр в каноническом JSON, свойства возвращают новые объекты, поэтому работа с полученным словарём не меняет исходный snapshot.

## Классы и время жизни

| Класс | Ответственность и зависимости |
| --- | --- |
| `ApplicationService` | Прикладные операции владельца через ServiceStore. Не запускает агентный цикл |
| `MemoryService` | Явное сохранение памяти через MemoryStore и ModelGateway |
| `Worker` | Получает эксклюзивное владение очередью. Использует WorkerStore, TurnExecutor и EffectExecutor |
| `Scheduler` | Каждые 10 секунд передаёт наступившие напоминания через ReminderSchedule |
| `ReminderService` | Проверяет время, формирует предпросмотр и вызывает атомарные операции ReminderStore |
| `AgentLoop` | Последовательно вызывает ContextProvider, ModelGateway и Dispatcher |
| `ContextBuilder` | Создаёт TurnContext из снимка истории, инструкций и поиска памяти |
| `TurnContext` | Владеет снимком истории, активными расширениями и бюджетом compaction одного Turn |
| `ToolDispatcher` | Связывает определения инструментов, проверку политики, backend и журнал эффектов |
| `ToolDefinition` | Формирует модельную схему и валидирует те же аргументы |
| `LiteLLMGateway` | Один HTTP-клиент для model calls процесса, закрывается при остановке |
| `TelegramTransport` | Один HTTPX-клиент для `getMe`, `getUpdates`, `answerCallbackQuery` и отправки в разрешённый чат |
| `TelegramHandler` | Команды, отдельный ChannelSession, проверка Confirm. Использует ApplicationService и MemoryService |
| `TelegramPoller` | Один последовательный цикл на бота. Авторизация, ключ запроса, персистентный checkpoint и непосредственный ответ |
| `DeliverySender` | Независимый цикл получения и завершения исходящих доставок |
| `ChannelSession`, `CLI` | Активный диалог и интерактивный терминальный интерфейс владельца |
| `PostgresPool`, `PostgresStore` | Асинхронный пул, соединения с `DictRow` и транзакционная реализация всех store-контрактов |
| `DockerContainerRuntime`, `DockerWorkspaceBackend`, `DockerMCPRuntime` | Изолированный запуск одноразовых Docker-контейнеров для workspace, shell и MCP stdio |
| `UnavailableWorkspace`, `UnavailableExtensions` | Явно отключённые адаптеры. Не публикуют неработающие инструменты |
| `LogContext`, `JsonFormatter`, `configure_logging` | Корреляция на `ContextVar`, фильтрация сторонних логгеров и настройка JSON Lines в `stderr` с `trace_id` и `span_id` |
| `safe_span`, `TracingHandle`, `configure_tracing` | Безопасные границы spans без записи сырых исключений, `TracerProvider`, `BatchSpanProcessor` и ограниченный OTLP/HTTP shutdown |

Scope, Deadline, Transcript и результаты операций передаются как данные. Сетевые клиенты и пул создаются один раз на время жизни процесса. Изолированный MCP-контейнер и файловый контейнер не переиспользуются между операциями.

## Точные интерфейсы

Программные объявления являются источником точных сигнатур. Здесь указаны границы, к которым обращаются реализующие компоненты.

| Граница | Объявление |
| --- | --- |
| Прикладное хранение, Worker, очередь, память, Scheduler, outbox, Telegram checkpoint | `src/assistant/application/ports.py` |
| `UpdateSource`, `UpdateHandler`, `ReplyTransport` | `src/assistant/channels/telegram/ports.py` |
| ModelGateway, ContextStore, ContextProvider, ContextSession, Dispatcher | `src/assistant/agent/ports.py` |
| WorkspaceBackend, Extensions, ProposalStore, EffectJournal, ReminderBackend | `src/assistant/tools/ports.py` |
| ReminderStore | `src/assistant/application/reminders.py` |
| ContainerRuntime | `src/assistant/infrastructure/docker/runtime.py` |

`WorkspaceBackend.execute` принимает только доверенный Scope и нормализованный WorkspaceRequest. Для операции записи callback `observe` фиксирует известный EffectObservation до завершения очистки. В итоговом OperationResult эффект и cleanup представлены отдельно. Нельзя потерять полученный эффект при таймауте или очистке.

`TelegramTransport` выполняет один POST на вызов с абсолютным дедлайном. Ответ читается потоково в пределах 1 МиБ и разбирается как UTF-8 JSON. Клиент запрашивает `Accept-Encoding: identity` и отклоняет сжатый ответ до декодирования. Это ограничивает память независимо от размера распакованного HTTP-чанка. Логирование URL и сетевых подробностей HTTPX и HTTP Core подавляется в контексте вызова Bot API. Сетевые ошибки передаются фиксированными сообщениями без текста исходного исключения. Timeout или неясный результат `sendMessage` остаётся `uncertain`. Bootstrap использует один TelegramTransport для polling, непосредственных ответов и DeliverySender.
Входящий канал при отказе Bot API останавливается независимо. Ошибки прикладного хранения и программные сбои
передаются общему supervision. При выключении daemon дожидается остановки всех задач перед закрытием клиента.

`ToolResult.proposal_id` является внутренним доверенным полем, не частью произвольного вывода инструмента. AgentLoop возвращает TurnResult с transcript и идентификаторами Proposal. Runtime проверяет их принадлежность исходному Turn и сохраняет итог одной транзакцией.

`WorkerStore.finish` повторно проверяет отмену и журнал эффектов под блокировкой задачи. `ReminderStore` объединяет изменение напоминания и фиксацию исхода эффекта. `Outbox.finish_delivery` разрешает возврат в pending только при известном временном отказе и неизрасходованных попытках. `MemoryStore.reserve_remember` резервирует запрос до внешнего вызова. Существующая завершённая операция возвращает прежний результат, а повтор зарезервированной или неопределённой операции не вызывает модель повторно.

`UpdateHandler.handle` возвращает `TelegramReply` с текстом и кнопками после завершения прикладной операции.
`ReplyTransport` отправляет ответ и отвечает на авторизованный callback после `advance`. `ServiceStore.replay_submit`,
`ServiceStore.replay_conversation` и `MemoryStore.replay_remember` читают прежний результат по RequestKey.
Они используют сохранённые аргументы для проверки fingerprint и оставляют состояние операций прежним.

## Транзакционная модель

Физическая схема находится в `migrations/20261206120000_baseline.sql`. Критические параметризованные выражения вынесены в `src/assistant/infrastructure/postgres/queries.py`. Они используются только внутри описанных транзакционных границ. SQL CHECK проверяют допустимость отдельной строки, переходы и межстрочные инварианты проверяются транзакциями адаптера.

Подробности: [модель данных](data-model.md), [транзакции SQL](sql-transactions.md), [контракты](contracts.md).
