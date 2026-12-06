# Архитектура

BarmaleyAI состоит из локального CLI и daemon, который принимает Telegram updates, исполняет задачи, обрабатывает расписание и отправляет уведомления. Оба интерфейса используют одну прикладную модель и PostgreSQL. Отдельный HTTP-сервис для CLI не требуется.

## Контекст системы

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/diagrams/system/context.dark.svg">
  <img src="assets/diagrams/system/context.light.svg" alt="Контекст системы">
</picture>

<details>
<summary>Текстовое представление схемы</summary>

Владелец использует CLI и Telegram. Приложение хранит данные в PostgreSQL, обращается к моделям через LiteLLM, запускает контейнеры через Docker и экспортирует traces в Jaeger.

</details>

Владелец взаимодействует с ассистентом через CLI и личный Telegram-чат. Все обращения к моделям проходят через LiteLLM. Операции с файлами, shell и MCP выполняются в контейнерах. PostgreSQL хранит состояние, Jaeger принимает трассировки.

## Функциональные модули

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/diagrams/system/overview.dark.svg">
  <img src="assets/diagrams/system/overview.light.svg" alt="Функциональная архитектура">
</picture>

<details>
<summary>Текстовое представление схемы</summary>

Основные вызовы: Channels → Runtime → Agent Core. Core → Context и Tool System. Context → Gateway и Extensions. Tool System → Extensions, Execution и Reminders. Runtime вызывает Tool System отдельно для Effect task. Persistence — общий слой хранения. Полная матрица взаимодействий приведена в тексте.

</details>

| Модуль | Ответственность |
| --- | --- |
| M01 Channels | Приём операций, выбор диалога, показ результатов и подтверждений, Telegram polling и доставка |
| M02 Application Runtime | Авторизация, очередь, жизненный цикл задач, отмена и восстановление |
| M03 Agent Core | Последовательность модельных вызовов и инструментов |
| M04 Model Gateway | HTTP-взаимодействие с LiteLLM |
| M05 Context & Memory | Сборка контекста, compaction и векторная память |
| M06 Tool System | Каталог, валидация, политика, Proposal и исполнение |
| M07 Execution Environment | Workspace, контейнеры, файлы, shell и запуск MCP |
| M08 Extensions | AGENTS.md, Skills и MCP-адаптер |
| M09 Reminders | Управление одноразовыми напоминаниями и расписание |
| M10 Persistence | SQL, транзакции, целостность и долговременное хранение |

Модули обозначают функциональные ответственности. Их количество не определяет количество Python-пакетов, классов или процессов.

## Взаимодействия

| Инициатор | Получатель | Операция |
| --- | --- | --- |
| M01 | M02 | Диалоги, приём запросов, статусы, отмена, подтверждение |
| M01 | M10 | Состояние polling и исходящая доставка |
| M02 | M03 | Исполнение Turn |
| M02 | M06 | Исполнение Effect task |
| M02 | M05 | Явное сохранение воспоминания |
| M02 | M10 | Очередь, завершение и восстановление |
| M03 | M04 | Chat completions |
| M03 | M05 | Контекст перед модельным вызовом |
| M03 | M06 | Схемы и вызовы инструментов |
| M05 | M04 | Token counter, compaction, embeddings |
| M05 | M08 | Применимые инструкции и каталог Skills |
| M05 | M10 | История, summary, память |
| M06 | M07 | Файловые операции и shell |
| M06 | M08 | Инструкции, активация Skills, MCP |
| M06 | M09 | Напоминания |
| M06 | M10 | Proposal и журнал эффектов |
| M08 | M07 | Чтение инструкций и запуск MCP |
| M09 | M10 | Расписание и outbox |

Backend инструмента не запускает Agent Core. Persistence не вызывает бизнес-логику. Направление функционального вызова не предписывает конкретное направление Python-импортов.

## Развёртывание

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/diagrams/system/deployment.dark.svg">
  <img src="assets/diagrams/system/deployment.light.svg" alt="Физическое развёртывание">
</picture>

<details>
<summary>Текстовое представление схемы</summary>

CLI и daemon работают на хосте. PostgreSQL, LiteLLM и Jaeger входят в Compose. Sandbox и MCP создаются на время операций.

</details>

CLI работает отдельным процессом. Один daemon владеет очередью и запускает Agent Worker, Telegram poller, Scheduler и Delivery sender. Контейнеры исполнения одноразовые. PostgreSQL, LiteLLM и Jaeger работают через Docker Compose.

В PostgreSQL используются отдельные базы `assistant_db` и `litellm_db` и отдельные роли. Приложение не обращается к внутренним таблицам LiteLLM. Redis, Celery, отдельный брокер и сервис расписаний не требуются.

## Сквозные сценарии

### Обычный запрос

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/diagrams/system/turn.dark.svg">
  <img src="assets/diagrams/system/turn.light.svg" alt="Сквозной запрос">
</picture>

<details>
<summary>Текстовое представление схемы</summary>

Постановка и исполнение разделены. Итог и история фиксируются атомарно.

</details>

Интерфейс авторизует владельца и принимает текст в выбранном диалоге. Runtime атомарно регистрирует задачу и идентификатор входящего запроса. Worker получает её из очереди, устанавливает дедлайн исполнения и запускает Agent Core. Контекст строится по актуальной истории в момент начала работы. После завершения Runtime фиксирует transcript, итог и необходимые доставки одной транзакцией. CLI получает результат через статус задачи, Telegram — через sender.

### Подтверждённое редактирование

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/diagrams/system/approved-effect.dark.svg">
  <img src="assets/diagrams/system/approved-effect.light.svg" alt="Подтверждённое действие">
</picture>

<details>
<summary>Текстовое представление схемы</summary>

После подтверждения агентный цикл не запускается повторно. Исполняется сохранённое действие.

</details>

Агент читает файл, получает его версию и предлагает конкретную замену. Tool System сохраняет проверенные аргументы и полный предпросмотр. До успешного завершения исходного Turn предложение недоступно для подтверждения. Подтверждение порождает единственную Effect task. Перед записью проверяются актуальные полномочия и версия файла. Исполнение не требует повторного решения LLM. Журнал фиксирует известный результат изменения отдельно от состояния контейнера.

### Контекст, навыки и MCP

Перед каждым модельным вызовом Context проверяет размер сообщений и схем инструментов. При необходимости старая история сжимается, но остаётся в БД. Активированные навыки и применимые инструкции учитываются до конца Turn. MCP-вызов идёт через общий dispatcher и одноразовую SDK-сессию внутри ограниченного контейнера. Недоступный MCP не заменяется локальной имитацией.

### Напоминание

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/diagrams/system/reminder.dark.svg">
  <img src="assets/diagrams/system/reminder.light.svg" alt="Доставка напоминания">
</picture>

Подтверждённая задача сохраняет напоминание и результат эффекта. Scheduler независимо от Agent Worker обнаруживает наступившее время и атомарно ставит уведомление в outbox. Telegram sender отправляет сообщение и фиксирует результат. Прерванную отправку с неизвестным результатом не повторяют.

## Время и владение исполнением

Все подоперации ограничены оставшимся временем задачи. Рабочие дедлайны контролируются монотонными часами, персистентные отметки хранятся как абсолютные моменты времени. Cleanup использует отдельный ограниченный резерв.

Локальная файловая блокировка не допускает запуска второго daemon на том же хосте. PostgreSQL advisory lock обеспечивает исключительное владение очередью. При потере владения текущая работа останавливается. Многомашинное развёртывание не поддерживается. Остаточные контейнеры блокируют Agent Worker до ручной очистки и проверки. Чтение статусов и безопасная доставка ранее созданных уведомлений могут продолжаться.

## Наблюдаемость

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/diagrams/system/trace.dark.svg">
  <img src="assets/diagrams/system/trace.light.svg" alt="Трассировка Turn">
</picture>

<details>
<summary>Текстовое представление схемы</summary>

Пример вложенности spans. Повторные context.prepare и gateway.chat создают новые spans в том же trace.

</details>

Приложение записывает структурированные логи в формате JSON Lines в `stderr`, оставляя `stdout` для пользовательского вывода CLI. Каждая строка содержит обязательные поля `timestamp` (UTC ISO 8601 с миллисекундами), `level`, `logger` и стабильное имя события `event` в `snake_case`. Дополнительные поля (`task_id`, `conversation_id`, `proposal_id`, `delivery_id`, `source`, `kind`, `status`, `error_code`, `operation`, `tool_name`, `model`, `duration_ms`, `input_tokens`, `output_tokens`, `token_count`, `attempt_count`, `recovered_count`, `enqueued_count`, `leftover_count`, `batch_limit`, `cleanup`, `effect_status`, `service`) включаются только при наличии проверенных значений.

```json
{"timestamp":"2026-12-06T17:30:12.418Z","level":"INFO","logger":"assistant.infrastructure.litellm.gateway","event":"model_request_finished","task_id":42,"conversation_id":"7f6a6c30-5a5c-4d7c-9b92-9f432b4f21c1","operation":"chat","model":"assistant-chat","status":"ok","duration_ms":412.7,"input_tokens":320,"output_tokens":64}
```

Контекст выполнения на `ContextVar` связывает логи одной задачи в `Worker` через `task_id` и `conversation_id` с автоматическим сбросом при завершении, исключении и отмене. Независимые фоновые циклы (`Scheduler`, `DeliverySender`, `TelegramPoller`) и внешние CLI-команды вне задачи не получают чужие или вымышленные идентификаторы. Поддерживаются стандартные уровни `DEBUG`, `INFO`, `WARNING`, `ERROR` и `CRITICAL` через `ASSISTANT_LOG_LEVEL`. Пустые итерации опроса очереди, outbox и расписания не логируются.

Секреты (ключи LiteLLM, токен бота, PostgreSQL DSN), HTTP-тела и заголовки, пользовательские сообщения, system prompts, ответы модели, содержимое `AGENTS.md`, `SKILL.md` и файлов, shell-скрипты, аргументы инструментов, тексты напоминаний, callback data и сырые исключения внешних библиотек не включаются в логи на всех уровнях, включая `DEBUG`.

LiteLLM учитывает токены, бюджет и расходы. Приложение различает фактический `usage` ответа модели (`input_tokens` и `output_tokens`) и предварительную оценку размера контекста из token counter (`token_count`), не подменяет отсутствующие показатели нулями и считает отсутствующую стоимость неизвестной, а не нулевой. Приложение не дублирует биллинг шлюза.

OpenTelemetry, экспорт трассировок по OTLP в Jaeger и проверка дашборда расходов LiteLLM запланированы на следующие этапы. Текущий формат записей допускает добавление `trace_id` и `span_id` без изменения существующих полей.
