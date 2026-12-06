# Конфигурация

Настройки загружаются и валидируются при запуске. Каждый компонент получает только необходимые ему параметры. Модель не управляет конфигурацией. Секреты не коммитятся, не передаются в контейнеры и не включаются в диагностический вывод.

Настройки приложения перечислены в корневом `.env.example` и разбираются `src/assistant/config.py`. Compose использует `deploy/.env.example`. Эти два окружения разделяют секреты приложения и LiteLLM.

## Группы настроек

| Группа | Содержимое |
| --- | --- |
| Application | Owner ID, workspace ID, абсолютный путь workspace, IANA timezone |
| Runtime | Срок ожидания, рабочий дедлайн, интервал проверки отмены, shutdown |
| Authorization | Grants, policy version, workspace version |
| Gateway | LiteLLM Base URL, ограниченный virtual key, chat alias, embedding alias и space |
| Context | Context window, output limit, резерв, лимит summary и памяти |
| Execution | Docker images, локальный socket, shell-профиль, лимиты ресурсов |
| Telegram | Bot token, числовой User ID, private Chat ID |
| Persistence | Database URL приложения |
| Observability | Log level, OTLP endpoint |

Существующие `ASSISTANT_SHELL`, `ASSISTANT_WORKSPACE_PATH`, `LITELLM_BASE_URL` и `LITELLM_API_KEY` задают соответственно оболочку, выделенный каталог, endpoint Proxy и ключ приложения. Upstream-ключи и master key принадлежат LiteLLM, а не агенту. Виртуальный ключ имеет собственный ограниченный бюджет.

## Время и бюджеты

| Параметр | Default |
| --- | ---: |
| Ожидание в очереди | 600 с |
| Исполнение задачи | 300 с |
| Проверка отмены | 0,5 с |
| Завершение и освобождение ресурсов | 10 с |
| Один chat completion | 90 с |
| Embedding | 15 с |
| Sandbox или MCP | 15 с |
| Cleanup контейнера | 4 с |
| Основные модельные вызовы | 8 |
| Tool calls | 12 |
| Дополнительные суммаризации | 2 |
| Срок подтверждения Proposal | 600 с |
| Scheduler | 10 с |
| Попытки Telegram-доставки при известном отказе | 3 |

Рабочий дедлайн и ресурсные пределы контейнеров изменяются доверенной конфигурацией. Вложенная операция не продлевает оставшийся рабочий дедлайн. Cleanup использует отдельный резерв. Автоматические повторы модельных вызовов отключены в приложении и Proxy.

## Контекст и память

| Параметр | Значение |
| --- | --- |
| Chat alias | `assistant-chat` |
| Модель суммаризации | `assistant-chat` |
| Token counter | LiteLLM, после проверки совместимости и доступа |
| Порог compaction | 80% входного бюджета |
| Цель compaction | 60% входного бюджета |
| Область памяти | `conversation` |
| Число кандидатов | 5 |
| Поисковый embedding | Один раз при начале Turn |

Размер контекстного окна, лимит ответа, резерв и embedding space зависят от выбранного upstream. Их значения не определяются самой моделью и не задаются произвольно. Embedding API и token counter проверяются на фактической конфигурации. Неизвестная стоимость не трактуется как нулевая.

## Полномочия

| Grant | Назначение |
| --- | --- |
| `file.write` | Предлагать и исполнять одобренные замены |
| `shell.execute` | Исполнять read-only shell |
| `reminder.write` | Предлагать и исполнять одобренные изменения напоминаний |

По умолчанию grants отсутствуют. Чтение выделенного workspace не требует дополнительного разрешения. MCP ограничен доверенным профилем Everything и allowlist `echo`.

## Ресурсы контейнера

| Ресурс | Default |
| --- | ---: |
| CPU | 1 |
| RAM | 256 МиБ |
| Дополнительный swap | 0 |
| PIDs | 64 |
| tmpfs `/tmp` | 64 МиБ |
| `/dev/shm` | 16 МиБ |
| stdout и stderr суммарно | 256 КиБ |
| Размер shell-скрипта | 32 КиБ |
| Размер файла | 4 МиБ |
| Аргументы file_replace | 8 МиБ |
| Остальные аргументы | 64 КиБ |
| Вложенность JSON | 16 |

Shell выбирается при запуске: `bash` или `pwsh`. Образы предварительно подготавливаются оператором, затем runtime закрепляет их по immutable local ID. Изменение политики, workspace или оболочки должно отражаться в версии соответствующей привязки, чтобы старое подтверждение нельзя было исполнить в новой среде.

## Имена переменных

| Настройка | Переменные |
| --- | --- |
| Owner и workspace | `ASSISTANT_OWNER_ID`, `ASSISTANT_WORKSPACE_ID`, `ASSISTANT_WORKSPACE_PATH` |
| Время и локальное состояние | `ASSISTANT_TIMEZONE`, `ASSISTANT_EXECUTION_SECONDS`, `ASSISTANT_STATE_DIR` |
| Авторизация | `ASSISTANT_ALLOWED_GRANTS`, `ASSISTANT_POLICY_VERSION`, `ASSISTANT_WORKSPACE_VERSION` |
| База | `ASSISTANT_DATABASE_URL` |
| Model Gateway | `LITELLM_BASE_URL`, `LITELLM_API_KEY` |
| Контекст | `ASSISTANT_CONTEXT_WINDOW`, `ASSISTANT_MAX_OUTPUT`, `ASSISTANT_CONTEXT_RESERVE`, `ASSISTANT_SUMMARY_OUTPUT` |
| Embedding | `ASSISTANT_EMBEDDING_MODEL`, `ASSISTANT_EMBEDDING_SPACE` |
| Контейнеры | `ASSISTANT_SHELL`, `ASSISTANT_SANDBOX_IMAGE`, `ASSISTANT_MCP_IMAGE`, `ASSISTANT_CONTAINER_*` |
| Telegram | `TELEGRAM_BOT_TOKEN`, `TELEGRAM_USER_ID`, `TELEGRAM_CHAT_ID` |
| Наблюдаемость | `ASSISTANT_LOG_LEVEL`, `OTEL_EXPORTER_OTLP_ENDPOINT` |

`ASSISTANT_LOG_LEVEL` задаёт уровень структурированных JSON Lines логов в `stderr` (`DEBUG`, `INFO`, `WARNING`, `ERROR`, `CRITICAL`, по умолчанию `INFO`), не смешивая диагностику с пользовательским выводом CLI в `stdout`.

`OTEL_EXPORTER_OTLP_ENDPOINT` задаёт базовый URL OTLP/HTTP-получателя (например, `http://127.0.0.1:4318`, итоговый путь экспорта `/v1/traces`). Пустое значение отключает трассировку, не создавая экспортер и фоновые потоки. Настройка проверяется на схему `http` или `https`, корректные имя хоста и порт, отсутствие встроенных учётных данных, параметров запроса, фрагмента, пробельных символов и готового суффикса `/v1/traces`. При ошибке валидации `check-config` завершается ошибкой, а `serve` отключает трассировку с предупреждением `tracing_disabled`, не останавливая остальные сервисы. Явно переданные параметры экспортера, ресурса и семплера не переопределяются произвольными переменными `OTEL_SERVICE_NAME`, `OTEL_RESOURCE_ATTRIBUTES`, `OTEL_TRACES_SAMPLER`, `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` и `OTEL_EXPORTER_OTLP_TIMEOUT`. Встроенный `requests`-транспорт экспортера соблюдает TLS-верификацию, запрещает перенаправления и учитывает стандартные proxy-переменные окружения (`HTTP_PROXY`, `HTTPS_PROXY`, `NO_PROXY`).

Context window задаётся оператором по фактической модели. Embedding alias и space задаются вместе или оба остаются пустыми. Space должен однозначно определять совместимость векторов, включая размерность и ревизию модели. В отдельной конфигурации LiteLLM добавляется маршрут embeddings только после проверки API. Команда check-config проверяет синтаксис настроек, а не доступность внешних сервисов.

## Telegram

1. Создайте бота командой `/newbot` в [BotFather](https://t.me/BotFather). Сохраните токен в локальном `.env`
   с ограниченным доступом.
2. Откройте приватный чат с новым ботом и отправьте заранее выбранную уникальную тестовую фразу.
3. До запуска daemon прочитайте `getUpdates` через доверенный локальный HTTPS-клиент без `offset`.
   Передавайте токен клиенту через защищённый ввод. Отключите журналирование URL.
   Найдите отправленную вами фразу в `message.text`, проверьте `message.chat.type == "private"` и возьмите
   `message.from.id` и `message.chat.id`. Используйте числовые ID из этого update.
   [getUpdates](https://core.telegram.org/bots/api#getupdates)
4. Укажите токен в `TELEGRAM_BOT_TOKEN` и оба совпадающих положительных ID в `TELEGRAM_USER_ID` и
   `TELEGRAM_CHAT_ID`. Проверьте настройки через `mise run check-config`, затем запустите `mise run serve`.
   Для бота должен быть доступен long polling. При активном webhook или другом потребителе polling остановится.
   Настройки webhook и ожидающие updates приложение не очищает.

Пустые Telegram-параметры отключают polling, исходящую доставку и создание напоминаний.
При ошибке синтаксиса Telegram-параметров daemon запускает Worker и логирует `telegram_invalid_configuration`.
`check-config` отмечает такую конфигурацию ошибкой. Если Bot API отклоняет входящие запросы, daemon сохраняет работу
Worker, Scheduler и DeliverySender. Состояние отправки каждого сообщения проверяется независимо.
