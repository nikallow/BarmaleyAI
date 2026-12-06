# Модель данных

Предметная модель описывает сущности продукта и их жизненный цикл. Модель хранения определяет, какие из них остаются в PostgreSQL. Python-типы не обязаны повторять таблицы один к одному.

## Предметные сущности

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/diagrams/data/domain.dark.svg">
  <img src="assets/diagrams/data/domain.light.svg" alt="Предметная модель">
</picture>

<details>
<summary>Текстовое представление схемы</summary>

Owner имеет workspace, диалоги и сессии интерфейсов. Conversation содержит tasks, историю и summary. Memory ссылается на исходное сообщение. Task порождает предложения, эффекты и уведомления. Reminder также связан с доставкой. Это предметные связи, не ERD.

</details>

| Сущность | Владелец поведения | Время жизни |
| --- | --- | --- |
| Owner | Конфигурация | Постоянно |
| Workspace | Конфигурация и M07 | Между перезапусками |
| Channel session | M01 | До закрытия или перезапуска интерфейса |
| Incoming request | M01, M02 | Персистентно для изменяющих операций |
| Conversation | M02 | Персистентно |
| Task | M02 | Персистентно |
| Execution scope | M02 | Исполнение задачи |
| Turn state | M03 | Один Turn |
| Tool definition | M06 | Время работы приложения |
| Tool call | M03 | Текущий Turn |
| Tool result | M06 | Текущий Turn, при успехе в transcript |
| Transcript | M03 | При успехе сохраняется в истории |
| Application event | M02 | Персистентно |
| Summary | M05 | Персистентно |
| Memory | M05 | Персистентно |
| Proposal | M06 | Персистентно |
| Effect | M06 | Персистентно |
| Applicable instructions | M08 | Текущий Turn |
| Active skill | M08 | Текущий Turn |
| MCP session | M08, M07 | Один вызов |
| Reminder | M09 | Персистентно |
| Delivery | M01 | Персистентно |

Request — входящая операция пользователя. Task — персистентная единица асинхронного исполнения. Turn выполняет агентный запрос внутри Task. Proposal описывает ещё не исполненное действие, Effect — попытку изменить постоянное состояние. Delivery относится к отправке уведомления, а не к агентному циклу.

## Логическая схема хранения

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/diagrams/data/erd.dark.svg">
  <img src="assets/diagrams/data/erd.light.svg" alt="Логическая ER-диаграмма">
</picture>

<details>
<summary>Текстовое представление схемы</summary>

Связи показывают логическую кардинальность. Incoming requests и Telegram checkpoint не обязаны иметь FK на Task. Delivery относится ровно к одному источнику. Полная модель и поля приведены в тексте.

</details>

Один PostgreSQL instance содержит две базы. В `assistant_db` находятся одиннадцать таблиц приложения. `litellm_db` принадлежит LiteLLM и не является частью его предметной модели.

Ниже приведена логическая схема. Физические типы и ограничения находятся в `migrations/20261206120000_baseline.sql`. Составные поля авторизации раскладываются на отдельные колонки. Связи и транзакционные правила приведены в [SQL и транзакциях](sql-transactions.md).

### conversations

| Поле | Значение |
| --- | --- |
| id | UUID, PK |
| owner_id | Владелец |
| title | Название |
| workspace_id | Привязка workspace |
| last_seq | Последний номер истории |
| created_at | Момент создания |

Диалог принадлежит одному владельцу. `last_seq` обновляется атомарно вместе с добавлением истории. Активный выбор интерфейса не хранится.

### tasks

| Поле | Значение |
| --- | --- |
| id | BIGINT IDENTITY, PK |
| conversation_id | FK → conversations |
| source | `cli` / `telegram` |
| kind | `turn` / `effect` |
| text | Исходный текст Turn |
| proposal_id | FK → proposals, для Effect task |
| authorization | Снимок привязки и полномочий |
| status | Состояние задачи |
| cancel_requested | Признак отмены |
| queue_expires_at | Срок ожидания |
| execution_deadline_at | Дедлайн после claim |
| final_text | Итоговый ответ |
| error_code | Причина ошибки |
| created_at, started_at, finished_at | Временные отметки |

Turn содержит текст, Effect содержит Proposal ID. `proposal_id` уникален для задач исполнения. Дедлайн исполнения отсутствует до claim. `failed` без `started_at` допустим для просроченной queued-задачи. Терминальное состояние неизменяемо. Авторизация и связь с владельцем не могут противоречить исходному диалогу.

### history_items

| Поле | Значение |
| --- | --- |
| conversation_id | FK → conversations |
| seq | Номер записи внутри диалога |
| task_id | FK → tasks того же диалога |
| kind | `message` / `event` |
| data | Структурированное содержимое |
| created_at | Момент записи |

PK — `(conversation_id, seq)`. Transcript успешного Turn записывается непрерывной группой. События приложения не являются LLM-сообщениями. События одной Effect task могут находиться в разных частях истории.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/diagrams/data/history.dark.svg">
  <img src="assets/diagrams/data/history.light.svg" alt="История и события">
</picture>

<details>
<summary>Текстовое представление схемы</summary>

Task 10 и Task 13 образуют непрерывные transcripts. События Task 12 могут располагаться в разных частях истории. Summary не разрывает transcript.

</details>

### summaries

| Поле | Значение |
| --- | --- |
| conversation_id | PK, FK → conversations |
| through_seq | FK на существующую границу истории данного диалога |
| text | Сжатое представление |
| updated_at | Момент обновления |

На диалог приходится одна актуальная summary. Граница может только продвигаться и не разрывает transcript. Обновление проверяет актуальность исходного снимка. Исходная история не удаляется.

### memories

| Поле | Значение |
| --- | --- |
| id | UUID, PK |
| source_conversation_id, source_seq | FK на исходное сообщение |
| visibility | `conversation` / `owner` |
| content | Сохранённый текст |
| embedding_model | Идентификатор совместимого пространства |
| embedding_dim | Размерность |
| embedding | VECTOR |
| created_at | Момент сохранения |

Источник — сохранённое текстовое сообщение пользователя или окончательный ответ ассистента. Вектор конечен, ненулевой и совместим с размерностью. Уникальность по источнику, visibility и embedding space предотвращает дублирование. Владелец определяется по исходному диалогу. Поиск ограничен доступными записями и совместимым пространством.

### proposals

| Поле | Значение |
| --- | --- |
| id | UUID, PK |
| origin_task_id | FK → tasks |
| tool_name | Имя инструмента |
| arguments | Проверенные нормализованные аргументы |
| preview | Полный предпросмотр |
| authorization | Снимок полномочий и версий |
| created_at, expires_at | Время создания и срок подтверждения |

Исходная задача должна быть Turn. Доступность определяется её успешным завершением, сроком и отсутствием принятого подтверждения. Аргументы и предпросмотр неизменяемы. Один Proposal может породить максимум одну Effect task.

### effects

| Поле | Значение |
| --- | --- |
| id | UUID, PK |
| task_id | FK → tasks |
| invocation_key | Уникальный ключ операции внутри задачи |
| tool_name | Имя инструмента |
| status | `pending` / `succeeded` / `failed` / `uncertain` |
| result | Известный результат или причина неопределённости |
| created_at, finished_at | Моменты intent и фиксации результата |

`UNIQUE (task_id, invocation_key)`. Наличие intent не разрешает повторное исполнение. Известный результат сохраняется независимо от terminal status задачи и состояния очистки ресурсов.

### reminders

| Поле | Значение |
| --- | --- |
| id | UUID, PK |
| origin_task_id | FK → tasks, создавшая Effect task |
| message | Текст уведомления |
| scheduled_at | Абсолютный момент отправки |
| timezone | IANA timezone для отображения |
| status | `scheduled` / `enqueued` / `cancelled` |
| created_at | Момент создания |

Владелец и исходный диалог определяются через задачу. Передача на доставку атомарна. Итоговое состояние доставки вычисляется по связанной записи outbox, а не дублируется в расписании.

### deliveries

| Поле | Значение |
| --- | --- |
| id | UUID, PK |
| task_id | Nullable FK → tasks |
| reminder_id | Nullable FK → reminders |
| destination | Доверенный получатель Telegram |
| text | Полезная нагрузка сообщения |
| status | `pending` / `sending` / `sent` / `failed` / `uncertain` |
| attempt_count | Число попыток |
| next_attempt_at | Момент следующей допустимой попытки |
| external_message_id | ID сообщения Telegram при успехе |
| created_at, finished_at | Временные отметки |

Источник — ровно одна задача или напоминание. На одно событие создаётся одна логическая доставка. Полезная нагрузка при необходимости содержит доверенные данные inline-кнопок для Proposal. Полный текст результата и предпросмотр остаются в исходных сущностях. Успешная отправка хранит внешний ID. Неизвестный результат терминален, автоматический повтор запрещён.

### incoming_requests

| Поле | Значение |
| --- | --- |
| owner_id, channel, request_key | Составной уникальный ключ |
| operation | Тип операции |
| payload_fingerprint | Идентичность входных данных |
| result | Сохранённый результат |
| created_at | Момент регистрации |

Для операции с внешним embedding-вызовом дополнительно требуется различать зарезервированный и завершённый запрос. Ключ резервируется до вызова, память и итог операции фиксируются вместе. Повтор с другим fingerprint отклоняется. Устаревший незавершённый запрос не вызывает модель повторно автоматически.

### telegram_checkpoint

Хранит состояние подтверждённого префикса updates для настроенного бота и данные, необходимые для безопасного сброса устаревшего offset. Checkpoint не равен вечному максимальному `update_id`. Физическая запись содержит bot_id, generation, next_offset, last_update_at и updated_at. Продвижение checkpoint не может пропускать необработанный запрос.

## Основные связи

| Родитель | Потомок | Кардинальность |
| --- | --- | --- |
| Conversation | Task | 1 : 0..N |
| Conversation | History item | 1 : 0..N |
| Conversation | Summary | 1 : 0..1 |
| Task | History item | 1 : 0..N |
| History item | Memory | 1 : 0..N |
| Task (Turn) | Proposal | 1 : 0..N |
| Proposal | Task (Effect) | 1 : 0..1 |
| Task | Effect | 1 : 0..N |
| Task (Effect) | Reminder | 1 : 0..1 для создания |
| Task | Delivery | 1 : 0..1 |
| Reminder | Delivery | 1 : 0..1 |

Summary ссылается на границу history_items. Delivery имеет ровно один из двух источников. Incoming request связывается с результатом соответствующей операции по сохранённому представлению, не каждый запрос создаёт Task. Telegram checkpoint относится к poller, а не к разговору.

## Типы и индексы

Строки хранятся как TEXT, структурированные данные — JSONB. Время — TIMESTAMPTZ. Статусы задаются именованными CHECK. Внешние ключи и NOT NULL выражают обязательность связей. Некорректный Unicode, NUL и неподдерживаемые числовые значения отклоняются или обрабатываются на внешней границе согласно контракту. Точное файловое содержимое нельзя незаметно преобразовывать.

| Таблица | Индекс или ограничение | Назначение |
| --- | --- | --- |
| conversations | owner_id, created_at | Список диалогов |
| tasks | id WHERE status = 'queued' | FIFO |
| tasks | conversation_id, id | Задачи диалога |
| tasks | UNIQUE proposal_id | Однократное подтверждение |
| history_items | PK (conversation_id, seq) | Чтение истории |
| proposals | origin_task_id | Предложения Turn |
| effects | UNIQUE (task_id, invocation_key) | Журнал операций |
| memories | Источник, visibility, embedding space | Дедупликация и фильтрация кандидатов |
| reminders | scheduled_at WHERE status = 'scheduled' | Scheduler |
| deliveries | next_attempt_at WHERE status = 'pending' | Sender |
| incoming_requests | UNIQUE (owner_id, channel, request_key) | Дедупликация |

Поиск по pgvector точный. При небольшом числе воспоминаний HNSW и IVFFlat не требуются. Миграция разворачивает чистую baseline-схему, не удаляя существующие данные автоматически.

## Транзакционные границы

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/diagrams/data/transactions.dark.svg">
  <img src="assets/diagrams/data/transactions.light.svg" alt="Транзакционная граница">
</picture>

Внутри одной транзакции фиксируются связанные изменения PostgreSQL. Внешние вызовы выполняются вне неё. Подробные правила блокировок и восстановления описаны в [M10](modules/10-persistence.md).
