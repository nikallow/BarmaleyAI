# SQL и транзакционные контракты

Baseline создаёт одиннадцать таблиц в `assistant_db`. PostgreSQL 18 и pgvector обязательны. Схема принадлежит роли приложения. Для работы с LiteLLM используется отдельная БД и роль. Новая миграция не удаляет старую схему и завершится ошибкой при конфликте имён. Пересоздание development-базы выполняет владелец отдельно.

## Физические ключи

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/diagrams/data/physical-erd.dark.svg">
  <img src="assets/diagrams/data/physical-erd.light.svg" alt="Физические связи таблиц PostgreSQL">
</picture>

<details>
<summary>Текстовое представление схемы</summary>

| Откуда | Куда | Ограничение |
| --- | --- | --- |
| tasks | conversations | `(conversation_id, owner_id, workspace_id)` → `(id, owner_id, workspace_id)` |
| proposals | tasks | `(origin_task_id, conversation_id, owner_id, origin_kind)` → `(id, conversation_id, owner_id, kind)` с origin_kind = turn |
| tasks | proposals | `(proposal_id, conversation_id, owner_id)` → `(id, conversation_id, owner_id)` и уникальный proposal_id |
| history_items | tasks | `(conversation_id, task_id)` → `(conversation_id, id)` |
| summaries | history_items | `(conversation_id, through_seq, TRUE)` → `(conversation_id, seq, is_boundary)` |
| memories | history_items | `(source_conversation_id, source_seq, TRUE)` → `(conversation_id, seq, rememberable)` |
| effects | tasks | task_id → id |
| reminders | tasks | `(origin_task_id, conversation_id, owner_id, origin_kind)` с origin_kind = effect, origin_task_id уникален |
| deliveries | tasks | nullable task_id → id, уникален |
| deliveries | reminders | nullable reminder_id → id, уникален |

`incoming_requests` имеет составной PK `(owner_id, channel, request_key)`. `telegram_checkpoint` имеет PK `bot_id`. Delivery имеет ровно один источник.

</details>

Все поля и точные CHECK определены в baseline SQL. Вычисляемые флаги `rememberable` и `is_boundary` позволяют проверять допустимость ссылки внешним ключом. Они не заменяют валидацию transcript. Конечность вектора проверяется pgvector и на Python-границе, размерность и ненулевая норма проверяются CHECK.

## T01. Приём изменяющего запроса

BEGIN, `RESERVE_REQUEST`, `LOCK_REQUEST`. При новом ключе выполняется прикладная операция, затем `FINISH_REQUEST` со статусом completed и её результатом. COMMIT. При существующем ключе сверяются operation и fingerprint. Идентичный завершённый запрос возвращает сохранённый результат. Конфликтующий повтор отклоняется. Fingerprint строится из нормализованных значимых аргументов, включая выбранный диалог, но не включает новый случайный ID или вновь вычисленный дедлайн.

Для `/remember` резерв фиксируется отдельной транзакцией до embedding. Повтор существующего reserved не начинает ещё один вызов. При известном отказе сохраняется результат ошибки, при неизвестном исходе запрос остаётся недоступным для автоматического повтора. Сохранение памяти и итог запроса фиксируются вместе. Успешный embedding без успешной транзакции не считается сохранённой памятью.

Для Telegram `READ_REQUEST` ищет результат по owner, channel и request key без резерва. Replay Turn сверяет
тип, источник, владельца и текст задачи, затем проверяет fingerprint с сохранённой авторизацией. Replay диалога
проверяет исходный title и workspace. Replay памяти проверяет владельца источника, seq, visibility и сохранённое
embedding space. Для reserved и uncertain сохранённого результата нет, поэтому новый вызов embedding не выполняется.
Ошибки чтения прерывают обработку update. Последующая запись нового запроса применяет прежнюю проверку под блокировкой.

## T02. Claim и просроченные задачи

На выделенном соединении удерживается session-level advisory lock. Новый daemon сначала получает локальный lock. Claim использует `LOCK_NEXT_TASK`, а затем `CLAIM` с одним временем, вычисленным после получения блокировки строки. Если время ожидания истекло, используется `EXPIRE_TASK`, записывается событие и при необходимости outbox. Рабочий дедлайн устанавливается только для running. После COMMIT начинается внешнее исполнение. Никакая внешняя операция не находится внутри SQL-транзакции.

`EXPIRE_QUEUED` возвращает `id`, `conversation_id`, `owner_id` и `source` всех просроченных записей в ограниченной транзакции и блокирует их в порядке ID. Для каждой сохраняются ошибка, событие истории и Telegram-доставка. Тот же механизм вызывается из `WorkerQueue.expire_queued` при заблокированном Worker без перевода задач в `running`.

## T03. Завершение задачи

`LOCK_TASK` с проверкой owner, conversation, workspace и доверенного состояния. После гарантированного прекращения исполнителя `FINALIZE_PENDING_EFFECTS` переводит незавершённые `pending` эффекты задачи в `uncertain`. `UNRESOLVED_EFFECTS` определяет приоритет uncertain, затем проверяется cancel_requested. Для успешно завершённого Turn проверяются полный transcript, исходный пользовательский текст и все Proposal ID. С помощью `APPEND_HISTORY` резервируется непрерывный диапазон seq, вставляются сообщения. Для остальных итогов `KNOWN_EFFECTS` читает известные эффекты из таблицы `effects` и формирует по одному каноническому `effect_result` на каждый эффект вместе со служебным событием итога. `FINISH_TASK` изменяет только running-задачу. В той же транзакции создаётся Telegram-доставка с краткими описаниями известных эффектов при неуспешном итоге, если source = telegram.

Если статус уже терминален, повтор сравнивается с сохранённым итогом и не добавляет записи. При отличающихся данных возвращается конфликт. Строка задачи блокируется до изменения истории. Транзакция не содержит вызов LLM или отправку сообщения.

## T04. Подтверждение

В одной транзакции резервируется входящий запрос. `LOCK_PROPOSAL_ORIGIN` блокирует Proposal и исходный Turn. Проверяется status completed, expires_at по времени БД, версии, grants, принадлежность владельцу. Если Effect task уже существует, возвращается её ID. Иначе вставляется Effect task с тем же conversation_id и owner_id, сохраняются подтверждение и результат входящего запроса. UNIQUE proposal_id исключает второй запуск.

Срок Proposal не проверяется повторно после принятого подтверждения, действуют сроки очереди и исполнения Effect task. Перед исполнением проверяются актуальные полномочия и состояние ресурса.

## T05. Журнал файлового эффекта

Перед `RECORD_INTENT` блокируется running-задача и проверяются Scope и отмена. Если intent уже существует, обработчик не запускается. После COMMIT операция выполняется в контейнере. Backend передаёт известный результат через observer сразу после его установления. `RECORD_OUTCOME` записывает результат только для pending intent. Идентичный повтор записи допустим, другой результат конфликтует.

Если Docker-контейнер не удалён, информация о фактически совершённом эффекте не уничтожается. При неопределённом исходе агентный цикл прекращается. Отсутствие результата после аварии обозначается как uncertain. Успешная запись результата не разрешает повторное исполнение.

## T06. Напоминания и Scheduler

Создание и отмена блокируют исходную Effect task, проверяют Scope и Proposal. Intent, изменение Reminder и запись исхода происходят в одной транзакции. Создание повторно проверяет scheduled_at > clock_timestamp(). Отмена через `CANCEL_REMINDER` действует только на scheduled, повтор отменённого возвращает уже известный результат. Другие состояния не изменяются.

Scheduler использует `DUE_REMINDERS`, ограничивает размер группы, вставляет deliveries и выполняет `ENQUEUE_REMINDER` до COMMIT. Уникальный reminder_id в deliveries не позволяет создать дубликат. Отмена и Scheduler блокируют одну строку, поэтому результат определяется порядком фиксации.

Доставка напоминания содержит его ID, сохранённое запланированное время в исходной timezone и полное сообщение.

## T07. Outbox

`CLAIM_DELIVERY` атомарно устанавливает sending и увеличивает attempt_count. После COMMIT вызывается Telegram. `FINISH_DELIVERY` сверяет ID, sending и номер попытки. Известный успех сохраняет external_message_id. Известный временный отказ допускает pending с новым next_attempt_at, если attempt_count < 3. Иначе сохраняется failed. Потеря результата сохраняется как uncertain.

Payload терминального Turn включает доверенные кнопки Review. Для каждого терминального результата формат
сохраняет Task ID, состояние и команду `/status` при сокращении текста. Предпросмотры с Confirm отправляются
непосредственным ответом после checkpoint. Полный текст остаётся в исходном Task и history_items. Получатель должен соответствовать действующей конфигурации.

## T08. Согласованный снимок и compaction

История и summary читаются в read-only REPEATABLE READ. После обращения к LLM транзакция сохранения блокирует conversation через `LOCK_SUMMARY_SNAPSHOT`, сверяет last_seq и ожидаемый through_seq. Отсутствующий summary допустим только при expected_summary_seq = 0. `SAVE_SUMMARY` записывает новую границу с проверкой прежнего значения. Обновление не удаляет history_items.

Для embeddings `SEARCH_MEMORIES` использует совместимые space и dimension, фильтрует доступность и сравнивает косинусное расстояние. Сохранение дубликата возвращает существующую запись через UNIQUE по источнику, области и пространству.

## T09. Recovery и Telegram checkpoint

После локальной блокировки и advisory lock проверяются остаточные контейнеры. Прерванные задачи блокируются по ID. `RECOVER_PENDING_EFFECTS` переводит незавершённые intents в uncertain. Для каждой running-задачи итог устанавливается по известным и неизвестным эффектам и cancel_requested. Событие и outbox фиксируются вместе. `RECOVER_DELIVERIES` запрещает повтор sending. `RECOVER_REQUESTS` принимает ключ конкретного зарезервированного запроса и применяется только после исключения активного процесса, который владеет этим запросом. CLI может выполнять `/remember` отдельно, поэтому массовое восстановление reserved требует согласования локального владения запросом.

Checkpoint изолирован по `bot_id` и создаётся идемпотентно после `getMe`. Чтение возвращает generation, next_offset, last_update_at и текущее время PostgreSQL. HTTP и обработчик работают между транзакциями checkpoint.

`advance` сверяет generation и монотонно переводит next_offset на `update_id + 1`. При новом offset poller передаёт время PostgreSQL, полученное до загрузки пачки, как консервативную отметку последнего update. При идентичном offset сохраняются обе временные отметки. `reset_offset` сверяет generation, атомарно заменяет её и очищает next_offset и last_update_at. Запоздалые advance и reset старой generation отклоняются. После ошибки с неизвестным исходом poller перечитывает запись и возобновляет работу с позиции PostgreSQL. Прикладная дедупликация использует ключ `bot_id:generation:update_id` в существующей `incoming_requests`.

## Блокировки и проверка

Транзакции, которые меняют историю, сначала блокируют Task, затем Conversation. Подтверждение блокирует исходный Task и Proposal до изменения истории. Операции Scheduler не берут блокировку Task. Точные SQL-запросы адаптера должны сохранять этот порядок. При потере session-level advisory lock Worker прекращает исполнение и не начинает новую задачу.

`tests/integration/test_baseline.py` проверяет baseline DDL в откатываемой временной схеме и сквозные транзакции T01–T09 адаптера `PostgresStore` в выделенной базе `test_*`. Полная конкурентность и отказоустойчивость recovery дополняются по критериям [приёмки](acceptance.md).

`tests/integration/test_telegram_checkpoint.py` проверяет повторное открытие соединений, изоляцию и смену generation. `tests/integration/test_telegram_integration.py` воспроизводит успешную регистрацию
Turn и отказ до checkpoint через production handler. После пересоздания handler тот же RequestKey возвращает прежний
Task ID. Подготовленный ответ отправляется только после сохранения offset.
