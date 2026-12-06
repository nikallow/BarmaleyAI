# Межмодульные контракты

Контракты описывают смысл данных и обязательные свойства границ системы. Сигнатуры Python объявлены в исходном коде и перечислены в [архитектуре реализации](implementation.md).

## Execution Scope

| Поле | Значение |
| --- | --- |
| owner_id | Доверенная идентичность владельца |
| conversation_id | Диалог текущей задачи |
| task_id | Исполняемая задача |
| workspace_id | Доверенная привязка рабочей области |
| grants | Допустимые возможности |
| policy_version | Версия политики |
| workspace_version | Версия привязки workspace |

Scope неизменяем в течение исполнения. Дедлайн передаётся отдельно. Shell-профиль, путь на хосте, получатель Telegram и credentials определяются конфигурацией. Модель не может их подменять через tool calling.

## Взаимодействия

| Операция | Вход | Выход |
| --- | --- | --- |
| Submit | Owner, Conversation ID, channel, request key, text | Task reference |
| Replay зарегистрированной операции Telegram | RequestKey, исходный текст Turn, заголовок диалога или seq и visibility памяти | Сохранённый идентификатор, диалог или запись памяти. Для незарегистрированного запроса возвращается отсутствие результата |
| Confirm | Owner, Proposal ID, channel, request key | Effect task reference |
| Execute Turn | Scope, text, deadline | Transcript и ссылки на предложения либо ошибка |
| Execute Effect | Scope, сохранённое действие, deadline | Результат с известным исходом эффекта |
| Prepare Context | Scope, состояние Turn, tools, бюджет | Messages и оценка токенов |
| Chat Completion | Messages, tools, alias, max output, deadline | Model response и usage |
| Embedding | Текст, embedding space, deadline | Вектор и идентичность пространства |
| Token Count | Messages, tools, alias, deadline | Оценка входных токенов |
| Invoke Tool | Scope, call ID, имя, JSON-аргументы, deadline | Tool result и внутренние сведения исполнения |
| Execute Operation | Проверенная операция, доверенный профиль, deadline | Operation outcome, effect outcome, cleanup outcome |
| Discover Extensions | Workspace или MCP profile | Инструкции либо определения инструментов |
| Finish Task | Task reference, outcome | Терминальный статус и сохранённый результат |
| Обработка update Telegram | Авторизованное событие, bot ID, RequestKey | Подготовленный непосредственный ответ после завершения операции или регистрации задачи |
| Send Delivery | Delivery reference, доверенный получатель, payload | Известный или неопределённый исход |

## Инструменты

Все аргументы являются JSON-объектами. Неизвестные свойства, повторяющиеся ключи, несовместимые типы и некорректные числа отклоняются. Лимиты байтов относятся к UTF-8. Доверенные значения Scope в схему не входят.

### file_tree

| Аргумент | Тип | Default и ограничения |
| --- | --- | --- |
| path | string | `.` |
| max_depth | integer | 4, от 1 до 20 |
| max_entries | integer | 200, от 1 до 2000 |

```json
{"path":".","max_depth":2,"max_entries":200}
```

```json
{
  "status":"ok",
  "content":{
    "root":".",
    "entries":[
      {"path":"src","type":"dir"},
      {"path":"src/main.py","type":"file","size":720}
    ],
    "truncated":false
  },
  "truncated":false
}
```

### file_read

| Аргумент | Тип | Default и ограничения |
| --- | --- | --- |
| path | string | Обязательный, существующий файл |
| start_line | integer | 1, от 1 до 10 000 000 |
| max_lines | integer | 200, от 1 до 2000 |
| max_bytes | integer | 65 536, от 1 до 262 144 |

```json
{"path":"config.toml","start_line":1,"max_lines":200,"max_bytes":65536}
```

Content содержит `path`, `version`, `content`, `total_lines`, `start_line`, `end_line`, `truncated`. Версия — SHA-256 исходных байтов. Чтение частичной строки запрещено. `line_too_large` обозначает, что первая запрошенная строка не помещается.

### file_replace

| Аргумент | Тип | Ограничения |
| --- | --- | --- |
| path | string | Обязательный |
| expected_version | string | Обязательный, `sha256:` и 64 строчных hex-символа |
| old_text | string | Обязательный, непустой |
| new_text | string | Обязательный, может быть пустым |
| replace_all | boolean | false |

```json
{
  "path":"config.toml",
  "expected_version":"sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
  "old_text":"port = 8080",
  "new_text":"port = 9000",
  "replace_all":false
}
```

Версия в примере условная. Требуются `file.write` и подтверждение. При обычном вызове результат `proposed`. После подтверждения handler возвращает `path`, `previous_version`, `version`, `replacements`. Возможные причины отказа: `version_mismatch`, `text_not_found`, `ambiguous_match`, `file_too_large`, `instructions_required`.

### shell_run

| Аргумент | Тип | Ограничения |
| --- | --- | --- |
| script | string | Обязательный, непустой, без NUL, до 32 КиБ |

```json
{"script":"ls -la"}
```

Требуется `shell.execute`. Подтверждение не требуется, поскольку workspace read-only. Возвращаются stdout, stderr и exit_code. Shell-профиль устанавливается оператором.

### load_skill

```json
{"name":"python-development"}
```

`name` — обязательное имя зарегистрированного навыка. Возвращаются имя, относительный путь и инструкции. Skill активируется один раз за Turn.

### mcp_everything_echo

```json
{"message":"Hello from BarmaleyAI"}
```

Схема публикуется по результату discovery. Ожидается объект с обязательным `message` типа string. Вызов выполняется только для разрешённого сервера и неизменившейся схемы. Пример результата:

```json
{"status":"ok","content":{"text":"Echo: Hello from BarmaleyAI"},"truncated":false}
```

### list_reminders

```json
{}
```

Возвращает ограниченный список предстоящих напоминаний и недавних результатов доставки владельца.

### create_reminder

```json
{"message":"Сдать лабораторную","when":"2026-12-07T12:00:00+03:00","timezone":"Europe/Moscow"}
```

Все три поля обязательны и имеют тип string. Время однозначно и находится в будущем. Смещение соответствует timezone. Требуются `reminder.write` и подтверждение. Успешное подтверждённое исполнение возвращает Reminder ID, время и состояние.

### cancel_reminder

```json
{"id":"550e8400-e29b-41d4-a716-446655440000"}
```

Обязательный UUID существующего напоминания владельца. Требуются `reminder.write` и подтверждение. Отмена допустима до передачи на доставку.

## Tool result

Внутренний результат содержит `call_id`, `status`, `content` и `truncated`. Native tool message связывает `call_id` с вызовом и сериализует остальные поля в JSON. Статусы: `ok`, `denied`, `invalid_args`, `failed`, `limit`, `proposed`.

```json
{
  "status":"proposed",
  "content":{
    "proposal_id":"550e8400-e29b-41d4-a716-446655440000",
    "preview":{"path":"config.toml","old_text":"port = 8080","new_text":"port = 9000","replace_all":false},
    "expires_at":"2026-12-06T09:31:00+03:00"
  },
  "truncated":false
}
```

Пример preview сокращён для отображения структуры, сохранённое предложение содержит полное подтверждаемое действие, включая ожидаемую версию. Статус `proposed` не означает исполнение. Сведения об эффекте и очистке передаются Runtime независимо от сериализованного model-facing результата.

## Ошибки

| Категория | Коды | Реакция |
| --- | --- | --- |
| Входные данные | `invalid_args`, `invalid_time` | Отклонить операцию |
| Авторизация | `missing_grant`, `authorization_changed` | Не выполнять |
| Конфликт | `version_mismatch`, `proposal_expired` | Не повторять автоматически |
| Инструкции | `instructions_required` | Представить модели новые применимые инструкции, не создавать Proposal |
| Ограничение | `output_limit`, `line_too_large`, `context_too_large`, `resource_limit` | Контролируемый отказ |
| Недоступность | `gateway_unavailable`, `mcp_unavailable` | Изолировать отказ |
| Дедлайн | `queue_expired`, `deadline_exceeded`, `timeout` | Прекратить соответствующее исполнение |
| Бюджет | `model_budget_exceeded`, `tool_budget_exceeded` | Не продолжать соответствующие вызовы |
| Протокол | `invalid_model_response`, `invalid_helper_result` | Отклонить некорректный ответ |
| Инфраструктурная целостность | `worker_ownership_lost`, `cleanup_unconfirmed` | Остановить дальнейшее исполнение |
| Неопределённость | `effect_uncertain`, `delivery_uncertain` | Зафиксировать неизвестный исход |

Код ошибки не требует отдельного класса Exception. Обычная ошибка инструмента не обязательно завершает Turn. Неопределённый эффект и неподтверждённое безопасное состояние ресурсов требуют остановки. `uncertain` относится к неизвестному исходу эффекта или доставки, а не к любому инфраструктурному сбою.
