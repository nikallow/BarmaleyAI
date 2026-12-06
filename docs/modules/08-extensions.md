# M08 — Extensions

Расширения позволяют агенту получать проектные инструкции, специализированные навыки и внешние инструменты без изменения основного агентного цикла.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../assets/diagrams/modules/m08-extensions.dark.svg">
  <img src="../assets/diagrams/modules/m08-extensions.light.svg" alt="Расширения">
</picture>

<details>
<summary>Текстовое представление схемы</summary>

M05 получает инструкции, M06 получает определения и вызывает расширения, M07 обеспечивает чтение и запуск.

</details>

| Механизм | Что предоставляет | Когда загружается |
| --- | --- | --- |
| `AGENTS.md` | Правила работы с workspace и отдельными каталогами | Автоматически |
| `SKILL.md` | Специализированные инструкции | По запросу модели |
| MCP | Внешние инструменты | Discovery и native tool calling |

M08 обнаруживает, читает и адаптирует расширения. M05 учитывает инструкции в контексте, M06 проверяет вызовы и полномочия, M07 обеспечивает безопасное чтение и запуск. Общий базовый класс для всех трёх механизмов не требуется.

## AGENTS.md

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../assets/diagrams/modules/m08-agents.dark.svg">
  <img src="../assets/diagrams/modules/m08-agents.light.svg" alt="Области AGENTS.md">
</picture>

<details>
<summary>Текстовое представление схемы</summary>

Для src/backend/main.py применяются корневой AGENTS.md, src/AGENTS.md и src/backend/AGENTS.md. Правила frontend не применяются.

</details>

При начале Turn загружается корневой `AGENTS.md`. Для конкретного файла проверяется цепочка каталогов от корня workspace до родительского каталога. При просмотре вложенного каталога учитываются его инструкции. Не требуется сканировать весь workspace в поисках всех файлов правил.

Каждый набор инструкций связан с относительным путём источника и областью действия. При конфликте проектных правил более близкий AGENTS.md уточняет родительский. Инструкции соседнего каталога не применяются к другому каталогу.

При первом обращении к области через `file_replace` новые инструкции должны попасть в контекст до создания Proposal. Tool System возвращает `instructions_required`, после чего модель может запросить замену заново. Внутренние чтения входят в рабочий дедлайн операции, но не расходуют отдельный слот инструментального запроса модели.

Для произвольного shell-скрипта заранее невозможно надёжно определить все затрагиваемые пути. Гарантируется учёт корневых инструкций и инструкций уже исследованных областей. Полный анализ скрипта не выполняется.

Порядок приоритета: системная политика приложения, явный запрос владельца, применимые AGENTS.md, активированные Skills, остальные данные. Полномочия устанавливаются программно и не расширяются инструкциями из файлов. В начале нового Turn загружаются актуальные версии.

## Agent Skills

Навыки размещаются только внутри `workspace/.agents/skills/`. Домашний каталог, `.codex`, `.claude`, `.gemini` и другие внешние директории не сканируются. Development skills, используемые для разработки BarmaleyAI, не являются runtime-навыками самого продукта.

```text
workspace/
├── AGENTS.md
└── .agents/
    └── skills/
        └── python-development/
            ├── SKILL.md
            ├── references/
            │   └── architecture.md
            └── scripts/
                └── check.py
```

SKILL.md содержит YAML frontmatter и Markdown-инструкции.

```markdown
---
name: python-development
description: Develop and review Python applications.
compatibility: Python 3.14 and uv.
metadata:
  version: "1.0"
---

# Development rules

Read references/architecture.md before changing application architecture.
```

`name` и `description` обязательны. Имя валидируется по стандарту и совпадает с именем каталога. `license`, `compatibility` и `metadata` опциональны. `allowed-tools` не расширяет grants. YAML обрабатывается безопасным парсером с проверкой ожидаемой структуры.

Имя содержит от 1 до 64 строчных латинских букв, цифр и одиночных дефисов. Описание непустое и не длиннее 1024 символов. `license`, `compatibility` и `allowed-tools` задаются строками не длиннее 1024 символов, `metadata` — отображением строк в строки. Дублированные или неизвестные поля, пустые инструкции и некорректный frontmatter делают навык недоступным. Размер `SKILL.md` ограничен 256 КиБ.

### Progressive disclosure

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../assets/diagrams/modules/m08-skills.dark.svg">
  <img src="../assets/diagrams/modules/m08-skills.light.svg" alt="Progressive disclosure">
</picture>

В начале Turn обнаруживаются доступные навыки, модели передаются только имя и описание каждого. Инструмент `load_skill` загружает полные инструкции выбранного навыка. Дополнительные материалы читаются через `file_read`, скрипты исполняются через `shell_run` в обычной изолированной среде с соответствующим grant. Ресурсы и скрипты не загружаются и не выполняются автоматически.

Навык активен в пределах одного Turn. Повторная активация не дублирует инструкции. M05 учитывает активные навыки при проверке контекстного окна. Некорректный или слишком большой навык не публикуется либо возвращает контролируемую ошибку активации. Если навык исчез после discovery, `load_skill` завершается ошибкой. Отсутствие каталога означает отсутствие навыков.

## MCP

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../assets/diagrams/modules/m08-mcp.dark.svg">
  <img src="../assets/diagrams/modules/m08-mcp.light.svg" alt="Границы MCP">
</picture>

<details>
<summary>Текстовое представление схемы</summary>

Адаптер интегрирует MCP в общий каталог. SDK реализует протокол, Docker Runtime запускает изолированный сервер.

</details>

Используется официальный Python MCP SDK v2, закреплённый в текущем lock-файле. SDK реализует транспорт и протокол. Собственный агентный цикл и Tool System остаются ответственностью приложения.

| Параметр | Значение |
| --- | --- |
| Server ID | `everything` |
| Image | Доверенный локальный образ с immutable ID |
| Transport | stdio |
| Allowlist | `echo` |
| Timeout | 15 с |
| Workspace | Не монтируется |
| Network | Нет |

Произвольные команды запуска, URL, credentials и динамическая регистрация серверов моделью отсутствуют. Профиль выбирается приложением и включает доверенные allowlist, image и Server ID. Серверные инструкции и tool annotations не определяют полномочия.

### Discovery

При запуске приложение открывает одноразовую изолированную сессию, выполняет handshake и получает настоящий список инструментов. Публикуются только инструменты из allowlist, схемы которых совместимы с валидатором и native tool calling. Для Everything ожидается `echo` с обязательным аргументом `message`. В каталоге LLM он получает имя `mcp_everything_echo`.

Схема и идентичность опубликованного инструмента фиксируются. Сессия закрывается, контейнер удаляется. При недоступном или несовместимом сервере инструмент не регистрируется. Локальная имитация ответа запрещена.

### Исполнение

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../assets/diagrams/modules/m08-mcp-call.dark.svg">
  <img src="../assets/diagrams/modules/m08-mcp-call.light.svg" alt="Один MCP-вызов">
</picture>

<details>
<summary>Текстовое представление схемы</summary>

Tool System → Adapter: invoke. Adapter → Server: handshake, tools/list, проверка схемы, один tools/call. Server → Adapter: result. Adapter закрывает SDK-сессию и подтверждает cleanup, затем возвращает ToolResult.

</details>

Для каждого вызова открывается новая сессия. После handshake повторно проверяются список разрешённых инструментов и схема вызываемого инструмента. Изменившаяся или отсутствующая схема приводит к отказу без вызова. Аргументы проходят общий валидатор Tool System.

Исполняется один `tools/call` через `client.session.call_tool` без скрытого повторного discovery/resend и дополнительных раундов sampling или elicitation. После вызова закрываются клиент и транспорт, затем подтверждается cleanup контейнера. Все этапы входят в общий рабочий дедлайн, очистка имеет отдельный резерв.

Текстовые и совместимые структурированные JSON-результаты преобразуются в обычный ToolResult. `is_error` даёт `failed`, таймаут — `limit`. Изображения, аудио и произвольный бинарный контент не поддерживаются. Sampling, elicitation, prompts, MCP resources и subscriptions не входят в Scope.

Известное ограничение stdio SDK v2.3.0 — отсутствие доступного клиенту преддекодирующего лимита одного входящего сообщения. Поэтому допускается только доверенный Everything с лимитами контейнера и дедлайном. Произвольный MCP-сервер в такой конфигурации небезопасен.

## Доступность расширений

Ошибки discovery не останавливают обычный диалог, если безопасное состояние ресурсов установлено. На этапе каркаса ещё не реализованный loader или adapter предоставляет пустой каталог с явной диагностикой. Не публикуются инструменты, которые не способны выполнить запрос. Приёмка требует настоящих реализаций, а не заглушек.

Источники: [AGENTS.md](https://agents.md/), [Agent Skills Specification](https://agentskills.io/specification), [MCP](https://modelcontextprotocol.io/), [Python SDK](https://github.com/modelcontextprotocol/python-sdk).
