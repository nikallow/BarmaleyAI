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

`mise run serve` запускает worker. `mise run chat` открывает CLI-клиент.
Состояние интеграций описано в [архитектуре реализации](docs/implementation.md).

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
