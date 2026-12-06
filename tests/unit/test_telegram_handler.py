import asyncio
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest

from assistant.application.memory import MemoryService
from assistant.application.service import ApplicationService
from assistant.channels.telegram.formatting import format_page, format_task
from assistant.channels.telegram.handler import TelegramHandler
from assistant.channels.telegram.models import TelegramMessage
from assistant.domain.identity import Authorization, RequestKey
from assistant.domain.tasks import TaskStatus, TaskView
from assistant.infrastructure.litellm.gateway import LiteLLMGateway
from assistant.infrastructure.postgres.pool import PostgresPool
from assistant.infrastructure.postgres.store import PostgresStore


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("/start", "BarmaleyAI"),
        ("/help", "/history"),
        ("/help extra", "Usage: /help"),
        ("/start extra", "Usage: /start"),
        ("/list 3", "expected UUID"),
        ("/use", "expected UUID"),
        ("/use 123 extra", "expected UUID"),
        ("/history 0", "expected positive integer"),
        ("/history 1 2", "expected positive integer"),
        ("/status", "expected positive integer"),
        ("/status 9223372036854775808", "expected positive integer"),
        ("/cancel -1", "expected positive integer"),
        ("/confirm", "expected UUID"),
        ("/remember", "Usage: /remember"),
        ("/remember 1 other", "Visibility"),
        ("/remember 1 owner extra", "Usage: /remember"),
        ("/new " + "x" * 201, "at most 200"),
        ("/unknown", "Unknown command"),
        ("/exit", "Unknown command"),
        ("\n ", "non-empty message"),
    ],
)
def test_commands_validate_input_before_using_unopened_store(text: str, expected: str) -> None:
    async def run() -> None:
        dsn = "postgresql://localhost/unused"
        pool = PostgresPool(dsn)
        gateway = LiteLLMGateway("http://mock", "test")
        store = PostgresStore(pool, dsn)
        owner = "owner"
        authorization = Authorization("ws", frozenset(), "1", "1")
        service = ApplicationService(store, owner_id=owner, authorization=authorization)
        memory = MemoryService(store, gateway, owner_id=owner, model=None, space=None)
        handler = TelegramHandler(service, memory, bot_token=f"123:{uuid4()}")
        try:
            update = TelegramMessage(1, 42, 42, "private", 1, text)

            reply = await handler.handle(RequestKey(owner, "telegram", "update"), update, bot_id=123)

            assert expected in reply.text
        finally:
            await gateway.close()
            await pool.close()

    asyncio.run(run())


@pytest.mark.parametrize("status", ["queued", "running", "completed", "failed", "cancelled", "uncertain"])
def test_status_preserves_required_fields_and_effects(status: TaskStatus) -> None:
    rejected = status in {"failed", "cancelled", "uncertain"}
    conversation_id = uuid4()
    error_code = "test_error" if rejected else None
    now = datetime.now(UTC)
    view = TaskView(
        id=42,
        owner_id="owner",
        conversation_id=conversation_id,
        source="cli",
        kind="effect",
        status=status,
        queue_expires_at=now + timedelta(seconds=30),
        execution_deadline_at=None,
        cancel_requested=status in {"running", "cancelled"},
        final_text="result " * 1000 if status == "completed" else None,
        error_code=error_code,
        known_effects=("create_reminder: succeeded",),
    )

    reply = format_task(view)

    assert f"Task 42: {status}" in reply.text
    assert str(conversation_id) in reply.text
    assert f"Cancellation requested: {'yes' if view.cancel_requested else 'no'}" in reply.text
    assert ("create_reminder: succeeded" in reply.text) == rejected
    assert ("Error code: test_error" in reply.text) == rejected
    assert ("External actions may have occurred" in reply.text) == (status == "uncertain")
    assert len(reply.text) <= 4096
    if status == "completed":
        assert "result result" in reply.text
        assert "Full result in CLI: /status 42" in reply.text


def test_history_page_keeps_ids_and_cursor_when_first_record_is_too_long() -> None:
    entries = (("15", "15  Task 123  assistant: " + "x" * 6000), ("16", "16  Task 234  assistant: Next"))

    reply = format_page(entries, command="/history", empty="Empty")

    assert reply.text.startswith("15  Task 123")
    assert reply.text.endswith("/history 15")
    assert len(reply.text) <= 4096
    assert "Task 234" not in reply.text
