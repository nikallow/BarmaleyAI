import asyncio
from uuid import uuid4

import httpx

from assistant.domain.delivery import Delivery
from assistant.domain.time import Deadline
from assistant.infrastructure.telegram.transport import TelegramTransport


def test_telegram_does_not_repeat_unknown_result() -> None:
    calls: list[str] = []

    def handle(request: httpx.Request) -> httpx.Response:
        calls.append(request.url.path)
        return httpx.Response(502, json={"ok": False, "error_code": 502})

    async def run() -> None:
        transport = TelegramTransport("test-token", 42, transport=httpx.MockTransport(handle))
        try:
            outcome = await transport.send(Delivery(uuid4(), 42, "Reminder", (), 1), deadline=Deadline.after(3))

            assert outcome.status == "uncertain"
        finally:
            await transport.close()

    asyncio.run(run())

    assert len(calls) == 1
