import asyncio

import httpx
import pytest

from assistant.domain.errors import ProtocolError, UnavailableError
from assistant.domain.time import Deadline
from assistant.infrastructure.litellm.gateway import LiteLLMGateway, parse_chat


def test_gateway_no_retry_and_root_counter() -> None:
    calls: list[str] = []

    def handle(request: httpx.Request) -> httpx.Response:
        calls.append(request.url.path)
        if request.url.path == "/utils/token_counter":
            return httpx.Response(200, json={"total_tokens": 9})
        return httpx.Response(503)

    async def run() -> None:
        gateway = LiteLLMGateway("http://localhost:4000/v1", "test", transport=httpx.MockTransport(handle))
        try:
            count = await gateway.count_tokens(
                messages=(), tools=(), model="assistant-chat", deadline=Deadline.after(3)
            )

            assert count == 9

            with pytest.raises(UnavailableError):
                await gateway.complete(
                    messages=(), tools=(), model="assistant-chat", max_output=32, deadline=Deadline.after(3)
                )
        finally:
            await gateway.close()

    asyncio.run(run())

    assert calls == ["/utils/token_counter", "/v1/chat/completions"]


def test_chat_parser_rejects_invalid_tool_arguments() -> None:
    with pytest.raises(ProtocolError):
        parse_chat(
            {
                "choices": [
                    {
                        "finish_reason": "tool_calls",
                        "message": {
                            "role": "assistant",
                            "tool_calls": [{"type": "function", "id": "x", "function": {"name": "x", "arguments": {}}}],
                        },
                    }
                ]
            }
        )
