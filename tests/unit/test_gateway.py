import asyncio
import logging
from collections.abc import AsyncIterator
from io import StringIO
from typing import override

import httpx
import pytest
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from assistant.domain.errors import AssistantError, ProtocolError, UnavailableError
from assistant.domain.time import Deadline
from assistant.infrastructure.litellm.gateway import LiteLLMGateway, parse_chat
from assistant.infrastructure.telemetry.logging import configure_logging
from assistant.infrastructure.telemetry.tracing import build_resource
from assistant.tracing import use_tracer_provider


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


@pytest.mark.parametrize(
    ("status_code", "body", "expected_type", "expected_code"),
    [
        (
            401,
            {"error": {"message": "MARKER_AUTH_SECRET", "type": "auth_error"}},
            AssistantError,
            "gateway_unauthorized",
        ),
        (403, {"error": {"message": "MARKER_FORBIDDEN_SECRET"}}, AssistantError, "gateway_forbidden"),
        (
            400,
            {"error": {"message": "Budget exceeded MARKER_KEY_SECRET", "type": "budget_exceeded", "code": "400"}},
            AssistantError,
            "budget_exceeded",
        ),
        (
            422,
            {"error": {"message": "Budget exceeded MARKER_KEY_SECRET", "type": "budget_exceeded", "code": "422"}},
            AssistantError,
            "budget_exceeded",
        ),
        (
            429,
            {"error": {"message": "Budget exceeded MARKER_KEY_SECRET", "type": "budget_exceeded", "code": "429"}},
            AssistantError,
            "budget_exceeded",
        ),
        (
            429,
            {"error": {"message": "Budget mentioned in plain rate limit MARKER_RL", "type": "rate_limit_error"}},
            UnavailableError,
            "gateway_rate_limit",
        ),
        (400, {"error": {"message": "Budget mentioned in bad request MARKER_BAD"}}, AssistantError, "gateway_rejected"),
        (502, {"error": {"message": "Upstream down MARKER_502"}}, UnavailableError, "gateway_unavailable"),
    ],
)
def test_gateway_classifies_litellm_errors_without_leaking_messages(
    status_code: int,
    body: dict[str, object],
    expected_type: type[AssistantError],
    expected_code: str,
) -> None:
    calls = 0

    def handle(_request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(status_code, json=body)

    exporter = InMemorySpanExporter()
    provider = TracerProvider(resource=build_resource())
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    stream = StringIO()
    root_logger = logging.getLogger()
    assistant_logger = logging.getLogger("assistant")
    old_root = (list(root_logger.handlers), root_logger.level)
    old_assistant = (list(assistant_logger.handlers), assistant_logger.level, assistant_logger.propagate)
    configure_logging("DEBUG", stream=stream)

    async def run() -> AssistantError:
        gateway = LiteLLMGateway("http://127.0.0.1:4000/v1", "sk-MARKER-KEY", transport=httpx.MockTransport(handle))
        try:
            with use_tracer_provider(provider), pytest.raises(expected_type) as exc_info:
                await gateway.complete(
                    messages=(), tools=(), model="assistant-chat", max_output=32, deadline=Deadline.after(3)
                )
            return exc_info.value
        finally:
            await gateway.close()

    try:
        err = asyncio.run(run())
    finally:
        root_logger.handlers.clear()
        for handler in old_root[0]:
            root_logger.addHandler(handler)
        root_logger.setLevel(old_root[1])
        assistant_logger.handlers.clear()
        for handler in old_assistant[0]:
            assistant_logger.addHandler(handler)
        assistant_logger.setLevel(old_assistant[1])
        assistant_logger.propagate = old_assistant[2]

    assert calls == 1
    assert err.failure.code == expected_code
    assert "MARKER_" not in err.failure.message
    assert "MARKER_" not in stream.getvalue()

    spans = exporter.get_finished_spans()
    assert len(spans) == 1
    assert dict(spans[0].attributes or {})["assistant.error.code"] == expected_code
    assert "MARKER_" not in repr(dict(spans[0].attributes or {}))


def test_gateway_timeout_and_malformed_json_errors() -> None:
    timeout_calls = 0

    def timeout_handle(request: httpx.Request) -> httpx.Response:
        nonlocal timeout_calls
        timeout_calls += 1
        msg = "timed out with MARKER_TIMEOUT_SECRET"
        raise httpx.ReadTimeout(msg, request=request)

    def bad_json_handle(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=b"{not-valid-json")

    async def run() -> None:
        timeout_gw = LiteLLMGateway(
            "http://127.0.0.1:4000/v1", "sk-test", transport=httpx.MockTransport(timeout_handle)
        )
        bad_json_gw = LiteLLMGateway(
            "http://127.0.0.1:4000/v1", "sk-test", transport=httpx.MockTransport(bad_json_handle)
        )
        try:
            with pytest.raises(UnavailableError) as timeout_exc:
                await timeout_gw.complete(
                    messages=(), tools=(), model="assistant-chat", max_output=32, deadline=Deadline.after(3)
                )
            assert timeout_exc.value.failure.code == "gateway_unavailable"
            assert "MARKER_TIMEOUT_SECRET" not in timeout_exc.value.failure.message

            with pytest.raises(ProtocolError) as bad_json_exc:
                await bad_json_gw.complete(
                    messages=(), tools=(), model="assistant-chat", max_output=32, deadline=Deadline.after(3)
                )
            assert bad_json_exc.value.failure.code == "invalid_model_response"
        finally:
            await timeout_gw.close()
            await bad_json_gw.close()

    asyncio.run(run())

    assert timeout_calls == 1


def test_gateway_does_not_classify_oversized_error_body_as_budget_exceeded() -> None:
    class _OversizedBudgetStream(httpx.AsyncByteStream):
        @override
        async def __aiter__(self) -> AsyncIterator[bytes]:
            yield b'{"error":{"type":"budget_exceeded"}}'
            yield b" " * (64 * 1024)

    def handle_429(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(429, stream=_OversizedBudgetStream())

    def handle_422(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(422, stream=_OversizedBudgetStream())

    async def run() -> None:
        gw_429 = LiteLLMGateway("http://127.0.0.1:4000/v1", "sk-test", transport=httpx.MockTransport(handle_429))
        gw_422 = LiteLLMGateway("http://127.0.0.1:4000/v1", "sk-test", transport=httpx.MockTransport(handle_422))
        try:
            with pytest.raises(UnavailableError) as exc_429:
                await gw_429.complete(
                    messages=(), tools=(), model="assistant-chat", max_output=32, deadline=Deadline.after(3)
                )
            assert exc_429.value.failure.code == "gateway_rate_limit"

            with pytest.raises(AssistantError) as exc_422:
                await gw_422.complete(
                    messages=(), tools=(), model="assistant-chat", max_output=32, deadline=Deadline.after(3)
                )
            assert exc_422.value.failure.code == "gateway_rejected"
        finally:
            await gw_429.close()
            await gw_422.close()

    asyncio.run(run())
