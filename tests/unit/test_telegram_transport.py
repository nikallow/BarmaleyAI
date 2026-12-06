import asyncio
import logging
import traceback
from collections.abc import AsyncGenerator, AsyncIterator
from contextlib import asynccontextmanager
from typing import override
from uuid import uuid4

import httpx
import pytest

from assistant.channels.telegram.models import (
    CallbackMessage,
    IgnoredUpdate,
    TelegramCallback,
    TelegramMessage,
    TelegramReply,
)
from assistant.channels.telegram.ports import TelegramResponseTooLargeError, TelegramUnavailableError
from assistant.domain.delivery import Delivery
from assistant.domain.errors import AssistantError, ConflictError, ProtocolError
from assistant.domain.json import Json, Object, parse_json
from assistant.domain.time import Deadline
from assistant.infrastructure.telegram.transport import TelegramTransport

_BOT_PATH_SEGMENT = "123456:example-test-token"
_MESSAGE: Object = {"message_id": 17, "date": 123, "from": {"id": 42}, "chat": {"id": 42, "type": "private"}}
_CALLBACK: Object = {"id": "query", "from": {"id": 42}, "data": "✓", "chat_instance": "chat"}


@asynccontextmanager
async def _reply(response: httpx.Response) -> AsyncGenerator[TelegramTransport]:
    transport = TelegramTransport(_BOT_PATH_SEGMENT, 42, transport=httpx.MockTransport(lambda _request: response))
    try:
        yield transport
    finally:
        await transport.close()


@pytest.mark.parametrize(
    ("result", "expected"),
    [
        ({"id": 42, "is_bot": True}, 42),
        ({"id": 2**63 - 1, "is_bot": True}, 2**63 - 1),
        ({"id": True, "is_bot": True}, None),
        ({"id": 1.0, "is_bot": True}, None),
        ({"id": "42", "is_bot": True}, None),
        ({"id": 0, "is_bot": True}, None),
        ({"id": 2**63, "is_bot": True}, None),
        ({"id": 42, "is_bot": False}, None),
        ([], None),
    ],
)
def test_get_me_validates_bot_identity(result: Json, expected: int | None) -> None:
    async def run() -> None:
        async with _reply(httpx.Response(200, json={"ok": True, "result": result})) as transport:
            if expected is None:
                with pytest.raises(ProtocolError, match="Invalid Telegram"):
                    await transport.get_me(deadline=Deadline.after(3))
            else:
                assert await transport.get_me(deadline=Deadline.after(3)) == expected

    asyncio.run(run())


@pytest.mark.parametrize("offset", [None, 19])
def test_get_updates_decodes_supported_events_and_keeps_ignored_ids(offset: int | None) -> None:
    result: list[Json] = [
        {"update_id": 19, "message": {**_MESSAGE, "text": "Привет 🌍"}},
        {"update_id": 21, "callback_query": {**_CALLBACK, "message": {**_MESSAGE, "from": {"id": 5}}}},
        {"update_id": 22, "callback_query": {**_CALLBACK, "message": {**_MESSAGE, "date": 0}}},
        {"update_id": 23, "callback_query": {**_CALLBACK, "inline_message_id": "inline"}},
        {"update_id": 24, "message": {**_MESSAGE, "photo": []}},
        {"update_id": 25, "edited_message": _MESSAGE},
    ]
    payloads: list[Json] = []

    def handle(request: httpx.Request) -> httpx.Response:
        assert request.method == "POST"
        assert request.url.path.endswith("/getUpdates")
        assert request.headers["accept-encoding"] == "identity"
        assert request.extensions["timeout"]["read"] > 25
        payloads.append(parse_json(request.content.decode(), max_bytes=1024))

        return httpx.Response(200, json={"ok": True, "result": result})

    async def run() -> tuple[TelegramMessage | TelegramCallback | IgnoredUpdate, ...]:
        transport = TelegramTransport(_BOT_PATH_SEGMENT, 42, transport=httpx.MockTransport(handle))
        try:
            return await transport.get_updates(offset=offset, poll_timeout=25, limit=20, deadline=Deadline.after(35))
        finally:
            await transport.close()

    updates = asyncio.run(run())

    expected: Object = {"timeout": 25, "limit": 20, "allowed_updates": ["message", "callback_query"]}
    if offset is not None:
        expected["offset"] = offset
    assert payloads == [expected]
    assert updates == (
        TelegramMessage(19, 42, 42, "private", 17, "Привет 🌍"),
        TelegramCallback(21, 42, 42, "private", "query", 17, "✓"),
        TelegramCallback(22, 42, 42, "private", "query", 17, "✓"),
        IgnoredUpdate(23),
        IgnoredUpdate(24),
        IgnoredUpdate(25),
    )


@pytest.mark.parametrize(
    "result",
    [
        {},
        [{"update_id": True}],
        [{"update_id": "19"}],
        [{"update_id": 19.0}],
        [{"update_id": 2**63 - 1}],
        [{"update_id": 18}],
        [{"update_id": 19}, {"update_id": 19}],
        [{"update_id": 20}, {"update_id": 19}],
        [{"update_id": 19}, {"update_id": 20}, {"update_id": 21}],
        [{"update_id": 19, "message": _MESSAGE, "edited_message": _MESSAGE}],
        [{"update_id": 19, "message": {**_MESSAGE, "text": None}}],
        [{"update_id": 19, "message": {**_MESSAGE, "from": {"id": True}}}],
        [{"update_id": 19, "callback_query": {**_CALLBACK, "message": {"chat": {"id": 42, "type": "private"}}}}],
        [{"update_id": 19, "callback_query": {**_CALLBACK, "data": None, "message": _MESSAGE}}],
    ],
)
def test_get_updates_rejects_malformed_batch(result: Json) -> None:
    async def run() -> None:
        async with _reply(httpx.Response(200, json={"ok": True, "result": result})) as transport:
            with pytest.raises(ProtocolError, match="Invalid Telegram"):
                await transport.get_updates(offset=19, poll_timeout=25, limit=2, deadline=Deadline.after(35))

    asyncio.run(run())


@pytest.mark.parametrize(
    "body",
    [
        b"not-json",
        b'{"ok": true, "result": {"id": 42, "is_bot": true}, "ok": true}',
        b'{"ok": true, "result": {"id": 42, "is_bot": true}, "description": "\xff"}',
        b'{"ok": true}',
        b'{"ok": true, "result": {"id": 42, "is_bot": true}, "description": {}}',
        b'{"ok": 1, "result": {"id": 42, "is_bot": true}}',
        b'{"ok": true, "error_code": 400, "result": {"id": 42, "is_bot": true}}',
        b'{"ok": false, "error_code": 200, "result": {"id": 42, "is_bot": true}}',
    ],
)
def test_rejects_invalid_json_and_envelopes(body: bytes) -> None:
    async def run() -> None:
        async with _reply(httpx.Response(200, content=body)) as transport:
            with pytest.raises(ProtocolError, match="Invalid Telegram"):
                await transport.get_me(deadline=Deadline.after(3))

    asyncio.run(run())


class _Stream(httpx.AsyncByteStream):
    def __init__(self, chunks: tuple[bytes, ...] = (), *, block: bool = False) -> None:
        self.started = asyncio.Event()
        self.closed = False
        self.read = 0
        self._chunks = chunks
        self._block = block

    @override
    async def __aiter__(self) -> AsyncIterator[bytes]:
        self.started.set()
        if self._block:
            await asyncio.Event().wait()

        for chunk in self._chunks:
            self.read += 1
            yield chunk

    @override
    async def aclose(self) -> None:
        self.closed = True


@pytest.mark.parametrize("encoded", [False, True])
def test_stream_stops_at_byte_limit_or_before_decompression(*, encoded: bool) -> None:
    async def run() -> None:
        stream = _Stream((b"x" * 600_000, b"x" * 600_000, b"unread"))
        headers = {"Content-Encoding": "gzip"} if encoded else {}
        error = ProtocolError if encoded else TelegramResponseTooLargeError

        async with _reply(httpx.Response(200, stream=stream, headers=headers)) as transport:
            with pytest.raises(error):
                await transport.get_me(deadline=Deadline.after(3))

        assert stream.read == (0 if encoded else 2)
        assert stream.closed

    asyncio.run(run())


@pytest.mark.parametrize("cancel", [True, False])
def test_stream_closes_on_cancellation_and_deadline(*, cancel: bool) -> None:
    async def run() -> None:
        stream = _Stream(block=True)
        async with asyncio.timeout(3), _reply(httpx.Response(200, stream=stream)) as transport:
            task = asyncio.create_task(transport.get_me(deadline=Deadline.after(2 if cancel else 0.1)))
            await stream.started.wait()

            if cancel:
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
            else:
                with pytest.raises(TelegramUnavailableError, match="timed out") as error:
                    await task
                assert error.value.failure.code == "telegram_timeout"

        assert stream.closed

    asyncio.run(run())


@pytest.mark.parametrize(
    ("status", "code", "error", "failure_code"),
    [
        (401, 401, AssistantError, "telegram_unauthorized"),
        (403, 403, AssistantError, "telegram_unauthorized"),
        (409, 409, ConflictError, "telegram_polling_conflict"),
        (429, 429, TelegramUnavailableError, "telegram_rate_limit"),
        (429, 403, ProtocolError, "telegram_invalid_response"),
    ],
)
def test_incoming_http_failures(status: int, code: int, error: type[AssistantError], failure_code: str) -> None:
    async def run() -> None:
        data = {"ok": False, "error_code": code, "parameters": {"retry_after": 73}}
        async with _reply(httpx.Response(status, json=data)) as transport:
            with pytest.raises(error) as failure:
                await transport.get_updates(offset=None, poll_timeout=25, limit=20, deadline=Deadline.after(35))

        assert failure.value.failure.code == failure_code
        if isinstance(failure.value, TelegramUnavailableError):
            assert failure.value.retry_after == 73

    asyncio.run(run())


def test_bot_token_is_excluded_from_logs_and_formatted_errors(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.DEBUG)
    calls = 0

    def handle(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        logging.getLogger("httpcore.http11").debug("Mock trace for %s", request.url)
        if calls == 1:
            return httpx.Response(200, json={"ok": True, "result": {"id": 42, "is_bot": True}})

        raise httpx.ReadError(str(request.url), request=request)

    async def run() -> str:
        transport = TelegramTransport(_BOT_PATH_SEGMENT, 42, transport=httpx.MockTransport(handle))
        try:
            assert await transport.get_me(deadline=Deadline.after(3)) == 42

            with pytest.raises(TelegramUnavailableError, match="network request failed") as error:
                await transport.get_me(deadline=Deadline.after(3))

            assert error.value.__context__ is None
            return "".join(traceback.format_exception(error.value))
        finally:
            await transport.close()

    diagnostic = asyncio.run(run())

    assert calls == 2
    assert _BOT_PATH_SEGMENT not in caplog.text
    assert _BOT_PATH_SEGMENT not in diagnostic


@pytest.mark.parametrize("result", [True, 1, False])
def test_answer_callback_query_checks_result(result: Json) -> None:
    calls: list[Json] = []

    def handle(request: httpx.Request) -> httpx.Response:
        assert request.url.path.endswith("/answerCallbackQuery")
        calls.append(parse_json(request.content.decode(), max_bytes=1024))

        return httpx.Response(200, json={"ok": True, "result": result})

    async def run() -> None:
        transport = TelegramTransport(_BOT_PATH_SEGMENT, 42, transport=httpx.MockTransport(handle))
        try:
            if result is True:
                await transport.answer_callback_query("query", deadline=Deadline.after(3))
            else:
                with pytest.raises(ProtocolError, match="Invalid Telegram"):
                    await transport.answer_callback_query("query", deadline=Deadline.after(3))
        finally:
            await transport.close()

    asyncio.run(run())

    assert calls == [{"callback_query_id": "query"}]


@pytest.mark.parametrize(
    ("status", "data", "expected"),
    [
        (200, {"ok": True, "result": {"message_id": 12}}, "sent"),
        (200, {"ok": True, "result": {"message_id": True}}, "uncertain"),
        (429, {"ok": False, "error_code": 429, "parameters": {"retry_after": 37}}, "rejected_temporary"),
        (400, {"ok": False, "error_code": 400}, "rejected_permanent"),
        (403, {"ok": False, "error_code": 429}, "uncertain"),
        (403, {"ok": False, "error_code": 403.0}, "uncertain"),
        (403, {"ok": True, "result": {"message_id": 12}}, "uncertain"),
    ],
)
def test_send_message_classifies_only_agreed_outcomes(status: int, data: Object, expected: str) -> None:
    async def run() -> None:
        async with _reply(httpx.Response(status, json=data)) as transport:
            result = await transport.send(Delivery(uuid4(), 42, "Message", (), 1), deadline=Deadline.after(3))

        assert result.status == expected
        if expected == "sent":
            assert result.external_message_id == 12
        if expected == "rejected_temporary":
            assert result.retry_at is not None

    asyncio.run(run())


def test_send_message_rejects_untrusted_destination_before_http() -> None:
    def handle(_request: httpx.Request) -> httpx.Response:
        pytest.fail("A changed recipient must not reach Telegram")

    async def run() -> None:
        transport = TelegramTransport(_BOT_PATH_SEGMENT, 42, transport=httpx.MockTransport(handle))
        try:
            result = await transport.send(Delivery(uuid4(), 43, "Message", (), 1), deadline=Deadline.after(3))

            assert result.status == "rejected_permanent"
            assert result.error_code == "recipient_changed"
        finally:
            await transport.close()

    asyncio.run(run())


@pytest.mark.parametrize("retry_after", [0, -1, True, "73", 86401])
def test_polling_rejects_invalid_or_excessive_rate_limit_delay(retry_after: Json) -> None:
    async def run() -> None:
        body = {"ok": False, "error_code": 429, "parameters": {"retry_after": retry_after}}
        async with _reply(httpx.Response(429, json=body)) as transport:
            with pytest.raises(ProtocolError):
                await transport.get_updates(offset=None, poll_timeout=25, limit=20, deadline=Deadline.after(35))

    asyncio.run(run())


@pytest.mark.parametrize("data", ["", "ы" * 33])
def test_reply_rejects_callback_data_outside_byte_limit(data: str) -> None:
    async def run() -> None:
        transport = TelegramTransport(_BOT_PATH_SEGMENT, 42, transport=httpx.MockTransport(unexpected_request))
        try:
            reply = TelegramReply("Review", ({"text": "Confirm", "callback_data": data},))

            result = await transport.send_reply(reply, deadline=Deadline.after(3))

            assert result.status == "rejected_permanent"
            assert result.error_code == "telegram_invalid_callback_data"
        finally:
            await transport.close()

    def unexpected_request(request: httpx.Request) -> httpx.Response:
        pytest.fail(f"Unexpected {request.method} request")

    asyncio.run(run())


@pytest.mark.parametrize(("author", "has_button"), [(42, True), (42, False), (77, True)])
def test_callback_captures_original_bot_sender_text_and_keyboard(author: int, *, has_button: bool) -> None:
    async def run() -> None:
        data = "confirm:payload"
        button = {"text": "Confirm", "callback_data": data if has_button else "different"}
        message: Object = {
            **_MESSAGE,
            "text": "Trusted preview",
            "from": {"id": author, "is_bot": True},
            "reply_markup": {"inline_keyboard": [[button]]},
        }
        callback: Object = {**_CALLBACK, "data": data, "message": message}
        body = {"ok": True, "result": [{"update_id": 19, "callback_query": callback}]}

        async with _reply(httpx.Response(200, json=body)) as transport:
            (result,) = await transport.get_updates(offset=None, poll_timeout=25, limit=20, deadline=Deadline.after(35))

        assert isinstance(result, TelegramCallback)
        assert result.origin == CallbackMessage(author, "Trusted preview", has_button)

    asyncio.run(run())
