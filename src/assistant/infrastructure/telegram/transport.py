import asyncio
import logging
from contextvars import ContextVar
from datetime import UTC, datetime, timedelta

import httpx
from opentelemetry.trace import Tracer

from assistant.channels.telegram.models import TelegramReply, TelegramUpdate
from assistant.channels.telegram.ports import TelegramResponseTooLargeError, TelegramUnavailableError
from assistant.domain.delivery import TELEGRAM_TEXT_LIMIT, Delivery, SendResult
from assistant.domain.errors import AssistantError, ConflictError, ProtocolError
from assistant.domain.json import Json, Object, text_value
from assistant.domain.time import Deadline
from assistant.infrastructure.telegram.parsing import (
    BIGINT_MAX,
    integer,
    invalid_response,
    parse_envelope,
    parse_updates,
)
from assistant.tracing import get_tracer, mark_span_error, safe_span, sanitize_code, set_span_attributes

_RESPONSE_BYTES = 1024 * 1024
_MAX_POLL_RETRY_AFTER = 86400
_telegram_request = ContextVar("telegram_request", default=False)
_TELEGRAM_SEND_ERROR_CODES = frozenset(
    {
        "delivery_unknown",
        "recipient_changed",
        "telegram_invalid_callback_data",
        "telegram_invalid_message_length",
        "telegram_rate_limit",
        "telegram_rejected",
    }
)


def _tracer() -> Tracer:
    return get_tracer("assistant.infrastructure.telegram.transport")


def _log_filter(_record: logging.LogRecord) -> bool:
    return not _telegram_request.get()


def _timeout_error() -> TelegramUnavailableError:
    return TelegramUnavailableError("telegram_timeout", "Telegram request timed out")


class TelegramTransport:
    def __init__(self, token: str, chat_id: int, *, transport: httpx.AsyncBaseTransport | None = None) -> None:
        # HTTPX logs the URL and HTTP Core traces exceptions and headers for this HTTP/1.1 client.
        for logger in (
            "httpx",
            "httpcore",
            "httpcore.connection",
            "httpcore.http11",
            "httpcore.http2",
            "httpcore.proxy",
        ):
            logging.getLogger(logger).addFilter(_log_filter)

        self._chat_id = chat_id
        self._client = httpx.AsyncClient(
            base_url=f"https://api.telegram.org/bot{token}/",
            headers={"Accept-Encoding": "identity"},
            transport=transport,
            trust_env=False,
            follow_redirects=False,
        )

    async def close(self) -> None:
        await self._client.aclose()

    async def get_me(self, *, deadline: Deadline) -> int:
        status, data = await self._request("getMe", {}, deadline=deadline)
        bot = _api_result(status, data, polling=True)
        if not isinstance(bot, dict) or bot.get("is_bot") is not True:
            invalid_response()

        return integer(bot.get("id"))

    async def get_updates(
        self, *, offset: int | None, poll_timeout: int, limit: int, deadline: Deadline
    ) -> tuple[TelegramUpdate, ...]:
        if type(limit) is not int or not 1 <= limit <= 100 or type(poll_timeout) is not int or poll_timeout < 0:
            msg = "Invalid Telegram polling limit or timeout"
            raise ValueError(msg)

        payload: Object = {"timeout": poll_timeout, "limit": limit, "allowed_updates": ["message", "callback_query"]}
        if offset is not None:
            if type(offset) is not int or not 0 <= offset <= BIGINT_MAX:
                msg = "Invalid Telegram polling offset"
                raise ValueError(msg)
            payload["offset"] = offset

        status, data = await self._request("getUpdates", payload, deadline=deadline)
        return parse_updates(_api_result(status, data, polling=True), offset=offset, limit=limit)

    async def answer_callback_query(self, callback_id: str, *, deadline: Deadline) -> None:
        if not callback_id:
            msg = "Telegram callback identifier is empty"
            raise ValueError(msg)

        status, data = await self._request(
            "answerCallbackQuery", {"callback_query_id": text_value(callback_id)}, deadline=deadline
        )
        if _api_result(status, data) is not True:
            invalid_response()

    async def send(self, delivery: Delivery, *, deadline: Deadline) -> SendResult:
        if delivery.destination != self._chat_id:
            return SendResult("rejected_permanent", error_code="recipient_changed")

        return await self.send_reply(TelegramReply(delivery.text, delivery.buttons), deadline=deadline)

    async def send_reply(self, reply: TelegramReply, *, deadline: Deadline) -> SendResult:
        with safe_span(_tracer(), "telegram.send_message") as span:
            try:
                result = await self._send_reply_inner(reply, deadline=deadline)
            except asyncio.CancelledError:
                mark_span_error(span, error_code="cancelled")
                raise

            set_span_attributes(span, {"assistant.telegram.send_status": result.status})
            if result.status != "sent":
                code = sanitize_code(result.error_code, _TELEGRAM_SEND_ERROR_CODES, fallback="telegram_error")
                mark_span_error(span, error_code=code)

            return result

    async def _send_reply_inner(self, reply: TelegramReply, *, deadline: Deadline) -> SendResult:
        if not 1 <= len(reply.text) <= TELEGRAM_TEXT_LIMIT:
            return SendResult("rejected_permanent", error_code="telegram_invalid_message_length")

        payload: Object = {"chat_id": self._chat_id, "text": reply.text}
        if reply.buttons:
            for button in reply.buttons:
                data = button.get("callback_data")
                if not isinstance(data, str) or not 1 <= len(data.encode()) <= 64:
                    return SendResult("rejected_permanent", error_code="telegram_invalid_callback_data")

            payload["reply_markup"] = {"inline_keyboard": [[button] for button in reply.buttons]}

        try:
            status, data = await self._request("sendMessage", payload, deadline=deadline)
            return _parse_send_result(status, data)
        except TelegramUnavailableError, ProtocolError:
            return SendResult("uncertain", error_code="delivery_unknown")

    async def _request(self, method: str, payload: Object, *, deadline: Deadline) -> tuple[int, Object]:
        remaining = deadline.remaining()
        if remaining <= 0:
            raise _timeout_error()

        context = _telegram_request.set(True)
        try:
            async with (
                asyncio.timeout(remaining),
                self._client.stream("POST", method, json=payload, timeout=remaining) as response,
            ):
                return response.status_code, await _read_envelope(response)
        except httpx.TimeoutException, TimeoutError:
            error = _timeout_error()
        except httpx.RequestError:
            error = TelegramUnavailableError("telegram_network_error", "Telegram network request failed")
        finally:
            _telegram_request.reset(context)

        raise error


async def _read_envelope(response: httpx.Response) -> Object:
    if 500 <= response.status_code <= 599:
        # Intermediaries can send a 5xx page outside the Bot API envelope.
        msg = "telegram_server_error"
        raise TelegramUnavailableError(msg, "Telegram server is unavailable")

    # HTTPX decompresses each raw chunk before exposing it. Require identity encoding
    # so a compressed chunk cannot allocate more than the body limit in the decoder.
    if response.headers.get("content-encoding", "identity").strip().lower() != "identity":
        invalid_response()

    body = bytearray()
    async for chunk in response.aiter_bytes():
        if len(chunk) > _RESPONSE_BYTES - len(body):
            raise TelegramResponseTooLargeError
        body.extend(chunk)

    return parse_envelope(body, max_bytes=_RESPONSE_BYTES)


def _retry_after(data: Object) -> int | None:
    parameters = data.get("parameters")
    if isinstance(parameters, dict) and "retry_after" in parameters:
        return integer(parameters["retry_after"])

    return None


def _api_result(status: int, data: Object, *, polling: bool = False) -> Json:
    if status == 200 and data["ok"] is True:
        return data["result"]
    if data["ok"] is not False or status != data["error_code"]:
        invalid_response()

    match status:
        case 429:
            retry_after = _retry_after(data)
            if polling and retry_after is not None and retry_after > _MAX_POLL_RETRY_AFTER:
                msg = "telegram_retry_after_excessive"
                raise ProtocolError(msg, "Telegram requested a polling delay exceeding 24 hours")

            msg = "telegram_rate_limit"
            raise TelegramUnavailableError(msg, "Telegram rate limit exceeded", retry_after=retry_after)
        case 401 | 403:
            msg = "telegram_unauthorized"
            raise AssistantError(msg, "Telegram rejected bot authorization")
        case 409:
            msg = "telegram_polling_conflict"
            raise ConflictError(msg, "Telegram reported a conflicting polling consumer or webhook")
        case _:
            msg = "telegram_rejected"
            raise AssistantError(msg, "Telegram rejected the request")


def _parse_send_result(http_status: int, data: Object) -> SendResult:
    if http_status == 200 and data.get("ok") is True:
        result = data.get("result")
        if isinstance(result, dict):
            return SendResult("sent", external_message_id=integer(result.get("message_id")))

    if data.get("ok") is False:
        code = data.get("error_code")
        if http_status == 429 and code == 429:
            delay = _retry_after(data) or 5
            if delay <= 86400:
                return SendResult(
                    "rejected_temporary",
                    error_code="telegram_rate_limit",
                    retry_at=datetime.now(UTC) + timedelta(seconds=delay),
                )
        if http_status in {400, 401, 403, 404} and code == http_status:
            return SendResult("rejected_permanent", error_code="telegram_rejected")

    return SendResult("uncertain", error_code="delivery_unknown")
