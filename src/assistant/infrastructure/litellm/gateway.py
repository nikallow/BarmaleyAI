import asyncio
import logging
from collections.abc import Generator, Sequence
from contextlib import contextmanager
from contextvars import ContextVar
from time import monotonic
from typing import Literal

import httpx
from opentelemetry.trace import Span, Tracer

from assistant.domain.errors import AssistantError, ProtocolError, UnavailableError
from assistant.domain.json import Json, Object, object_value, parse_json
from assistant.domain.memory import Embedding
from assistant.domain.messages import AssistantMessage, ModelResponse, ToolCall, Usage
from assistant.domain.time import Deadline
from assistant.tracing import (
    elapsed_ms,
    get_tracer,
    mark_span_error,
    safe_span,
    sanitize_code,
    sanitize_model,
    set_span_attributes,
)

_log = logging.getLogger(__name__)
_gateway_request = ContextVar("litellm_request", default=False)
_GATEWAY_ERROR_CODES = frozenset(
    {
        "budget_exceeded",
        "deadline_exceeded",
        "gateway_forbidden",
        "gateway_rate_limit",
        "gateway_rejected",
        "gateway_unauthorized",
        "gateway_unavailable",
        "invalid_embedding",
        "invalid_model_response",
        "token_counter_unavailable",
    }
)
_MAX_ERROR_BODY_BYTES = 64 * 1024


def _tracer() -> Tracer:
    return get_tracer("assistant.infrastructure.litellm.gateway")


def _safe_gateway_error_code(raw: object) -> str:
    return sanitize_code(raw, _GATEWAY_ERROR_CODES, fallback="gateway_error")


def _log_filter(_record: logging.LogRecord) -> bool:
    return not _gateway_request.get()


def _object(value: Json) -> Object:
    if not isinstance(value, dict):
        msg = "Expected object"
        raise TypeError(msg)

    return value


def _list(value: Json) -> list[Json]:
    if not isinstance(value, list):
        msg = "Expected array"
        raise TypeError(msg)

    return value


def _string(value: Json) -> str:
    if not isinstance(value, str) or not value.strip():
        msg = "Expected nonempty string"
        raise ValueError(msg)

    return value


def _count(value: Json) -> int | None:
    if value is None:
        return None
    if not isinstance(value, int) or isinstance(value, bool) or value < 0:
        msg = "Invalid token count"
        raise ValueError(msg)

    return value


def _parse_chat_payload(data: Object) -> ModelResponse:
    choices = _list(data["choices"])
    if len(choices) != 1:
        msg = "Expected exactly one choice"
        raise ValueError(msg)

    choice = _object(choices[0])
    message = _object(choice["message"])
    if message.get("role") != "assistant":
        msg = "Unexpected message role"
        raise ValueError(msg)

    content = message.get("content")
    if content is not None and not isinstance(content, str):
        msg = "Unexpected message content"
        raise ValueError(msg)

    calls: list[ToolCall] = []
    for item in _list(message.get("tool_calls") or []):
        call = _object(item)
        if call.get("type") != "function":
            msg = "Unsupported tool call type"
            raise ValueError(msg)

        function = _object(call["function"])
        arguments = function["arguments"]
        if not isinstance(arguments, str):
            msg = "Tool arguments must be a JSON string"
            raise TypeError(msg)
        calls.append(ToolCall(_string(call["id"]), _string(function["name"]), arguments))

    usage = _object(data.get("usage") or {})
    return ModelResponse(
        AssistantMessage(content, tuple(calls)),
        _string(choice["finish_reason"]),
        Usage(_count(usage.get("prompt_tokens")), _count(usage.get("completion_tokens"))),
    )


def parse_chat(data: Object) -> ModelResponse:
    try:
        return _parse_chat_payload(data)
    except (KeyError, TypeError, ValueError) as exc:
        msg = "invalid_model_response"
        raise ProtocolError(msg, "Invalid chat completion wire format") from exc


def _parse_embedding(data: Object, space: str) -> Embedding:
    try:
        return _parse_embedding_payload(data, space)
    except (KeyError, TypeError, ValueError) as exc:
        msg = "invalid_embedding"
        raise ProtocolError(msg, "Invalid embedding wire format") from exc


def _parse_embedding_payload(data: Object, space: str) -> Embedding:
    entries = _list(data["data"])
    if len(entries) != 1:
        msg = "Unexpected embedding count"
        raise ValueError(msg)
    entry = _object(entries[0])
    index = entry.get("index")
    if isinstance(index, bool) or not isinstance(index, int) or index != 0:
        msg = "Unexpected embedding index"
        raise ValueError(msg)

    values: list[float] = []
    for value in _list(entry["embedding"]):
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            msg = "Invalid vector component"
            raise TypeError(msg)
        values.append(float(value))

    return Embedding(space, tuple(values))


def _is_confirmed_budget_exceeded(raw_body: bytes) -> bool:
    try:
        parsed = parse_json(raw_body.decode("utf-8"), max_bytes=_MAX_ERROR_BODY_BYTES)
    except UnicodeDecodeError, ValueError:
        return False

    if not isinstance(parsed, dict):
        return False

    error = parsed.get("error")
    if not isinstance(error, dict):
        return False

    return error.get("type") == "budget_exceeded" or error.get("code") == "budget_exceeded"


async def _read_bounded_bytes(response: httpx.Response, *, max_bytes: int) -> bytearray | None:
    body = bytearray()
    async for chunk in response.aiter_bytes():
        if len(body) + len(chunk) > max_bytes:
            return None
        body.extend(chunk)

    return body


async def _read_gateway_response(response: httpx.Response) -> bytearray:
    if response.status_code == 401:
        msg = "gateway_unauthorized"
        raise AssistantError(msg, "LiteLLM rejected authentication")
    if response.status_code == 403:
        msg = "gateway_forbidden"
        raise AssistantError(msg, "LiteLLM denied access")
    if response.status_code in {400, 422, 429}:
        error_body = await _read_bounded_bytes(response, max_bytes=_MAX_ERROR_BODY_BYTES)
        if error_body is not None and _is_confirmed_budget_exceeded(bytes(error_body)):
            msg = "budget_exceeded"
            raise AssistantError(msg, "LiteLLM budget exceeded")
        if response.status_code == 429:
            msg = "gateway_rate_limit"
            raise UnavailableError(msg, "LiteLLM rate limit reached")
        msg = "gateway_rejected"
        raise AssistantError(msg, "LiteLLM rejected the request")
    if response.status_code == 404:
        msg = "gateway_rejected"
        raise AssistantError(msg, "LiteLLM rejected the request")
    if response.status_code != 200:
        msg = "gateway_unavailable"
        raise UnavailableError(msg, "LiteLLM request failed")

    body = bytearray()
    async for chunk in response.aiter_bytes():
        if len(body) + len(chunk) > 16 * 1024 * 1024:
            msg = "invalid_model_response"
            raise ProtocolError(msg, "Gateway response exceeds byte limit")
        body.extend(chunk)

    return body


class LiteLLMGateway:
    def __init__(self, base_url: str, api_key: str, *, transport: httpx.AsyncBaseTransport | None = None) -> None:
        for logger_name in (
            "httpx",
            "httpcore",
            "httpcore.connection",
            "httpcore.http11",
            "httpcore.http2",
            "httpcore.proxy",
        ):
            logging.getLogger(logger_name).addFilter(_log_filter)

        root = base_url.rstrip("/").removesuffix("/v1")
        self._client = httpx.AsyncClient(
            base_url=root,
            headers={"Authorization": f"Bearer {api_key}"},
            transport=transport,
            follow_redirects=False,
            trust_env=False,
        )

    async def close(self) -> None:
        await self._client.aclose()

    async def _post(self, path: str, data: Object, deadline: Deadline) -> Object:
        context = _gateway_request.set(True)
        try:
            async with asyncio.timeout(deadline.require()), self._client.stream("POST", path, json=data) as response:
                body = await _read_gateway_response(response)
            return object_value(parse_json(body.decode("utf-8"), max_bytes=16 * 1024 * 1024))
        except (httpx.RequestError, TimeoutError) as exc:
            msg = "gateway_unavailable"
            raise UnavailableError(msg, "Gateway request timed out or failed") from exc
        except (TypeError, ValueError) as exc:
            msg = "invalid_model_response"
            raise ProtocolError(msg, "Invalid gateway response") from exc
        finally:
            _gateway_request.reset(context)

    @staticmethod
    @contextmanager
    def _observe_call(
        operation: Literal["chat", "token_count", "embedding"],
        model: str,
    ) -> Generator[tuple[Span, float, str | None]]:
        safe_model = sanitize_model(model)
        started_at = monotonic()
        start_extra: dict[str, object] = {"operation": operation}
        if safe_model is not None:
            start_extra["model"] = safe_model

        with safe_span(
            _tracer(),
            f"gateway.{operation}",
            attributes={"assistant.gateway.operation": operation, "assistant.gateway.model": safe_model},
        ) as span:
            _log.debug("model_request_started", extra=start_extra)
            try:
                yield span, started_at, safe_model
            except AssistantError as exc:
                code = _safe_gateway_error_code(exc.failure.code)
                fail_extra: dict[str, object] = {
                    "operation": operation,
                    "status": "failed",
                    "error_code": code,
                    "duration_ms": elapsed_ms(started_at),
                }
                if safe_model is not None:
                    fail_extra["model"] = safe_model

                _log.warning("model_request_failed", extra=fail_extra)
                set_span_attributes(span, {"assistant.gateway.status": "failed"})
                mark_span_error(span, error_code=code)
                raise
            except asyncio.CancelledError:
                set_span_attributes(span, {"assistant.gateway.status": "cancelled"})
                mark_span_error(span, error_code="cancelled")
                raise
            except Exception:
                set_span_attributes(span, {"assistant.gateway.status": "failed"})
                mark_span_error(span, error_code="gateway_error")
                raise

    async def complete(
        self,
        *,
        messages: Sequence[Object],
        tools: Sequence[Object],
        model: str,
        max_output: int,
        deadline: Deadline,
    ) -> ModelResponse:
        with self._observe_call("chat", model) as (span, started_at, safe_model):
            data: Object = {"model": model, "messages": list(messages), "max_tokens": max_output, "stream": False}
            if tools:
                data["tools"] = list(tools)

            response = parse_chat(await self._post("/v1/chat/completions", data, deadline.limit(90)))
            set_span_attributes(
                span,
                {
                    "assistant.gateway.status": "ok",
                    "assistant.usage.input_tokens": response.usage.input_tokens,
                    "assistant.usage.output_tokens": response.usage.output_tokens,
                },
            )

            extra: dict[str, object] = {
                "operation": "chat",
                "status": "ok",
                "duration_ms": elapsed_ms(started_at),
            }
            if safe_model is not None:
                extra["model"] = safe_model
            if response.usage.input_tokens is not None:
                extra["input_tokens"] = response.usage.input_tokens
            if response.usage.output_tokens is not None:
                extra["output_tokens"] = response.usage.output_tokens
            _log.info("model_request_finished", extra=extra)

            return response

    async def count_tokens(
        self,
        *,
        messages: Sequence[Object],
        tools: Sequence[Object],
        model: str,
        deadline: Deadline,
    ) -> int:
        with self._observe_call("token_count", model) as (span, started_at, safe_model):
            data: Object = {"model": model, "messages": list(messages)}
            if tools:
                data["tools"] = list(tools)

            result = await self._post("/utils/token_counter", data, deadline.limit(15))
            count = result.get("total_tokens")
            if isinstance(count, bool) or not isinstance(count, int) or count <= 0:
                msg = "token_counter_unavailable"
                raise ProtocolError(msg, "Invalid token count response")

            set_span_attributes(span, {"assistant.gateway.status": "ok", "assistant.gateway.token_count": count})
            extra: dict[str, object] = {
                "operation": "token_count",
                "status": "ok",
                "token_count": count,
                "duration_ms": elapsed_ms(started_at),
            }
            if safe_model is not None:
                extra["model"] = safe_model
            _log.info("model_request_finished", extra=extra)
            return count

    async def embed(self, *, text: str, model: str, space: str, deadline: Deadline) -> Embedding:
        with self._observe_call("embedding", model) as (span, started_at, safe_model):
            data = await self._post("/v1/embeddings", {"model": model, "input": [text]}, deadline.limit(15))
            embedding = _parse_embedding(data, space)

            set_span_attributes(span, {"assistant.gateway.status": "ok"})
            extra: dict[str, object] = {
                "operation": "embedding",
                "status": "ok",
                "duration_ms": elapsed_ms(started_at),
            }
            if safe_model is not None:
                extra["model"] = safe_model
            _log.info("model_request_finished", extra=extra)
            return embedding
