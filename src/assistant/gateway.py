"""Асинхронный клиент LiteLLM Proxy."""

import asyncio
import json
import math

import httpx

from .ports import ChatGateway
from .types import AssistantTurn, Json, Obj, ToolCall


class GatewayError(Exception):
    """Базовая ошибка шлюза."""


class GatewayUnavailable(GatewayError):
    """Сеть, таймаут, 429 или 5xx после всех повторов."""


class GatewayBudget(GatewayError):
    """Бюджет исчерпан; запрос не дошёл до провайдера."""


class GatewayBadRequest(GatewayError):
    """4xx: неверный запрос, ключ или алиас модели. Повторы бессмысленны."""


class GatewayBadResponse(GatewayError):
    """Ответ proxy не соответствует ожидаемой форме."""


_RETRY_STATUSES = {429, 500, 502, 503, 504}


class Gateway(ChatGateway):
    def __init__(
        self,
        base_url: str,
        api_key: str,
        timeout_s: float = 60.0,
        max_retries: int = 2,
        backoff_s: float = 1.0,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        if not base_url.strip():
            raise ValueError("base_url must not be empty")
        if not api_key.strip():
            raise ValueError("api_key must not be empty")
        if timeout_s <= 0:
            raise ValueError("timeout_s must be positive")
        if max_retries < 0:
            raise ValueError("max_retries must not be negative")
        if backoff_s < 0:
            raise ValueError("backoff_s must not be negative")

        self._base_url = base_url.rstrip("/")
        self._api_key = api_key
        self._timeout_s = timeout_s
        self._max_retries = max_retries
        self._backoff_s = backoff_s
        self._client = httpx.AsyncClient(timeout=timeout_s, transport=transport)

    async def complete(
        self,
        *,
        messages: list[Obj],
        tools: list[Obj],
        model: str,
        max_output: int,
    ) -> AssistantTurn:
        if max_output <= 0:
            raise ValueError("max_output must be positive")

        body: Obj = {
            "model": model,
            "messages": messages,
            "tools": tools,
            "max_tokens": max_output,
        }
        data = await self._post("/chat/completions", body)
        return _parse_chat(data)

    async def embed(self, alias: str, texts: list[str]) -> list[list[float]]:
        if not texts:
            return []
        input_values: list[Json] = [text for text in texts]
        data = await self._post("/embeddings", {"model": alias, "input": input_values})
        raw_items = _as_list(data.get("data"), "data")
        indexed_vectors: list[tuple[int, list[float]]] = []
        for position, raw_item in enumerate(raw_items):
            item = _as_object(raw_item, f"data[{position}]")
            index = item.get("index")
            if isinstance(index, bool) or not isinstance(index, int) or index < 0:
                raise GatewayBadResponse(f"data[{position}].index must be a non-negative integer")

            raw_embedding = _as_list(item.get("embedding"), f"data[{position}].embedding")
            vector: list[float] = []
            for component in raw_embedding:
                if isinstance(component, bool) or not isinstance(component, (int, float)):
                    raise GatewayBadResponse(f"data[{position}].embedding must contain only numbers")
                value = float(component)
                if not math.isfinite(value):
                    raise GatewayBadResponse(f"data[{position}].embedding must contain finite numbers")
                vector.append(value)
            indexed_vectors.append((index, vector))

        indexed_vectors.sort(key=lambda item: item[0])
        vectors = [vector for _, vector in indexed_vectors]
        if len(vectors) != len(texts):
            raise GatewayBadResponse("embeddings count does not match input count")
        return vectors

    async def _post(self, path: str, body: Obj) -> Obj:
        url = self._base_url + path
        headers = {"Authorization": f"Bearer {self._api_key}"}
        last_error = "unknown error"
        for attempt in range(self._max_retries + 1):
            try:
                response = await self._client.post(url, json=body, headers=headers)
                response.raise_for_status()
                try:
                    parsed: object = response.json()
                except json.JSONDecodeError as exc:
                    raise GatewayBadResponse(f"invalid JSON from proxy: {exc}") from exc
                json_value = _to_json(parsed, "proxy response")
                return _as_object(json_value, "proxy response")
            except httpx.HTTPStatusError as exc:
                status = exc.response.status_code
                text = exc.response.text[:2000]
                if _is_budget_error(status, text):
                    raise GatewayBudget(text) from exc
                if status in _RETRY_STATUSES:
                    last_error = f"HTTP {status}: {text}"
                else:
                    raise GatewayBadRequest(f"HTTP {status}: {text}") from exc
            except httpx.RequestError as exc:
                last_error = f"network error: {exc}"
            if attempt < self._max_retries:
                await asyncio.sleep(self._backoff_s * (2**attempt))
        raise GatewayUnavailable(last_error)

    async def aclose(self) -> None:
        await self._client.aclose()


def _parse_chat(data: Obj) -> AssistantTurn:
    choices = _as_list(data.get("choices"), "choices")
    if not choices:
        raise GatewayBadResponse("choices must contain at least one item")

    choice = _as_object(choices[0], "choices[0]")
    message = _as_object(choice.get("message"), "choices[0].message")
    text = message.get("content")
    if text is not None and not isinstance(text, str):
        raise GatewayBadResponse("choices[0].message.content must be a string or null")

    raw_calls = message.get("tool_calls", [])
    calls = tuple(
        _parse_tool_call(item, position)
        for position, item in enumerate(_as_list(raw_calls, "choices[0].message.tool_calls"))
    )

    finish_reason = choice.get("finish_reason")
    if not isinstance(finish_reason, str):
        raise GatewayBadResponse("choices[0].finish_reason must be a string")

    raw_usage = data.get("usage")
    usage = {} if raw_usage is None else _as_object(raw_usage, "usage")
    return AssistantTurn(
        text=text,
        calls=calls,
        finish_reason=finish_reason,
        input_tokens=_int_or_none(usage.get("prompt_tokens")),
        output_tokens=_int_or_none(usage.get("completion_tokens")),
    )


def _parse_tool_call(value: Json, position: int) -> ToolCall:
    label = f"choices[0].message.tool_calls[{position}]"
    call = _as_object(value, label)
    if call.get("type") != "function":
        raise GatewayBadResponse(f"{label}.type must be 'function'")

    call_id = call.get("id")
    if not isinstance(call_id, str) or not call_id:
        raise GatewayBadResponse(f"{label}.id must be a non-empty string")

    function = _as_object(call.get("function"), f"{label}.function")
    name = function.get("name")
    arguments = function.get("arguments")
    if not isinstance(name, str) or not name:
        raise GatewayBadResponse(f"{label}.function.name must be a non-empty string")
    if not isinstance(arguments, str):
        raise GatewayBadResponse(f"{label}.function.arguments must be a string")
    return ToolCall(id=call_id, name=name, arguments=arguments)


def _to_json(value: object, label: str) -> Json:
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    if isinstance(value, list):
        return [_to_json(item, label) for item in value]
    if isinstance(value, dict):
        result: Obj = {}
        for key, item in value.items():
            if not isinstance(key, str):
                raise GatewayBadResponse(f"{label} object keys must be strings")
            result[key] = _to_json(item, label)
        return result
    raise GatewayBadResponse(f"{label} contains a non-JSON value")


def _as_object(value: Json, label: str) -> Obj:
    if not isinstance(value, dict):
        raise GatewayBadResponse(f"{label} must be an object")
    return value


def _as_list(value: Json, label: str) -> list[Json]:
    if not isinstance(value, list):
        raise GatewayBadResponse(f"{label} must be a list")
    return value


def _int_or_none(value: Json) -> int | None:
    if isinstance(value, bool) or not isinstance(value, int):
        return None
    return value


def _is_budget_error(status: int, text: str) -> bool:
    return status in (400, 429) and "budget" in text.lower()
