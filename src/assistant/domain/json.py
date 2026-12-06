import json
from collections.abc import Iterable
from hashlib import sha256
from math import isfinite

type Json = bool | int | float | str | list[Json] | dict[str, Json] | None
type Object = dict[str, Json]


def text_value(value: str) -> str:
    if "\0" in value:
        msg = "NUL is not allowed in stored text"
        raise ValueError(msg)

    value.encode("utf-8", errors="strict")
    return value


def json_value(value: object, *, depth: int = 0) -> Json:
    if depth > 16:
        msg = "JSON nesting exceeds 16 levels"
        raise ValueError(msg)
    if value is None or isinstance(value, bool):
        return value
    if isinstance(value, str):
        return text_value(value)
    if isinstance(value, (int, float)):
        if isinstance(value, int) and not -(2**63) <= value < 2**63:
            msg = "JSON integer exceeds signed 64-bit range"
            raise ValueError(msg)
        if isinstance(value, float) and not isfinite(value):
            msg = "Non-finite JSON number"
            raise ValueError(msg)
        return value
    if isinstance(value, list):
        return [json_value(item, depth=depth + 1) for item in value]
    if isinstance(value, dict):
        return _json_object(value.items(), depth=depth)

    msg = "Unsupported JSON value"
    raise ValueError(msg)


def _json_object(items: Iterable[tuple[object, object]], *, depth: int) -> Object:
    result: Object = {}
    for key, item in items:
        if not isinstance(key, str):
            msg = "JSON object keys must be strings"
            raise TypeError(msg)
        result[text_value(key)] = json_value(item, depth=depth + 1)

    return result


def object_value(value: object) -> Object:
    result = json_value(value)
    if not isinstance(result, dict):
        msg = "Expected a JSON object"
        raise TypeError(msg)

    return result


def _unique_pairs(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            msg = f"Duplicate JSON key: {key}"
            raise ValueError(msg)
        result[key] = value

    return result


def parse_json(raw: str, *, max_bytes: int) -> Json:
    if len(raw.encode("utf-8")) > max_bytes:
        msg = "JSON byte limit exceeded"
        raise ValueError(msg)

    try:
        decoded: object = json.loads(raw, object_pairs_hook=_unique_pairs)
    except RecursionError as exc:
        msg = "JSON nesting exceeds limit"
        raise ValueError(msg) from exc

    return json_value(decoded)


def encode_json(value: Json) -> str:
    return json.dumps(json_value(value), ensure_ascii=False, allow_nan=False, sort_keys=True, separators=(",", ":"))


def fingerprint(value: Json) -> str:
    return sha256(encode_json(value).encode("utf-8")).hexdigest()
