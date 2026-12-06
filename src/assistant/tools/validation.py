import json
import math
import unicodedata
from collections.abc import Callable
from typing import Any, NoReturn

from ..domain import Json, Obj

MAX_TOOL_ARGUMENT_BYTES = 64 * 1024
MAX_JSON_DEPTH = 16
_MAX_SCHEMA_BYTES = 16 * 1024
_SCHEMA_KEYS = {
    "type",
    "title",
    "description",
    "enum",
    "const",
    "properties",
    "required",
    "additionalProperties",
    "items",
    "minLength",
    "maxLength",
    "minItems",
    "maxItems",
    "minimum",
    "maximum",
    "exclusiveMinimum",
    "exclusiveMaximum",
}
_BIDI_CONTROLS = {
    0x061C,
    0x200E,
    0x200F,
    *range(0x202A, 0x202F),
    *range(0x2066, 0x206A),
}


def parse_json_object(raw: str) -> Obj:
    try:
        raw_bytes = raw.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise ValueError("tool arguments contain invalid Unicode") from exc
    if len(raw_bytes) > MAX_TOOL_ARGUMENT_BYTES:
        raise ValueError("tool arguments exceed the byte limit")

    try:
        decoded: object = json.loads(
            raw,
            object_pairs_hook=_unique_object,
            parse_constant=_reject_non_finite,
        )
    except (ValueError, RecursionError) as exc:
        raise ValueError(f"tool arguments are not valid JSON: {exc}") from exc

    if not isinstance(decoded, dict):
        raise ValueError("tool arguments must be a JSON object")
    normalized = validate_json_value(decoded)
    if not isinstance(normalized, dict):
        raise ValueError("tool arguments must be a JSON object")
    return normalized


def normalize_object_schema(value: object) -> Obj:
    try:
        schema = validate_json_value(value)
    except ValueError as exc:
        raise ValueError(f"MCP tool schema is not valid JSON: {exc}") from exc
    if not isinstance(schema, dict) or schema.get("type") != "object":
        raise ValueError("MCP tool schema must describe a JSON object")

    normalized = _normalize_schema(schema, 0)
    encoded = json.dumps(normalized, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode("utf-8")
    if len(encoded) > _MAX_SCHEMA_BYTES:
        raise ValueError("MCP tool schema exceeds the byte limit")
    return normalized


def validate_tool_arguments(schema: Obj, args: Obj) -> None:
    normalized_schema = normalize_object_schema(schema)
    normalized_args = validate_json_value(args)
    if not isinstance(normalized_args, dict):
        raise ValueError("tool arguments must be a JSON object")
    encoded = json.dumps(normalized_args, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode("utf-8")
    if len(encoded) > MAX_TOOL_ARGUMENT_BYTES:
        raise ValueError("tool arguments exceed the byte limit")
    _validate_value(normalized_args, normalized_schema, "$", 0)


def validate_json_value(value: object, depth: int = 0) -> Json:
    if depth > MAX_JSON_DEPTH:
        raise ValueError("JSON value exceeds the nesting limit")
    if value is None or isinstance(value, (bool, int)):
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError("JSON value contains a non-finite number")
        return value
    if isinstance(value, str):
        _validate_unicode(value)
        return value
    if isinstance(value, list):
        return [validate_json_value(item, depth + 1) for item in value]
    if isinstance(value, dict):
        converted: Obj = {}
        for key, item in value.items():
            if not isinstance(key, str):
                raise ValueError("JSON object keys must be strings")
            _validate_unicode(key)
            converted[key] = validate_json_value(item, depth + 1)
        return converted
    raise ValueError("value is not JSON-compatible")


def _normalize_schema(schema: Obj, depth: int) -> Obj:
    if depth > MAX_JSON_DEPTH:
        raise ValueError("MCP schema exceeds the nesting limit")
    unknown = schema.keys() - _SCHEMA_KEYS
    if unknown:
        raise ValueError(f"MCP schema uses unsupported keyword: {sorted(unknown)[0]}")

    schema_type = schema.get("type")
    if not isinstance(schema_type, str) or schema_type not in {
        "object",
        "array",
        "string",
        "integer",
        "number",
        "boolean",
        "null",
    }:
        raise ValueError("MCP schema has an unsupported or missing type")
    normalized: Obj = {}
    for key in ("type", "title", "description", "enum", "const"):
        if key in schema:
            normalized[key] = schema[key]
    for key in ("title", "description"):
        if key in normalized and not isinstance(normalized[key], str):
            raise ValueError(f"MCP schema {key} must be a string")

    if "enum" in schema:
        enum = schema["enum"]
        if not isinstance(enum, list) or not enum:
            raise ValueError("MCP schema enum must be a non-empty array")
        if any(not _matches_type(item, schema_type) for item in enum):
            raise ValueError("MCP schema enum contains a value of the wrong type")
        normalized["enum"] = enum
    if "const" in schema and not _matches_type(schema["const"], schema_type):
        raise ValueError("MCP schema const has the wrong type")

    if schema_type == "object":
        properties = schema.get("properties", {})
        required = schema.get("required", [])
        additional = schema.get("additionalProperties", False)
        if not isinstance(properties, dict) or not isinstance(required, list):
            raise ValueError("MCP object schema is malformed")
        if additional is not False:
            raise ValueError("MCP object schemas must reject additional properties")
        if any(not isinstance(key, str) for key in required) or len(required) != len(set(required)):
            raise ValueError("MCP object schema required list is malformed")
        if any(key not in properties for key in required):
            raise ValueError("MCP object schema requires an unknown property")
        normalized_properties: Obj = {}
        for name, child in properties.items():
            if not isinstance(name, str) or not isinstance(child, dict):
                raise ValueError("MCP object schema properties are malformed")
            normalized_properties[name] = _normalize_schema(child, depth + 1)
        normalized["properties"] = normalized_properties
        normalized["required"] = required
        normalized["additionalProperties"] = False
    elif schema_type == "array":
        items = schema.get("items")
        if not isinstance(items, dict):
            raise ValueError("MCP array schema must define item constraints")
        normalized["items"] = _normalize_schema(items, depth + 1)

    bound_fields = {
        "string": ("minLength", "maxLength"),
        "array": ("minItems", "maxItems"),
    }.get(schema_type, ())
    for key in bound_fields:
        if key in schema:
            bound = schema[key]
            if isinstance(bound, bool) or not isinstance(bound, int) or bound < 0:
                raise ValueError(f"MCP schema {key} must be a non-negative integer")
            normalized[key] = bound
    if len(bound_fields) == 2:
        minimum, maximum = bound_fields
        minimum_value = normalized.get(minimum)
        maximum_value = normalized.get(maximum)
        if (
            isinstance(minimum_value, int)
            and not isinstance(minimum_value, bool)
            and isinstance(maximum_value, int)
            and not isinstance(maximum_value, bool)
            and minimum_value > maximum_value
        ):
            raise ValueError(f"MCP schema {minimum} exceeds {maximum}")

    numeric_fields = ("minimum", "maximum", "exclusiveMinimum", "exclusiveMaximum")
    if schema_type in {"integer", "number"}:
        for key in numeric_fields:
            if key in schema:
                bound = schema[key]
                if isinstance(bound, bool) or not isinstance(bound, (int, float)):
                    raise ValueError(f"MCP schema {key} must be numeric")
                if isinstance(bound, float) and not math.isfinite(bound):
                    raise ValueError(f"MCP schema {key} must be finite")
                normalized[key] = bound
        lower = normalized.get("exclusiveMinimum", normalized.get("minimum"))
        upper = normalized.get("exclusiveMaximum", normalized.get("maximum"))
        if (
            isinstance(lower, (int, float))
            and not isinstance(lower, bool)
            and isinstance(upper, (int, float))
            and not isinstance(upper, bool)
            and lower > upper
        ):
            raise ValueError("MCP numeric schema has an inverted range")
    elif any(key in schema for key in numeric_fields):
        raise ValueError("MCP numeric constraints require a numeric type")

    return normalized


def _validate_value(value: Json, schema: Obj, path: str, depth: int) -> None:
    if depth > MAX_JSON_DEPTH:
        raise ValueError("tool arguments exceed the nesting limit")
    schema_type = schema.get("type")
    if not isinstance(schema_type, str) or not _matches_type(value, schema_type):
        raise ValueError(f"{path} must be {schema_type}")

    enum = schema.get("enum")
    if enum is not None and (
        not isinstance(enum, list) or not any(type(value) is type(item) and value == item for item in enum)
    ):
        raise ValueError(f"{path} is not an allowed value")
    const = schema.get("const")
    if "const" in schema and (type(value) is not type(const) or value != const):
        raise ValueError(f"{path} does not match the required value")

    if isinstance(value, str):
        _check_bound(value, schema, "minLength", lambda current, bound: current >= bound, path)
        _check_bound(value, schema, "maxLength", lambda current, bound: current <= bound, path)
    elif isinstance(value, list):
        _check_bound(value, schema, "minItems", lambda current, bound: current >= bound, path)
        _check_bound(value, schema, "maxItems", lambda current, bound: current <= bound, path)
        item_schema = schema.get("items")
        if not isinstance(item_schema, dict):
            raise ValueError(f"{path} has no valid item schema")
        for index, item in enumerate(value):
            _validate_value(item, item_schema, f"{path}[{index}]", depth + 1)
    elif isinstance(value, (int, float)) and not isinstance(value, bool):
        if isinstance(value, float) and not math.isfinite(value):
            raise ValueError(f"{path} must be finite")
        for key, comparator in (
            ("minimum", lambda current, bound: current >= bound),
            ("maximum", lambda current, bound: current <= bound),
            ("exclusiveMinimum", lambda current, bound: current > bound),
            ("exclusiveMaximum", lambda current, bound: current < bound),
        ):
            _check_bound(value, schema, key, comparator, path)
    elif isinstance(value, dict):
        properties = schema.get("properties")
        required = schema.get("required")
        if not isinstance(properties, dict) or not isinstance(required, list):
            raise ValueError(f"{path} has an invalid object schema")
        required_names = [key for key in required if isinstance(key, str)]
        if len(required_names) != len(required):
            raise ValueError(f"{path} has an invalid required list")
        missing = [key for key in required_names if key not in value]
        if missing:
            raise ValueError(f"{path} is missing required property {sorted(missing)[0]}")
        extra = value.keys() - properties.keys()
        if extra:
            raise ValueError(f"{path} contains unknown property {sorted(extra)[0]}")
        for key, item in value.items():
            property_schema = properties[key]
            if not isinstance(property_schema, dict):
                raise ValueError(f"{path}.{key} has an invalid schema")
            _validate_value(item, property_schema, f"{path}.{key}", depth + 1)


def _matches_type(value: Json, expected: str) -> bool:
    if expected == "object":
        return isinstance(value, dict)
    if expected == "array":
        return isinstance(value, list)
    if expected == "string":
        return isinstance(value, str)
    if expected == "integer":
        return isinstance(value, int) and not isinstance(value, bool)
    if expected == "number":
        return isinstance(value, (int, float)) and not isinstance(value, bool)
    if expected == "boolean":
        return isinstance(value, bool)
    if expected == "null":
        return value is None
    return False


def _check_bound(
    value: str | list[Json] | int | float,
    schema: Obj,
    key: str,
    compare: Callable[[int | float, int | float], bool],
    path: str,
) -> None:
    if key in schema:
        actual = len(value) if isinstance(value, (str, list)) else value
        bound = schema[key]
        if isinstance(bound, bool) or not isinstance(bound, (int, float)):
            raise ValueError(f"MCP schema {key} is malformed")
        if not compare(actual, bound):
            raise ValueError(f"{path} does not satisfy {key}")


def _validate_unicode(value: str) -> None:
    for char in value:
        codepoint = ord(char)
        category = unicodedata.category(char)
        if (
            (category in {"Cc", "Cs"} and char not in {"\t", "\n", "\r"})
            or (category == "Cf" and codepoint not in {0x200C, 0x200D})
            or codepoint in _BIDI_CONTROLS
            or 0xFDD0 <= codepoint <= 0xFDEF
            or codepoint & 0xFFFF in {0xFFFE, 0xFFFF}
        ):
            raise ValueError("JSON string contains forbidden Unicode")


def _unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"duplicate argument key: {key}")
        result[key] = value
    return result


def _reject_non_finite(value: str) -> NoReturn:
    raise ValueError(f"non-finite JSON number is not allowed: {value}")
