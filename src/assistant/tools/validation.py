import json
import math
import operator
import unicodedata
from collections.abc import Callable
from typing import NoReturn

from assistant.domain.json import Json
from assistant.domain.json import Object as Obj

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
        msg = "tool arguments contain invalid Unicode"
        raise ValueError(msg) from exc
    if len(raw_bytes) > MAX_TOOL_ARGUMENT_BYTES:
        msg = "tool arguments exceed the byte limit"
        raise ValueError(msg)

    try:
        decoded: object = json.loads(
            raw,
            object_pairs_hook=_unique_object,
            parse_constant=_reject_non_finite,
        )
    except (ValueError, RecursionError) as exc:
        msg = f"tool arguments are not valid JSON: {exc}"
        raise ValueError(msg) from exc

    if not isinstance(decoded, dict):
        msg = "tool arguments must be a JSON object"
        raise ValueError(msg)
    normalized = validate_json_value(decoded)
    if not isinstance(normalized, dict):
        msg = "tool arguments must be a JSON object"
        raise ValueError(msg)
    return normalized


def normalize_object_schema(value: object) -> Obj:
    try:
        schema = validate_json_value(value)
    except ValueError as exc:
        msg = f"MCP tool schema is not valid JSON: {exc}"
        raise ValueError(msg) from exc
    if not isinstance(schema, dict) or schema.get("type") != "object":
        msg = "MCP tool schema must describe a JSON object"
        raise ValueError(msg)

    if "$schema" in schema:
        dialect = schema.pop("$schema")
        if dialect not in {
            "https://json-schema.org/draft/2020-12/schema",
            "http://json-schema.org/draft-07/schema#",
        }:
            msg = "MCP schema uses an unsupported dialect"
            raise ValueError(msg)

    normalized = _normalize_schema(schema, 0)
    encoded = json.dumps(normalized, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode("utf-8")
    if len(encoded) > _MAX_SCHEMA_BYTES:
        msg = "MCP tool schema exceeds the byte limit"
        raise ValueError(msg)
    return normalized


def validate_tool_arguments(schema: Obj, args: Obj) -> None:
    normalized_schema = normalize_object_schema(schema)
    normalized_args = validate_json_value(args)
    if not isinstance(normalized_args, dict):
        msg = "tool arguments must be a JSON object"
        raise ValueError(msg)
    encoded = json.dumps(normalized_args, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode("utf-8")
    if len(encoded) > MAX_TOOL_ARGUMENT_BYTES:
        msg = "tool arguments exceed the byte limit"
        raise ValueError(msg)
    _validate_value(normalized_args, normalized_schema, "$", 0)


def validate_json_value(value: object, depth: int = 0) -> Json:
    if depth > MAX_JSON_DEPTH:
        msg = "JSON value exceeds the nesting limit"
        raise ValueError(msg)
    if value is None or isinstance(value, (bool, int)):
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            msg = "JSON value contains a non-finite number"
            raise ValueError(msg)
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
                msg = "JSON object keys must be strings"
                raise ValueError(msg)
            _validate_unicode(key)
            converted[key] = validate_json_value(item, depth + 1)
        return converted
    msg = "value is not JSON-compatible"
    raise ValueError(msg)


def _normalize_schema(schema: Obj, depth: int) -> Obj:
    if depth > MAX_JSON_DEPTH:
        msg = "MCP schema exceeds the nesting limit"
        raise ValueError(msg)
    unknown = schema.keys() - _SCHEMA_KEYS
    if unknown:
        msg = f"MCP schema uses unsupported keyword: {min(unknown)}"
        raise ValueError(msg)

    schema_type = _schema_type(schema)
    normalized: Obj = {"type": schema_type}
    _normalize_metadata(schema, schema_type, normalized)
    if schema_type == "object":
        normalized.update(_normalize_object_schema(schema, depth))
    elif schema_type == "array":
        normalized["items"] = _normalize_array_schema(schema, depth)
    normalized.update(_normalize_size_bounds(schema, schema_type))
    normalized.update(_normalize_numeric_bounds(schema, schema_type))
    return normalized


def _schema_type(schema: Obj) -> str:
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
        msg = "MCP schema has an unsupported or missing type"
        raise ValueError(msg)
    return schema_type


def _normalize_metadata(schema: Obj, schema_type: str, normalized: Obj) -> None:
    for key in ("title", "description", "enum", "const"):
        if key in schema:
            normalized[key] = schema[key]
    for key in ("title", "description"):
        if key in normalized and not isinstance(normalized[key], str):
            msg = f"MCP schema {key} must be a string"
            raise ValueError(msg)
    if "enum" in schema:
        enum = schema["enum"]
        if not isinstance(enum, list) or not enum:
            msg = "MCP schema enum must be a non-empty array"
            raise ValueError(msg)
        if any(not _matches_type(item, schema_type) for item in enum):
            msg = "MCP schema enum contains a value of the wrong type"
            raise ValueError(msg)
        normalized["enum"] = enum
    if "const" in schema and not _matches_type(schema["const"], schema_type):
        msg = "MCP schema const has the wrong type"
        raise ValueError(msg)


def _normalize_object_schema(schema: Obj, depth: int) -> Obj:
    properties = schema.get("properties", {})
    required = schema.get("required", [])
    if not isinstance(properties, dict) or not isinstance(required, list):
        msg = "MCP object schema is malformed"
        raise ValueError(msg)
    if schema.get("additionalProperties", False) is not False:
        msg = "MCP object schemas must reject additional properties"
        raise ValueError(msg)
    if any(not isinstance(key, str) for key in required) or len(required) != len(set(required)):
        msg = "MCP object schema required list is malformed"
        raise ValueError(msg)
    if any(key not in properties for key in required):
        msg = "MCP object schema requires an unknown property"
        raise ValueError(msg)

    normalized_properties: Obj = {}
    for name, child in properties.items():
        if not isinstance(name, str) or not isinstance(child, dict):
            msg = "MCP object schema properties are malformed"
            raise ValueError(msg)
        normalized_properties[name] = _normalize_schema(child, depth + 1)
    return {
        "properties": normalized_properties,
        "required": required,
        "additionalProperties": False,
    }


def _normalize_array_schema(schema: Obj, depth: int) -> Obj:
    items = schema.get("items")
    if not isinstance(items, dict):
        msg = "MCP array schema must define item constraints"
        raise ValueError(msg)
    return _normalize_schema(items, depth + 1)


def _normalize_size_bounds(schema: Obj, schema_type: str) -> Obj:
    bound_fields = {
        "string": ("minLength", "maxLength"),
        "array": ("minItems", "maxItems"),
    }.get(schema_type, ())
    normalized: Obj = {}
    for key in bound_fields:
        if key in schema:
            bound = schema[key]
            if isinstance(bound, bool) or not isinstance(bound, int) or bound < 0:
                msg = f"MCP schema {key} must be a non-negative integer"
                raise ValueError(msg)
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
            msg = f"MCP schema {minimum} exceeds {maximum}"
            raise ValueError(msg)
    return normalized


def _normalize_numeric_bounds(schema: Obj, schema_type: str) -> Obj:
    numeric_fields = ("minimum", "maximum", "exclusiveMinimum", "exclusiveMaximum")
    normalized: Obj = {}
    if schema_type in {"integer", "number"}:
        for key in numeric_fields:
            if key in schema:
                bound = schema[key]
                if isinstance(bound, bool) or not isinstance(bound, (int, float)):
                    msg = f"MCP schema {key} must be numeric"
                    raise ValueError(msg)
                if isinstance(bound, float) and not math.isfinite(bound):
                    msg = f"MCP schema {key} must be finite"
                    raise ValueError(msg)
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
            msg = "MCP numeric schema has an inverted range"
            raise ValueError(msg)
    elif any(key in schema for key in numeric_fields):
        msg = "MCP numeric constraints require a numeric type"
        raise ValueError(msg)
    return normalized


def _validate_value(value: Json, schema: Obj, path: str, depth: int) -> None:
    if depth > MAX_JSON_DEPTH:
        msg = "tool arguments exceed the nesting limit"
        raise ValueError(msg)
    schema_type = schema.get("type")
    if not isinstance(schema_type, str) or not _matches_type(value, schema_type):
        msg = f"{path} must be {schema_type}"
        raise ValueError(msg)

    _validate_enum_const(value, schema, path)
    if isinstance(value, str):
        _validate_string(value, schema, path)
    elif isinstance(value, list):
        _validate_array(value, schema, path, depth)
    elif isinstance(value, (int, float)) and not isinstance(value, bool):
        _validate_number(value, schema, path)
    elif isinstance(value, dict):
        _validate_object(value, schema, path, depth)


def _validate_enum_const(value: Json, schema: Obj, path: str) -> None:
    enum = schema.get("enum")
    if enum is not None and (
        not isinstance(enum, list) or not any(type(value) is type(item) and value == item for item in enum)
    ):
        msg = f"{path} is not an allowed value"
        raise ValueError(msg)
    const = schema.get("const")
    if "const" in schema and (type(value) is not type(const) or value != const):
        msg = f"{path} does not match the required value"
        raise ValueError(msg)


def _validate_string(value: str, schema: Obj, path: str) -> None:
    _check_bound(value, schema, "minLength", operator.ge, path)
    _check_bound(value, schema, "maxLength", operator.le, path)


def _validate_array(value: list[Json], schema: Obj, path: str, depth: int) -> None:
    _check_bound(value, schema, "minItems", operator.ge, path)
    _check_bound(value, schema, "maxItems", operator.le, path)
    item_schema = schema.get("items")
    if not isinstance(item_schema, dict):
        msg = f"{path} has no valid item schema"
        raise ValueError(msg)
    for index, item in enumerate(value):
        _validate_value(item, item_schema, f"{path}[{index}]", depth + 1)


def _validate_number(value: float, schema: Obj, path: str) -> None:
    if isinstance(value, float) and not math.isfinite(value):
        msg = f"{path} must be finite"
        raise ValueError(msg)
    for key, comparator in (
        ("minimum", operator.ge),
        ("maximum", operator.le),
        ("exclusiveMinimum", operator.gt),
        ("exclusiveMaximum", operator.lt),
    ):
        _check_bound(value, schema, key, comparator, path)


def _validate_object(value: Obj, schema: Obj, path: str, depth: int) -> None:
    properties = schema.get("properties")
    required = schema.get("required")
    if not isinstance(properties, dict) or not isinstance(required, list):
        msg = f"{path} has an invalid object schema"
        raise ValueError(msg)
    required_names = [key for key in required if isinstance(key, str)]
    if len(required_names) != len(required):
        msg = f"{path} has an invalid required list"
        raise ValueError(msg)
    missing = [key for key in required_names if key not in value]
    if missing:
        msg = f"{path} is missing required property {min(missing)}"
        raise ValueError(msg)
    extra = value.keys() - properties.keys()
    if extra:
        msg = f"{path} contains unknown property {min(extra)}"
        raise ValueError(msg)
    for key, item in value.items():
        property_schema = properties[key]
        if not isinstance(property_schema, dict):
            msg = f"{path}.{key} has an invalid schema"
            raise ValueError(msg)
        _validate_value(item, property_schema, f"{path}.{key}", depth + 1)


def _matches_type(value: Json, expected: str) -> bool:
    if expected in {"integer", "number"}:
        return (
            isinstance(value, (int, float))
            and not isinstance(value, bool)
            and (expected == "number" or isinstance(value, int))
        )
    return {
        "object": isinstance(value, dict),
        "array": isinstance(value, list),
        "string": isinstance(value, str),
        "boolean": isinstance(value, bool),
        "null": value is None,
    }.get(expected, False)


def _check_bound(
    value: str | list[Json] | float,
    schema: Obj,
    key: str,
    compare: Callable[[int | float, int | float], bool],
    path: str,
) -> None:
    if key in schema:
        actual = len(value) if isinstance(value, (str, list)) else value
        bound = schema[key]
        if isinstance(bound, bool) or not isinstance(bound, (int, float)):
            msg = f"MCP schema {key} is malformed"
            raise ValueError(msg)
        if not compare(actual, bound):
            msg = f"{path} does not satisfy {key}"
            raise ValueError(msg)


def _validate_unicode(value: str) -> None:
    for char in value:
        codepoint = ord(char)
        category = unicodedata.category(char)
        if any(
            (
                (category in {"Cc", "Cs"} and char not in {"\t", "\n", "\r"}),
                category == "Cf" and codepoint not in {0x200C, 0x200D},
                codepoint in _BIDI_CONTROLS,
                0xFDD0 <= codepoint <= 0xFDEF,
                codepoint & 0xFFFF in {0xFFFE, 0xFFFF},
            )
        ):
            msg = "JSON string contains forbidden Unicode"
            raise ValueError(msg)


def _unique_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            msg = f"duplicate argument key: {key}"
            raise ValueError(msg)
        result[key] = value
    return result


def _reject_non_finite(value: str) -> NoReturn:
    msg = f"non-finite JSON number is not allowed: {value}"
    raise ValueError(msg)
