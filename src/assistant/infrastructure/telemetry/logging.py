import json
import logging
import re
import sys
from datetime import UTC, datetime
from math import isfinite
from typing import TextIO, override
from uuid import UUID

from opentelemetry import trace

from assistant.log_context import current_log_context

_LOG_LEVELS: dict[str, int] = {
    "DEBUG": logging.DEBUG,
    "INFO": logging.INFO,
    "WARNING": logging.WARNING,
    "ERROR": logging.ERROR,
    "CRITICAL": logging.CRITICAL,
}

_EVENT_RE = re.compile(r"^[a-z][a-z0-9_]{0,63}$")
_CODE_RE = re.compile(r"^[a-z][a-z0-9_-]{0,63}$")
_TOOL_NAME_RE = re.compile(r"^[A-Za-z0-9_.-]{1,128}$")
_MODEL_RE = re.compile(r"^[^\s\x00-\x1f\x7f]{1,128}$")

_POSITIVE_INT_FIELDS = frozenset({"task_id", "attempt_count", "batch_limit"})
_NON_NEGATIVE_INT_FIELDS = frozenset(
    {"input_tokens", "output_tokens", "token_count", "recovered_count", "enqueued_count", "leftover_count"}
)
_FINITE_NUMBER_FIELDS = frozenset({"duration_ms"})
_UUID_FIELDS = frozenset({"conversation_id", "proposal_id", "delivery_id", "reminder_id"})
_CODE_FIELDS = frozenset({"source", "kind", "status", "error_code", "operation", "cleanup", "effect_status", "service"})
_ALLOWED_FIELDS = (
    _POSITIVE_INT_FIELDS
    | _NON_NEGATIVE_INT_FIELDS
    | _FINITE_NUMBER_FIELDS
    | _UUID_FIELDS
    | _CODE_FIELDS
    | frozenset({"tool_name", "model"})
)


def _format_timestamp(created: float) -> str:
    return datetime.fromtimestamp(created, tz=UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _safe_event_name(record: logging.LogRecord) -> str:
    if type(record.msg) is str and not bool(record.args) and _EVENT_RE.fullmatch(record.msg) is not None:
        return record.msg

    return "invalid_event"


def _sanitize_str_field(key: str, value: object) -> str | None:
    if type(value) is not str:
        return None
    if key in _CODE_FIELDS:
        return value if _CODE_RE.fullmatch(value) is not None else None
    if key == "tool_name":
        return value if _TOOL_NAME_RE.fullmatch(value) is not None else None
    if key == "model":
        return value if _MODEL_RE.fullmatch(value) is not None else None

    return None


def _sanitize_field(key: str, value: object) -> object | None:
    result: object | None = None
    if value is None or key not in _ALLOWED_FIELDS:
        result = None
    elif key in _POSITIVE_INT_FIELDS:
        result = value if type(value) is int and value >= 1 else None
    elif key in _NON_NEGATIVE_INT_FIELDS:
        result = value if type(value) is int and value >= 0 else None
    elif key in _FINITE_NUMBER_FIELDS:
        if not isinstance(value, bool) and isinstance(value, (int, float)) and isfinite(value) and value >= 0:
            result = value
    elif key in _UUID_FIELDS:
        result = str(value) if type(value) is UUID else None
    else:
        result = _sanitize_str_field(key, value)

    return result


def _context_fields() -> dict[str, object]:
    context = current_log_context()
    if context is None:
        return {}

    fields: dict[str, object] = {}
    if context.task_id is not None:
        fields["task_id"] = context.task_id
    if context.conversation_id is not None:
        fields["conversation_id"] = context.conversation_id

    return fields


class JsonFormatter(logging.Formatter):
    """Format allowed application log records as single-line UTC JSON objects."""

    @override
    def format(self, record: logging.LogRecord) -> str:
        fields: dict[str, object] = {
            "timestamp": _format_timestamp(record.created),
            "level": record.levelname,
            "logger": record.name,
            "event": _safe_event_name(record),
        }

        span_context = trace.get_current_span().get_span_context()
        if span_context.is_valid:
            fields["trace_id"] = f"{span_context.trace_id:032x}"
            fields["span_id"] = f"{span_context.span_id:016x}"

        for key, raw_value in _context_fields().items():
            sanitized = _sanitize_field(key, raw_value)
            if sanitized is not None:
                fields[key] = sanitized

        for key in _ALLOWED_FIELDS:
            if key in record.__dict__:
                sanitized = _sanitize_field(key, record.__dict__[key])
                if sanitized is not None:
                    fields[key] = sanitized

        return json.dumps(fields, allow_nan=False, ensure_ascii=False)


def configure_logging(level_name: str, *, stream: TextIO | None = None) -> None:
    """Configure structured JSON logging on stderr for assistant loggers.

    Raises:
        ValueError: If level_name is not a supported standard logging level.
    """
    level = _LOG_LEVELS.get(level_name)
    if level is None:
        msg = "Invalid log level"
        raise ValueError(msg)

    handler = logging.StreamHandler(sys.stderr if stream is None else stream)
    handler.addFilter(logging.Filter("assistant"))
    handler.setFormatter(JsonFormatter())
    handler.setLevel(logging.NOTSET)

    root_logger = logging.getLogger()
    root_logger.handlers.clear()
    root_logger.setLevel(logging.WARNING)
    root_logger.addHandler(handler)

    assistant_logger = logging.getLogger("assistant")
    assistant_logger.handlers.clear()
    assistant_logger.setLevel(level)
    assistant_logger.propagate = True
