from collections.abc import Generator, Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from math import isfinite
from re import compile as compile_regex
from time import monotonic

from opentelemetry import trace
from opentelemetry.trace import Span, Status, StatusCode, Tracer, TracerProvider

type SafeSpanAttribute = str | bool | int | float

_MODEL_RE = compile_regex(r"^[^\s\x00-\x1f\x7f]{1,128}$")
_TEST_TRACER_PROVIDER: ContextVar[TracerProvider | None] = ContextVar("assistant_tracer_provider", default=None)


def elapsed_ms(started_at: float) -> float:
    """Return rounded elapsed milliseconds since a monotonic timestamp.

    Returns:
        Elapsed milliseconds rounded to three decimal places.
    """
    return round((monotonic() - started_at) * 1000, 3)


def sanitize_code(raw: object, allowed: frozenset[str], *, fallback: str) -> str:
    """Return raw only when it belongs to the trusted allowlist of codes.

    Returns:
        Trusted diagnostic code string.
    """
    if type(raw) is str and raw in allowed:
        return raw

    return fallback


def sanitize_model(raw: object) -> str | None:
    """Return a single-line model alias free of control characters, or None.

    Returns:
        Sanitized model alias or None when invalid.
    """
    if type(raw) is str and _MODEL_RE.fullmatch(raw) is not None:
        return raw

    return None


@contextmanager
def use_tracer_provider(provider: TracerProvider) -> Generator[None]:
    """Temporarily bind a TracerProvider in the current context for isolated tests.

    Yields:
        Nothing; restores the previous context provider on exit.
    """
    token = _TEST_TRACER_PROVIDER.set(provider)
    try:
        yield
    finally:
        _TEST_TRACER_PROVIDER.reset(token)


def get_tracer(name: str) -> Tracer:
    """Return an OpenTelemetry tracer using any context-local test provider first.

    Returns:
        Configured or no-op OpenTelemetry Tracer.
    """
    provider = _TEST_TRACER_PROVIDER.get()
    if provider is not None:
        return provider.get_tracer(name)

    return trace.get_tracer(name)


def set_span_attributes(span: Span, attributes: Mapping[str, SafeSpanAttribute | None]) -> None:
    """Set validated scalar attributes on span, skipping None and non-finite floats."""
    for key, value in attributes.items():
        if value is None:
            continue
        if isinstance(value, bool):
            span.set_attribute(key, value)
        elif isinstance(value, float):
            if isfinite(value):
                span.set_attribute(key, value)
        else:
            span.set_attribute(key, value)


def mark_span_error(span: Span, *, error_code: str | None = None) -> None:
    """Mark a span as failed without placing raw exception text in status description."""
    span.set_status(Status(StatusCode.ERROR))
    if error_code is not None:
        span.set_attribute("assistant.error.code", error_code)


@contextmanager
def safe_span(
    tracer: Tracer,
    name: str,
    *,
    attributes: Mapping[str, SafeSpanAttribute | None] | None = None,
) -> Generator[Span]:
    """Start a span with automatic exception recording and status-on-exception disabled.

    Yields:
        Active OpenTelemetry Span.
    """
    with tracer.start_as_current_span(
        name,
        record_exception=False,
        set_status_on_exception=False,
    ) as span:
        if attributes is not None:
            set_span_attributes(span, attributes)
        yield span
