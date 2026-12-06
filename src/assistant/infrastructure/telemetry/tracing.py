import importlib.metadata
import logging
import os
import threading
from collections.abc import Callable, Sequence
from time import monotonic
from typing import Literal, override

import requests
from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.http import Compression
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import ReadableSpan, SpanProcessor, TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor, SpanExporter, SpanExportResult
from opentelemetry.sdk.trace.sampling import ALWAYS_ON, ParentBased

_log = logging.getLogger(__name__)

_SERVICE_NAME = "barmaley-ai"
_SERVICE_NAMESPACE = "barmaley"
_EXPORT_FAILURE_LOG_INTERVAL_SECONDS = 60.0
_UNSUPPORTED_OTLP_ENV_VARS = (
    "OTEL_EXPORTER_OTLP_HEADERS",
    "OTEL_EXPORTER_OTLP_TRACES_HEADERS",
    "OTEL_EXPORTER_OTLP_CERTIFICATE",
    "OTEL_EXPORTER_OTLP_TRACES_CERTIFICATE",
    "OTEL_EXPORTER_OTLP_CLIENT_KEY",
    "OTEL_EXPORTER_OTLP_TRACES_CLIENT_KEY",
    "OTEL_EXPORTER_OTLP_CLIENT_CERTIFICATE",
    "OTEL_EXPORTER_OTLP_TRACES_CLIENT_CERTIFICATE",
)

type _BoundedOutcome = Literal["ok", "false", "timeout", "error"]

_STATE_LOCK = threading.Lock()
_ACTIVE_HANDLES: list[TracingHandle] = []


def _package_version() -> str | None:
    try:
        return importlib.metadata.version(_SERVICE_NAME)
    except importlib.metadata.PackageNotFoundError:
        return None


def build_resource() -> Resource:
    """Build an explicit OpenTelemetry Resource without reading ambient resource detectors.

    Returns:
        OpenTelemetry Resource with fixed service identity attributes.
    """
    attributes: dict[str, str] = {
        "service.name": _SERVICE_NAME,
        "service.namespace": _SERVICE_NAMESPACE,
    }
    version = _package_version()
    if version is not None:
        attributes["service.version"] = version

    return Resource(attributes=attributes)


def create_tracer_provider(*, span_processor: SpanProcessor) -> TracerProvider:
    """Create a TracerProvider with fixed resource, ParentBased AlwaysOn sampling, and manual lifecycle.

    Returns:
        Configured TracerProvider instance.
    """
    provider = TracerProvider(
        sampler=ParentBased(ALWAYS_ON),
        resource=build_resource(),
        shutdown_on_exit=False,
    )
    provider.add_span_processor(span_processor)
    return provider


def _classify_export_error(exc: BaseException) -> str:
    if isinstance(exc, TimeoutError):
        return "export_timeout"
    if isinstance(exc, OSError):
        return "export_connection_error"

    return "export_error"


class DiagnosticSpanExporter(SpanExporter):
    """Wrap an OTLP SpanExporter to emit rate-limited structured diagnostics without secrets."""

    def __init__(
        self,
        inner: SpanExporter,
        *,
        failure_log_interval: float = _EXPORT_FAILURE_LOG_INTERVAL_SECONDS,
    ) -> None:
        self._inner = inner
        self._failure_log_interval = failure_log_interval
        self._shutting_down = threading.Event()
        self._log_lock = threading.Lock()
        self._last_failure_logged_at: float | None = None

    def begin_shutdown(self) -> None:
        self._shutting_down.set()

    def _note_success(self) -> None:
        with self._log_lock:
            self._last_failure_logged_at = None

    def _log_failure(self, error_code: str) -> None:
        now = monotonic()
        with self._log_lock:
            last = self._last_failure_logged_at
            if last is not None and (now - last) < self._failure_log_interval:
                return
            self._last_failure_logged_at = now

        _log.warning("trace_export_failed", extra={"error_code": error_code})

    @override
    def export(self, spans: Sequence[ReadableSpan]) -> SpanExportResult:
        if self._shutting_down.is_set():
            return SpanExportResult.FAILURE

        try:
            result = self._inner.export(spans)
        except (OSError, TimeoutError, ValueError, RuntimeError) as exc:
            self._log_failure(_classify_export_error(exc))
            return SpanExportResult.FAILURE

        if result is SpanExportResult.SUCCESS:
            self._note_success()
        else:
            self._log_failure("export_failed")

        return result

    @override
    def force_flush(self, timeout_millis: int = 30000) -> bool:
        if self._shutting_down.is_set():
            return False

        return self._inner.force_flush(timeout_millis)

    @override
    def shutdown(self) -> None:
        self._shutting_down.set()
        self._inner.shutdown()


def _run_bounded(action: Callable[[], object], *, timeout_seconds: float, name: str) -> _BoundedOutcome:
    if timeout_seconds <= 0:
        return "timeout"

    outcome: _BoundedOutcome = "ok"

    def target() -> None:
        nonlocal outcome
        try:
            result = action()
        except OSError, TimeoutError, ValueError, RuntimeError:
            outcome = "error"
        else:
            if result is False:
                outcome = "false"

    thread = threading.Thread(target=target, name=name, daemon=True)
    thread.start()
    thread.join(timeout_seconds)
    if thread.is_alive():
        return "timeout"

    return outcome


class TracingHandle:
    """Manage bounded shutdown of the process TracerProvider and OTLP HTTP exporter."""

    def __init__(
        self,
        *,
        provider: TracerProvider | None = None,
        exporter: DiagnosticSpanExporter | None = None,
    ) -> None:
        self._provider = provider
        self._exporter = exporter
        self._lock = threading.Lock()
        self._closed = provider is None

    @property
    def enabled(self) -> bool:
        return self._provider is not None

    @property
    def closed(self) -> bool:
        with self._lock:
            return self._closed

    def shutdown(self, *, timeout_seconds: float = 2.0) -> None:
        """Flush pending spans within a strict time budget and shut down the provider."""
        with self._lock:
            if self._closed:
                return
            self._closed = True
            provider = self._provider
            exporter = self._exporter

        if provider is None:
            return

        budget = max(0.0, timeout_seconds)
        deadline = monotonic() + budget
        flush_budget = min(1.0, budget * 0.5)
        if flush_budget > 0:
            flush_outcome = _run_bounded(
                lambda: provider.force_flush(timeout_millis=max(1, int(flush_budget * 1000))),
                timeout_seconds=flush_budget,
                name="otel-force-flush",
            )
            if flush_outcome == "timeout":
                _log.warning("trace_flush_timeout", extra={"error_code": "trace_flush_timeout"})
            elif flush_outcome == "false":
                _log.warning("trace_flush_failed", extra={"error_code": "trace_flush_failed"})
            elif flush_outcome == "error":
                _log.warning("trace_flush_failed", extra={"error_code": "trace_flush_error"})

        if exporter is not None:
            exporter.begin_shutdown()

        remaining = max(0.0, deadline - monotonic())
        shutdown_outcome = _run_bounded(provider.shutdown, timeout_seconds=remaining, name="otel-shutdown")
        if shutdown_outcome == "timeout":
            _log.warning("trace_shutdown_timeout", extra={"error_code": "trace_shutdown_timeout"})
        elif shutdown_outcome in {"false", "error"}:
            _log.warning("trace_shutdown_failed", extra={"error_code": "trace_shutdown_error"})


def create_otlp_exporter(otlp_endpoint: str) -> OTLPSpanExporter:
    """Create an isolated OTLP/HTTP protobuf SpanExporter with trust_env disabled.

    Returns:
        Configured OTLPSpanExporter using a dedicated non-ambient requests.Session.

    Raises:
        ValueError: If unsupported ambient OTLP exporter environment variables are set.
    """
    if any(os.environ.get(name) for name in _UNSUPPORTED_OTLP_ENV_VARS):
        msg = "Unsupported ambient OTLP exporter environment variables are configured"
        raise ValueError(msg)

    traces_endpoint = f"{otlp_endpoint.rstrip('/')}/v1/traces"
    session = requests.Session()
    session.trust_env = False

    try:
        return OTLPSpanExporter(
            endpoint=traces_endpoint,
            headers={"content-type": "application/x-protobuf"},
            timeout=3.0,
            compression=Compression.NoCompression,
            session=session,
        )
    except BaseException:
        session.close()
        raise


def configure_tracing(otlp_endpoint: str | None) -> TracingHandle:
    """Initialize global OpenTelemetry tracing when an OTLP base endpoint is configured.

    Returns:
        Lifecycle handle for flushing and shutting down the configured provider.
    """
    if otlp_endpoint is None:
        return TracingHandle()

    with _STATE_LOCK:
        if _ACTIVE_HANDLES:
            return _ACTIVE_HANDLES[0]

        raw_exporter = create_otlp_exporter(otlp_endpoint)
        exporter = DiagnosticSpanExporter(raw_exporter)
        processor = BatchSpanProcessor(
            exporter,
            max_queue_size=512,
            schedule_delay_millis=1000,
            max_export_batch_size=128,
            export_timeout_millis=3000,
        )
        provider = create_tracer_provider(span_processor=processor)
        trace.set_tracer_provider(provider)

        handle = TracingHandle(provider=provider, exporter=exporter)
        _ACTIVE_HANDLES.clear()
        _ACTIVE_HANDLES.append(handle)
        return handle
