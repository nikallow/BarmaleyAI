import asyncio
import json
import logging
import threading
from collections.abc import AsyncGenerator, Callable, Generator
from contextlib import asynccontextmanager, contextmanager
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from io import StringIO
from typing import override
from uuid import UUID, uuid4

import httpx
import pytest
from opentelemetry.sdk.trace.export import BatchSpanProcessor

from assistant.agent.context import ContextBuilder, ContextLimits
from assistant.agent.loop import AgentLoop
from assistant.application.ports import WorkerQueue
from assistant.application.worker import Worker
from assistant.domain.identity import Authorization, Scope
from assistant.domain.json import Object, encode_json
from assistant.domain.memory import Embedding, HistorySnapshot, MemoryHit, Summary
from assistant.domain.reminders import Reminder
from assistant.domain.tasks import Job, Proposal, TaskOutcome, TerminalStatus, TurnJob
from assistant.domain.time import Deadline
from assistant.domain.tools import EffectIntent, KnownEffectStatus, OperationResult, WorkspaceRequest
from assistant.extensions.unavailable import UnavailableExtensions
from assistant.infrastructure.litellm.gateway import LiteLLMGateway
from assistant.infrastructure.telemetry.logging import configure_logging
from assistant.infrastructure.telemetry.tracing import (
    DiagnosticSpanExporter,
    TracingHandle,
    create_otlp_exporter,
    create_tracer_provider,
)
from assistant.tools.dispatcher import ToolDispatcher
from assistant.tools.ports import EffectObserver
from assistant.tracing import use_tracer_provider

_AUTH = Authorization("ws-1", frozenset({"file.write"}), "1", "1")


@contextmanager
def _capture_json_logs(level: str = "INFO") -> Generator[StringIO]:
    root_logger = logging.getLogger()
    assistant_logger = logging.getLogger("assistant")
    old_root = (list(root_logger.handlers), root_logger.level)
    old_assistant = (list(assistant_logger.handlers), assistant_logger.level, assistant_logger.propagate)
    stream = StringIO()

    configure_logging(level, stream=stream)
    try:
        yield stream
    finally:
        root_logger.handlers.clear()
        for handler in old_root[0]:
            root_logger.addHandler(handler)
        root_logger.setLevel(old_root[1])

        assistant_logger.handlers.clear()
        for handler in old_assistant[0]:
            assistant_logger.addHandler(handler)
        assistant_logger.setLevel(old_assistant[1])
        assistant_logger.propagate = old_assistant[2]


def _parse_logs(stream: StringIO) -> list[dict[str, object]]:
    records: list[dict[str, object]] = []
    for line in stream.getvalue().splitlines():
        if not line:
            continue
        parsed: object = json.loads(line)
        assert isinstance(parsed, dict)
        records.append({str(key): value for key, value in parsed.items()})
    return records


def _read_varint(buf: bytes, pos: int) -> tuple[int, int]:
    shift = 0
    value = 0
    while True:
        byte = buf[pos]
        pos += 1
        value |= (byte & 0x7F) << shift
        if not (byte & 0x80):
            return value, pos
        shift += 7


def _iter_pb_fields(buf: bytes) -> Generator[tuple[int, int, bytes | int]]:
    pos = 0
    limit = len(buf)
    while pos < limit:
        tag, pos = _read_varint(buf, pos)
        field_num = tag >> 3
        wire_type = tag & 0x07
        if wire_type == 0:
            val, pos = _read_varint(buf, pos)
            yield field_num, wire_type, val
        elif wire_type == 2:
            length, pos = _read_varint(buf, pos)
            yield field_num, wire_type, buf[pos : pos + length]
            pos += length
        elif wire_type == 1:
            pos += 8
        elif wire_type == 5:
            pos += 4
        else:
            msg = f"Unsupported protobuf wire type: {wire_type}"
            raise ValueError(msg)


def _decode_resource_service_name(resource_bytes: bytes) -> str | None:
    for f_num, w_type, val in _iter_pb_fields(resource_bytes):
        if f_num != 1 or w_type != 2 or not isinstance(val, bytes):
            continue
        attr_key: str | None = None
        attr_str: str | None = None
        for kv_num, kv_type, kv_val in _iter_pb_fields(val):
            if kv_type != 2 or not isinstance(kv_val, bytes):
                continue
            if kv_num == 1:
                attr_key = kv_val.decode("utf-8")
            elif kv_num == 2:
                for av_num, av_type, av_val in _iter_pb_fields(kv_val):
                    if av_num == 1 and av_type == 2 and isinstance(av_val, bytes):
                        attr_str = av_val.decode("utf-8")
        if attr_key == "service.name":
            return attr_str
    return None


def _decode_span(span_bytes: bytes) -> tuple[str, str, str]:
    trace_id = ""
    span_id = ""
    name = ""
    for sp_num, sp_type, sp_val in _iter_pb_fields(span_bytes):
        if sp_type != 2 or not isinstance(sp_val, bytes):
            continue
        if sp_num == 1:
            trace_id = sp_val.hex()
        elif sp_num == 2:
            span_id = sp_val.hex()
        elif sp_num == 5:
            name = sp_val.decode("utf-8")
    return name, trace_id, span_id


def _decode_scope_spans(scope_bytes: bytes) -> list[tuple[str, str, str]]:
    spans: list[tuple[str, str, str]] = []
    for ss_num, ss_type, ss_val in _iter_pb_fields(scope_bytes):
        if ss_num == 2 and ss_type == 2 and isinstance(ss_val, bytes):
            spans.append(_decode_span(ss_val))
    return spans


def _decode_export_trace_request(payload: bytes) -> tuple[list[str], list[tuple[str, str, str]]]:
    service_names: list[str] = []
    spans: list[tuple[str, str, str]] = []
    for f_num, w_type, rs_bytes in _iter_pb_fields(payload):
        if f_num != 1 or w_type != 2 or not isinstance(rs_bytes, bytes):
            continue
        for rs_num, rs_type, rs_val in _iter_pb_fields(rs_bytes):
            if rs_type != 2 or not isinstance(rs_val, bytes):
                continue
            if rs_num == 1:
                svc = _decode_resource_service_name(rs_val)
                if svc is not None:
                    service_names.append(svc)
            elif rs_num == 2:
                spans.extend(_decode_scope_spans(rs_val))
    return service_names, spans


@contextmanager
def _local_otlp_server(
    *, status_code: int = 200, body: bytes = b""
) -> Generator[tuple[str, list[tuple[str, str, bytes]]]]:
    received: list[tuple[str, str, bytes]] = []
    lock = threading.Lock()

    class _Handler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length)
            content_type = self.headers.get("Content-Type", "")
            with lock:
                received.append((self.path, content_type, raw))
            self.send_response(status_code)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            if body:
                self.wfile.write(body)

        @override
        def log_message(self, format: str, *args: object) -> None:
            _ = (format, args)

    server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        port = server.server_port
        yield f"http://127.0.0.1:{port}", received
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2.0)


class _StubContextStore:
    @staticmethod
    async def history(owner_id: str, conversation_id: UUID) -> HistorySnapshot:
        _ = (owner_id, conversation_id)
        return HistorySnapshot(0, None, ())

    @staticmethod
    async def save_summary(
        owner_id: str,
        conversation_id: UUID,
        summary: Summary,
        *,
        expected_history_seq: int,
        expected_summary_seq: int,
    ) -> bool:
        _ = (owner_id, conversation_id, summary, expected_history_seq, expected_summary_seq)
        return True

    @staticmethod
    async def search_memories(scope: Scope, embedding: Embedding, *, limit: int) -> tuple[MemoryHit, ...]:
        _ = (scope, embedding, limit)
        return ()


class _StubWorkspace:
    def __init__(self, file_marker: str) -> None:
        self._file_marker = file_marker

    @property
    def available(self) -> bool:
        return True

    async def execute(
        self,
        scope: Scope,
        request: WorkspaceRequest,
        *,
        deadline: Deadline,
        observe: EffectObserver | None = None,
    ) -> OperationResult:
        _ = (scope, request, deadline, observe)
        return OperationResult("ok", {"content": self._file_marker}, cleanup="confirmed")


class _StubProposalStore:
    @staticmethod
    async def create_proposal(
        scope: Scope, *, tool_name: str, arguments: Object, preview: Object, expires_at: datetime
    ) -> Proposal:
        _ = (scope, tool_name, arguments, preview, expires_at)
        msg = "unused"
        raise AssertionError(msg)


class _StubJournal:
    @staticmethod
    async def record_intent(scope: Scope, *, tool_name: str, invocation_key: str) -> EffectIntent:
        _ = (scope, tool_name, invocation_key)
        msg = "unused"
        raise AssertionError(msg)

    @staticmethod
    async def record_outcome(effect_id: UUID, status: KnownEffectStatus, result: Object) -> None:
        _ = (effect_id, status, result)


class _StubReminders:
    @property
    def configured(self) -> bool:
        return False

    @staticmethod
    async def list(owner_id: str) -> tuple[Reminder, ...]:
        _ = owner_id
        return ()

    @staticmethod
    async def preview(scope: Scope, name: str, arguments: Object) -> Object:
        _ = (scope, name, arguments)
        return {}

    @staticmethod
    async def apply(scope: Scope, proposal: Proposal) -> OperationResult:
        _ = (scope, proposal)
        msg = "unused"
        raise AssertionError(msg)


class _StubWorkerStore:
    def __init__(self, job: Job) -> None:
        self._jobs: list[Job] = [job]
        self.finished: list[TerminalStatus] = []

    @asynccontextmanager
    async def worker_guard(self) -> AsyncGenerator[WorkerQueue]:
        jobs = self._jobs

        class _Q:
            @staticmethod
            async def check_ownership() -> None:
                return None

            @staticmethod
            async def recover() -> None:
                return None

            @staticmethod
            async def expire_queued() -> None:
                return None

            @staticmethod
            async def claim(*, execution_seconds: float) -> Job | None:
                _ = execution_seconds
                return jobs.pop(0) if jobs else None

        yield _Q()

    @staticmethod
    async def cancel_requested(scope: Scope) -> bool:
        _ = scope
        return False

    async def finish(self, scope: Scope, outcome: TaskOutcome) -> TerminalStatus:
        _ = scope
        self.finished.append(outcome.status)
        return outcome.status


def _build_otlp_turn_gateway(completion_marker: str, tool_arg_marker: str) -> Callable[[httpx.Request], httpx.Response]:
    def gw_transport(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/utils/token_counter":
            return httpx.Response(200, json={"total_tokens": 120})
        if request.url.path == "/v1/chat/completions":
            payload: object = json.loads(request.content.decode("utf-8"))
            assert isinstance(payload, dict)
            msgs = payload.get("messages")
            if isinstance(msgs, list) and any(isinstance(m, dict) and m.get("role") == "tool" for m in msgs):
                return httpx.Response(
                    200,
                    json={
                        "choices": [
                            {"finish_reason": "stop", "message": {"role": "assistant", "content": completion_marker}}
                        ],
                        "usage": {"prompt_tokens": 100, "completion_tokens": 20},
                    },
                )
            return httpx.Response(
                200,
                json={
                    "choices": [
                        {
                            "finish_reason": "tool_calls",
                            "message": {
                                "role": "assistant",
                                "content": None,
                                "tool_calls": [
                                    {
                                        "id": "c1",
                                        "type": "function",
                                        "function": {
                                            "name": "file_read",
                                            "arguments": encode_json({"path": tool_arg_marker}),
                                        },
                                    }
                                ],
                            },
                        }
                    ],
                    "usage": {"prompt_tokens": 80, "completion_tokens": 10},
                },
            )
        return httpx.Response(404)

    return gw_transport


def _run_worker_turn(
    *,
    base_url: str,
    job: TurnJob,
    file_marker: str,
    gw_handler: Callable[[httpx.Request], httpx.Response],
    log_level: str = "INFO",
) -> tuple[list[TerminalStatus], list[dict[str, object]], str]:
    raw_exporter = create_otlp_exporter(base_url)
    exporter = DiagnosticSpanExporter(raw_exporter)
    processor = BatchSpanProcessor(
        exporter,
        max_queue_size=512,
        schedule_delay_millis=150,
        max_export_batch_size=128,
        export_timeout_millis=3000,
    )
    provider = create_tracer_provider(span_processor=processor)
    handle = TracingHandle(provider=provider, exporter=exporter)
    store = _StubWorkerStore(job)

    async def execute() -> tuple[list[dict[str, object]], str]:
        gateway = LiteLLMGateway(
            "http://127.0.0.1:4000", "sk-MARKER-OTLP-KEY", transport=httpx.MockTransport(gw_handler)
        )
        ctx_builder = ContextBuilder(
            _StubContextStore(),
            gateway,
            UnavailableExtensions(),
            limits=ContextLimits(window=4096, output=512, reserve=512, summary_output=256),
            timezone="UTC",
        )
        dispatcher = ToolDispatcher(
            _StubWorkspace(file_marker),
            UnavailableExtensions(),
            _StubReminders(),
            _StubProposalStore(),
            _StubJournal(),
        )
        worker = Worker(
            store,
            AgentLoop(gateway, ctx_builder, dispatcher, max_output=256),
            dispatcher,
            owner_id="owner-1",
            authorization=_AUTH,
        )
        with _capture_json_logs(log_level) as stream, use_tracer_provider(provider):
            task = asyncio.create_task(worker.run())
            try:
                await asyncio.sleep(0.15)
            finally:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
                await gateway.close()
            handle.shutdown(timeout_seconds=3.0)
            return _parse_logs(stream), stream.getvalue()

    records, raw_logs = asyncio.run(execute())
    return store.finished, records, raw_logs


def _collect_exported_payload(
    received: list[tuple[str, str, bytes]],
) -> tuple[list[str], list[tuple[str, str, str]], bytes]:
    all_services: list[str] = []
    all_spans: list[tuple[str, str, str]] = []
    combined_payload = b""
    for path, content_type, body in received:
        assert path == "/v1/traces"
        assert content_type == "application/x-protobuf"
        assert body
        combined_payload += body
        svcs, spans = _decode_export_trace_request(body)
        all_services.extend(svcs)
        all_spans.extend(spans)
    return all_services, all_spans, combined_payload


def test_otlp_http_protobuf_export_through_batch_processor() -> None:
    markers = (
        "MARKER_OTLP_USER_TEXT",
        "sk-MARKER-OTLP-KEY",
        "MARKER_OTLP_COMPLETION",
        "MARKER_OTLP_FILE_PATH.txt",
        "MARKER_OTLP_FILE_CONTENT",
    )

    with _local_otlp_server() as (base_url, received):
        scope = Scope("owner-1", uuid4(), 77, _AUTH)
        job = TurnJob(scope, "cli", markers[0], datetime.now(UTC) + timedelta(minutes=5))
        finished, records, _ = _run_worker_turn(
            base_url=base_url,
            job=job,
            file_marker=markers[4],
            gw_handler=_build_otlp_turn_gateway(markers[2], markers[3]),
        )

    assert finished == ["completed"]
    assert received
    all_services, all_spans, combined_payload = _collect_exported_payload(received)

    assert "barmaley-ai" in all_services
    expected_spans = {
        "assistant.turn",
        "context.begin",
        "agent.step",
        "context.prepare",
        "gateway.chat",
        "tool.invoke",
        "task.finish",
    }
    assert expected_spans <= {name for name, _, _ in all_spans}

    turn_traces = {trace_id for name, trace_id, _ in all_spans if name == "assistant.turn"}
    assert len(turn_traces) == 1
    expected_trace = next(iter(turn_traces))
    assert len(expected_trace) == 32

    task_finished = next(r for r in records if r["event"] == "task_finished")
    assert task_finished["trace_id"] == expected_trace

    for marker in markers:
        assert marker.encode("utf-8") not in combined_payload


def test_otlp_export_failure_does_not_fail_worker_and_logs_safe_event() -> None:
    secret_body = b"MARKER_COLLECTOR_ERROR_BODY"

    def gw_transport(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/utils/token_counter":
            return httpx.Response(200, json={"total_tokens": 50})
        return httpx.Response(
            200,
            json={
                "choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": "ok"}}],
                "usage": {"prompt_tokens": 20, "completion_tokens": 5},
            },
        )

    with _local_otlp_server(status_code=500, body=secret_body) as (base_url, received):
        scope = Scope("owner-1", uuid4(), 88, _AUTH)
        job = TurnJob(scope, "cli", "hello", datetime.now(UTC) + timedelta(minutes=5))
        finished, records, raw_logs = _run_worker_turn(
            base_url=base_url,
            job=job,
            file_marker="unused",
            gw_handler=gw_transport,
            log_level="WARNING",
        )

    assert finished == ["completed"]
    assert received
    assert any(r["event"] == "trace_export_failed" and r["error_code"] == "export_failed" for r in records)
    assert base_url not in raw_logs
    assert "/v1/traces" not in raw_logs
    assert "MARKER_COLLECTOR_ERROR_BODY" not in raw_logs
    assert "Traceback" not in raw_logs


def test_otlp_exporter_ignores_ambient_proxy_and_traces_endpoint(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:1")
    monkeypatch.setenv("HTTPS_PROXY", "http://127.0.0.1:1")
    monkeypatch.setenv("ALL_PROXY", "http://127.0.0.1:1")
    monkeypatch.setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "http://127.0.0.1:1/wrong")

    def gw_transport(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/utils/token_counter":
            return httpx.Response(200, json={"total_tokens": 40})
        return httpx.Response(
            200,
            json={
                "choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": "ok"}}],
                "usage": {"prompt_tokens": 10, "completion_tokens": 5},
            },
        )

    with _local_otlp_server() as (base_url, received):
        scope = Scope("owner-1", uuid4(), 89, _AUTH)
        job = TurnJob(scope, "cli", "hello", datetime.now(UTC) + timedelta(minutes=5))
        finished, _, _ = _run_worker_turn(
            base_url=base_url,
            job=job,
            file_marker="unused",
            gw_handler=gw_transport,
        )

    assert finished == ["completed"]
    assert received
    all_services, all_spans, _ = _collect_exported_payload(received)
    assert "barmaley-ai" in all_services
    assert "assistant.turn" in {name for name, _, _ in all_spans}
