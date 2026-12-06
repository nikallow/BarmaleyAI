import asyncio
import json
import logging
import signal
import sys
from collections.abc import AsyncGenerator, Callable, Generator, Sequence
from contextlib import asynccontextmanager, contextmanager
from datetime import UTC, datetime, timedelta
from io import StringIO
from pathlib import Path
from typing import override
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import httpx
import pytest
from opentelemetry.sdk.trace import ReadableSpan, TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor, SpanExporter, SpanExportResult
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from assistant import bootstrap
from assistant.application.ports import WorkerQueue
from assistant.application.scheduler import Scheduler
from assistant.application.worker import Worker
from assistant.channels.delivery import DeliverySender
from assistant.domain.delivery import Delivery, SendResult
from assistant.domain.errors import AssistantError, PersistenceError
from assistant.domain.extensions import ExtensionState
from assistant.domain.identity import Authorization, Scope
from assistant.domain.json import Object, encode_json
from assistant.domain.messages import AssistantMessage, TextMessage, ToolCall, Transcript
from assistant.domain.reminders import Reminder
from assistant.domain.tasks import Job, Proposal, TaskOutcome, TerminalStatus, TurnJob, TurnResult
from assistant.domain.time import Deadline
from assistant.domain.tools import (
    ApprovedResult,
    EffectIntent,
    EffectObservation,
    KnownEffectStatus,
    OperationResult,
    ToolResult,
    WorkspaceRequest,
)
from assistant.extensions.unavailable import UnavailableExtensions
from assistant.infrastructure.docker.mcp import DockerMCPRuntime
from assistant.infrastructure.docker.runtime import ContainerLimits, DockerContainerRuntime
from assistant.infrastructure.docker.workspace import DockerWorkspaceBackend
from assistant.infrastructure.litellm.gateway import LiteLLMGateway
from assistant.infrastructure.telemetry.logging import configure_logging
from assistant.infrastructure.telemetry.tracing import DiagnosticSpanExporter
from assistant.log_context import bind_log_context, current_log_context
from assistant.tools.dispatcher import ToolDispatcher
from assistant.tools.ports import EffectObserver
from assistant.tracing import use_tracer_provider

_AUTH = Authorization("ws-1", frozenset({"file.write", "reminder.write"}), "1", "1")


@contextmanager
def _capture_logs(level: str = "DEBUG") -> Generator[StringIO]:
    root_logger = logging.getLogger()
    assistant_logger = logging.getLogger("assistant")
    old_root_handlers = list(root_logger.handlers)
    old_root_level = root_logger.level
    old_handlers = list(assistant_logger.handlers)
    old_level = assistant_logger.level
    old_propagate = assistant_logger.propagate
    stream = StringIO()

    configure_logging(level, stream=stream)
    try:
        yield stream
    finally:
        root_logger.handlers.clear()
        for handler in old_root_handlers:
            root_logger.addHandler(handler)
        root_logger.setLevel(old_root_level)

        assistant_logger.handlers.clear()
        for handler in old_handlers:
            assistant_logger.addHandler(handler)
        assistant_logger.setLevel(old_level)
        assistant_logger.propagate = old_propagate


def _parse_records(stream: StringIO) -> list[dict[str, object]]:
    lines = [line for line in stream.getvalue().splitlines() if line]
    records: list[dict[str, object]] = []
    for line in lines:
        assert "\n" not in line
        assert "\r" not in line
        parsed: object = json.loads(line)
        assert isinstance(parsed, dict)
        records.append({str(key): value for key, value in parsed.items()})

    return records


def _scope(task_id: int = 1) -> Scope:
    return Scope("owner-1", uuid4(), task_id, _AUTH)


def _proposal(scope: Scope, *, tool_name: str = "file_replace") -> Proposal:
    args: Object = {
        "path": "notes.txt",
        "expected_version": "sha256:" + "a" * 64,
        "old_text": "old",
        "new_text": "new",
        "replace_all": False,
    }
    return Proposal(
        id=uuid4(),
        origin_task_id=scope.task_id,
        conversation_id=scope.conversation_id,
        owner_id=scope.owner_id,
        tool_name=tool_name,
        arguments_json=encode_json(args),
        preview_json=encode_json(args),
        authorization=scope.authorization,
        expires_at=datetime.now(UTC) + timedelta(minutes=10),
    )


class _OpaqueObject:
    def __init__(self, marker: str) -> None:
        self._marker = marker

    @override
    def __repr__(self) -> str:
        return f"<OpaqueObject {self._marker}>"

    @override
    def __str__(self) -> str:
        return self._marker


def test_json_format_types_utc_allowlist_and_sanitization() -> None:
    conversation_id = uuid4()
    proposal_id = uuid4()
    repr_marker = "MARKER_UNSUPPORTED_REPR"

    with _capture_logs("INFO") as stream:
        logger = logging.getLogger("assistant.test.format")
        logger.info(
            "task_finished",
            extra={
                "task_id": 42,
                "conversation_id": conversation_id,
                "proposal_id": proposal_id,
                "status": "completed",
                "duration_ms": 12.5,
                "input_tokens": None,
                "output_tokens": 7,
                "unknown_field": "should_not_appear",
                "reason": "raw free text should not appear",
                "model": _OpaqueObject(repr_marker),
                "tool_name": "file_read\ninjected",
                "enqueued_count": True,
                "recovered_count": -1,
            },
        )
        logger.info("Arbitrary user text %s", "arg")
        logging.getLogger("assistant.newline\nlogger").info("daemon_ready")

    raw_text = stream.getvalue()
    assert repr_marker not in raw_text
    assert "should_not_appear" not in raw_text
    assert "raw free text" not in raw_text

    records = _parse_records(stream)
    assert len(records) == 3

    first = records[0]
    timestamp = first["timestamp"]
    assert isinstance(timestamp, str)
    assert timestamp.endswith("Z")
    parsed_ts = datetime.fromisoformat(timestamp)
    assert parsed_ts.tzinfo == UTC
    assert "." in timestamp

    assert first["level"] == "INFO"
    assert first["logger"] == "assistant.test.format"
    assert first["event"] == "task_finished"
    assert first["task_id"] == 42
    assert type(first["task_id"]) is int
    assert first["conversation_id"] == str(conversation_id)
    assert first["proposal_id"] == str(proposal_id)
    assert type(first["duration_ms"]) is float
    assert first["duration_ms"] == pytest.approx(12.5)
    assert first["output_tokens"] == 7
    assert "input_tokens" not in first
    assert "unknown_field" not in first
    assert "reason" not in first
    assert "model" not in first
    assert "tool_name" not in first
    assert "enqueued_count" not in first
    assert "recovered_count" not in first

    assert records[1]["event"] == "invalid_event"
    assert records[2]["logger"] == "assistant.newline\nlogger"


def test_json_format_rejects_nan_infinity_and_filters_levels_to_stderr(
    capsys: pytest.CaptureFixture[str],
) -> None:
    root_logger = logging.getLogger()
    assistant_logger = logging.getLogger("assistant")
    old_root_handlers = list(root_logger.handlers)
    old_root_level = root_logger.level
    old_handlers = list(assistant_logger.handlers)
    old_level = assistant_logger.level
    old_propagate = assistant_logger.propagate

    configure_logging("WARNING")
    try:
        log = logging.getLogger("assistant.test.level")
        log.debug("debug_skipped")
        log.info("info_skipped")
        log.warning(
            "model_request_failed",
            extra={"duration_ms": float("nan"), "operation": "chat", "error_code": "gateway_timeout"},
        )
        log.error("task_aborted", extra={"duration_ms": float("inf"), "error_code": "store_unavailable"})
        logging.getLogger("httpx").warning("external_warning_ignored")
    finally:
        root_logger.handlers.clear()
        for handler in old_root_handlers:
            root_logger.addHandler(handler)
        root_logger.setLevel(old_root_level)

        assistant_logger.handlers.clear()
        for handler in old_handlers:
            assistant_logger.addHandler(handler)
        assistant_logger.setLevel(old_level)
        assistant_logger.propagate = old_propagate

    captured = capsys.readouterr()
    assert not captured.out

    lines = [line for line in captured.err.splitlines() if line]
    assert len(lines) == 2
    first = json.loads(lines[0])
    second = json.loads(lines[1])
    assert first["event"] == "model_request_failed"
    assert first["level"] == "WARNING"
    assert "duration_ms" not in first
    assert second["event"] == "task_aborted"
    assert "duration_ms" not in second


def test_log_context_isolation_and_child_inheritance() -> None:
    conv_a = uuid4()
    conv_b = uuid4()

    async def run() -> list[dict[str, object]]:
        with _capture_logs("INFO") as stream:
            log = logging.getLogger("assistant.test.context")
            gate_a = asyncio.Event()
            gate_b = asyncio.Event()

            async def worker_a() -> None:
                with bind_log_context(task_id=101, conversation_id=conv_a):
                    log.info("task_started")
                    gate_a.set()
                    await gate_b.wait()

                    async def child() -> None:
                        await asyncio.sleep(0)
                        log.info("tool_call_finished")

                    await asyncio.create_task(child())

            async def worker_b() -> None:
                with bind_log_context(task_id=202, conversation_id=conv_b):
                    await gate_a.wait()
                    log.info("task_started")
                    gate_b.set()

            async def background_poll() -> None:
                await gate_a.wait()
                assert current_log_context() is None
                log.info("reminders_enqueued", extra={"enqueued_count": 1})

            await asyncio.gather(worker_a(), worker_b(), background_poll())
            assert current_log_context() is None

            log.info("daemon_stopped")
            return _parse_records(stream)

    records = asyncio.run(run())
    by_event = [(r["event"], r.get("task_id"), r.get("conversation_id")) for r in records]
    assert ("task_started", 101, str(conv_a)) in by_event
    assert ("tool_call_finished", 101, str(conv_a)) in by_event
    assert ("task_started", 202, str(conv_b)) in by_event
    assert ("reminders_enqueued", None, None) in by_event
    assert ("daemon_stopped", None, None) in by_event


def test_log_context_resets_on_exception_and_cancellation() -> None:
    conv_a = uuid4()

    async def run() -> list[dict[str, object]]:
        with _capture_logs("INFO") as stream:
            log = logging.getLogger("assistant.test.reset")

            async def failing_task() -> None:
                with bind_log_context(task_id=303, conversation_id=conv_a):
                    await asyncio.sleep(0)
                    msg = "boom"
                    raise RuntimeError(msg)

            with pytest.raises(RuntimeError, match="boom"):
                await failing_task()
            assert current_log_context() is None

            async def cancelled_task() -> None:
                with bind_log_context(task_id=404, conversation_id=conv_a):
                    await asyncio.Event().wait()

            task = asyncio.create_task(cancelled_task())
            await asyncio.sleep(0)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            assert current_log_context() is None

            log.info("daemon_stopped")
            return _parse_records(stream)

    records = asyncio.run(run())
    assert len(records) == 1
    assert records[0]["event"] == "daemon_stopped"
    assert "task_id" not in records[0]
    assert "conversation_id" not in records[0]


class _QueueStub:
    def __init__(self, jobs: Sequence[Job]) -> None:
        self._jobs = list(jobs)

    @staticmethod
    async def check_ownership() -> None:
        return None

    @staticmethod
    async def recover() -> None:
        return None

    @staticmethod
    async def expire_queued() -> None:
        return None

    async def claim(self, *, execution_seconds: float) -> Job | None:
        _ = execution_seconds
        if not self._jobs:
            return None
        return self._jobs.pop(0)


class _WorkerStoreStub:
    def __init__(
        self,
        jobs: Sequence[Job],
        *,
        finish_status: TerminalStatus | None = None,
        finish_error: BaseException | None = None,
    ) -> None:
        self._queue = _QueueStub(jobs)
        self._finish_status = finish_status
        self._finish_error = finish_error

    @asynccontextmanager
    async def worker_guard(self) -> AsyncGenerator[WorkerQueue]:
        yield self._queue

    @staticmethod
    async def cancel_requested(scope: Scope) -> bool:
        _ = scope
        return False

    async def finish(self, scope: Scope, outcome: TaskOutcome) -> TerminalStatus:
        _ = scope
        if self._finish_error is not None:
            raise self._finish_error
        return self._finish_status or outcome.status


class _TurnExecutorStub:
    def __init__(self, handler: Callable[[], TurnResult]) -> None:
        self._handler = handler

    async def run(self, scope: Scope, text: str, *, deadline: Deadline) -> TurnResult:
        _ = (scope, text, deadline)
        logging.getLogger("assistant.test.nested").info("model_request_finished", extra={"operation": "chat"})
        await asyncio.sleep(0)
        return self._handler()


class _UnusedEffectExecutor:
    @staticmethod
    async def execute_approved(scope: Scope, proposal: Proposal, *, deadline: Deadline) -> ApprovedResult:
        _ = (scope, proposal, deadline)
        msg = "unused"
        raise AssertionError(msg)


def test_worker_logs_actual_finish_status_and_handles_reclassification_and_finish_failure() -> None:
    scope1 = _scope(11)
    scope2 = _scope(12)
    job1 = TurnJob(scope1, "cli", "hello", datetime.now(UTC) + timedelta(minutes=5))
    job2 = TurnJob(scope2, "telegram", "expired", datetime.now(UTC) - timedelta(seconds=1))
    turn = TurnResult(Transcript((TextMessage("user", "hello"), AssistantMessage("ok"))))

    async def run_reclassified() -> list[dict[str, object]]:
        store = _WorkerStoreStub([job1, job2], finish_status="cancelled")
        worker = Worker(
            store,
            _TurnExecutorStub(lambda: turn),
            _UnusedEffectExecutor(),
            owner_id="owner-1",
            authorization=_AUTH,
        )
        with _capture_logs("INFO") as stream:
            task = asyncio.create_task(worker.run())
            try:
                await asyncio.sleep(0.15)
            finally:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
            return _parse_records(stream)

    records = asyncio.run(run_reclassified())
    events = [r["event"] for r in records]
    assert events[0] == "worker_started"
    assert events[1] == "worker_recovery_completed"

    finished = [r for r in records if r["event"] == "task_finished"]
    assert len(finished) == 2
    assert finished[0]["task_id"] == 11
    assert finished[0]["conversation_id"] == str(scope1.conversation_id)
    assert finished[0]["status"] == "cancelled"
    assert isinstance(finished[0]["duration_ms"], (int, float))
    assert "error_code" not in finished[0]

    assert finished[1]["task_id"] == 12
    assert finished[1]["source"] == "telegram"
    assert finished[1]["status"] == "cancelled"

    nested = [r for r in records if r["event"] == "model_request_finished"]
    assert len(nested) == 1
    assert nested[0]["task_id"] == 11
    assert nested[0]["conversation_id"] == str(scope1.conversation_id)

    async def run_finish_error() -> list[dict[str, object]]:
        store = _WorkerStoreStub(
            [TurnJob(_scope(13), "cli", "hi", datetime.now(UTC) + timedelta(minutes=5))],
            finish_error=PersistenceError("store_unavailable", "DB down"),
        )
        worker = Worker(
            store,
            _TurnExecutorStub(lambda: turn),
            _UnusedEffectExecutor(),
            owner_id="owner-1",
            authorization=_AUTH,
        )
        with _capture_logs("INFO") as stream:
            with pytest.raises(PersistenceError):
                await worker.run()
            return _parse_records(stream)

    error_records = asyncio.run(run_finish_error())
    assert not any(r["event"] == "task_finished" for r in error_records)
    aborted = [r for r in error_records if r["event"] == "task_aborted"]
    assert len(aborted) == 1
    assert aborted[0]["task_id"] == 13
    assert aborted[0]["error_code"] == "store_unavailable"
    assert current_log_context() is None


def test_worker_empty_poll_emits_no_idle_spam() -> None:
    async def run() -> list[dict[str, object]]:
        store = _WorkerStoreStub([])
        worker = Worker(
            store,
            _TurnExecutorStub(lambda: TurnResult(Transcript((TextMessage("user", "a"), AssistantMessage("b"))))),
            _UnusedEffectExecutor(),
            owner_id="owner-1",
            authorization=_AUTH,
        )
        with _capture_logs("DEBUG") as stream:
            task = asyncio.create_task(worker.run())
            try:
                await asyncio.sleep(0.15)
            finally:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
            return _parse_records(stream)

    records = asyncio.run(run())
    assert [r["event"] for r in records] == ["worker_started", "worker_recovery_completed", "worker_ready"]
    assert records[2]["status"] == "ready"


def test_gateway_logs_usage_token_counter_embeddings_and_wire_errors() -> None:
    api_key_marker = "sk-MARKER-GATEWAY-AUTH"

    def handle(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/chat/completions":
            payload: object = json.loads(request.content.decode("utf-8"))
            assert isinstance(payload, dict)
            model = payload.get("model")
            if model == "with-usage":
                return httpx.Response(
                    200,
                    json={
                        "choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": "hi"}}],
                        "usage": {"prompt_tokens": 11, "completion_tokens": 5},
                    },
                )
            if model == "without-usage":
                return httpx.Response(
                    200,
                    json={"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": "hi"}}]},
                )
            return httpx.Response(200, json={"choices": []})
        if request.url.path == "/utils/token_counter":
            return httpx.Response(200, json={"total_tokens": 42})
        if request.url.path == "/v1/embeddings":
            return httpx.Response(200, json={"data": [{"index": 0, "embedding": [0.5, 0.5]}]})
        return httpx.Response(404)

    async def run() -> list[dict[str, object]]:
        prompt_message: Object = {"role": "user", "content": "hi"}
        gateway = LiteLLMGateway(
            "http://localhost:4000/v1",
            api_key_marker,
            transport=httpx.MockTransport(handle),
        )
        with _capture_logs("DEBUG") as stream:
            try:
                await gateway.complete(
                    messages=(prompt_message,),
                    tools=(),
                    model="with-usage",
                    max_output=32,
                    deadline=Deadline.after(3),
                )
                await gateway.complete(
                    messages=(prompt_message,),
                    tools=(),
                    model="without-usage",
                    max_output=32,
                    deadline=Deadline.after(3),
                )
                await gateway.count_tokens(
                    messages=(prompt_message,),
                    tools=(),
                    model="with-usage",
                    deadline=Deadline.after(3),
                )
                await gateway.embed(text="remember this", model="embed-model", space="v1", deadline=Deadline.after(3))
                with pytest.raises(AssistantError):
                    await gateway.complete(
                        messages=(prompt_message,),
                        tools=(),
                        model="bad-wire",
                        max_output=32,
                        deadline=Deadline.after(3),
                    )
            finally:
                await gateway.close()

            assert api_key_marker not in stream.getvalue()
            return _parse_records(stream)

    records = asyncio.run(run())
    finished = [r for r in records if r["event"] == "model_request_finished"]
    failed = [r for r in records if r["event"] == "model_request_failed"]
    assert len(finished) == 4
    assert len(failed) == 1

    chat_usage, chat_no_usage, counter, embed = finished
    assert chat_usage["operation"] == "chat"
    assert chat_usage["input_tokens"] == 11
    assert chat_usage["output_tokens"] == 5

    assert chat_no_usage["operation"] == "chat"
    assert "input_tokens" not in chat_no_usage
    assert "output_tokens" not in chat_no_usage

    assert counter["operation"] == "token_count"
    assert counter["token_count"] == 42
    assert "input_tokens" not in counter
    assert "output_tokens" not in counter

    assert embed["operation"] == "embedding"
    assert "task_id" not in embed

    assert failed[0]["operation"] == "chat"
    assert failed[0]["model"] == "bad-wire"
    assert failed[0]["error_code"] == "invalid_model_response"


class _StubWorkspace:
    @property
    def available(self) -> bool:
        return True

    @staticmethod
    async def execute(
        scope: Scope,
        request: WorkspaceRequest,
        *,
        deadline: Deadline,
        observe: EffectObserver | None = None,
    ) -> OperationResult:
        _ = (scope, request, deadline)
        res_obj: Object = {"path": "notes.txt", "version": "sha256:new"}
        if observe is not None:
            await observe("succeeded", res_obj)
        return OperationResult("ok", res_obj, effect=EffectObservation("succeeded", res_obj), cleanup="confirmed")


class _StubProposalStore:
    @staticmethod
    async def create_proposal(
        scope: Scope, *, tool_name: str, arguments: Object, preview: Object, expires_at: datetime
    ) -> Proposal:
        return Proposal(
            id=uuid4(),
            origin_task_id=scope.task_id,
            conversation_id=scope.conversation_id,
            owner_id=scope.owner_id,
            tool_name=tool_name,
            arguments_json=encode_json(arguments),
            preview_json=encode_json(preview),
            authorization=scope.authorization,
            expires_at=expires_at,
        )


class _StubJournal:
    def __init__(self, *, outcome_error: BaseException | None = None) -> None:
        self._outcome_error = outcome_error

    @staticmethod
    async def record_intent(scope: Scope, *, tool_name: str, invocation_key: str) -> EffectIntent:
        _ = (scope, tool_name, invocation_key)
        return EffectIntent(id=uuid4(), status="pending", created=True)

    async def record_outcome(self, effect_id: UUID, status: KnownEffectStatus, result: Object) -> None:
        _ = (effect_id, status, result)
        if self._outcome_error is not None:
            raise self._outcome_error


class _UnusedReminders:
    @property
    def configured(self) -> bool:
        return True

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


def test_dispatcher_logs_proposal_unknown_tool_and_unrecorded_effect() -> None:
    scope = _scope(55)
    deadline = Deadline.after(10)
    tool_marker = "MARKER_UNVERIFIED_TOOL"
    arg_marker = "MARKER_TOOL_ARG_VALUE"
    content_marker = "MARKER_FILE_CONTENT_VALUE"

    replace_call = ToolCall(
        "c1",
        "file_replace",
        encode_json(
            {
                "path": "notes.txt",
                "expected_version": "sha256:" + "a" * 64,
                "old_text": arg_marker,
                "new_text": content_marker,
                "replace_all": False,
            }
        ),
    )
    unknown_call = ToolCall("c2", tool_marker, "{}")

    async def run() -> list[dict[str, object]]:
        dispatcher = ToolDispatcher(
            _StubWorkspace(),
            UnavailableExtensions(),
            _UnusedReminders(),
            _StubProposalStore(),
            _StubJournal(),
        )
        failing_dispatcher = ToolDispatcher(
            _StubWorkspace(),
            UnavailableExtensions(),
            _UnusedReminders(),
            _StubProposalStore(),
            _StubJournal(outcome_error=PersistenceError("store_unavailable", "PG write failed")),
        )
        with _capture_logs("DEBUG") as stream:
            await dispatcher.invoke(scope, replace_call, ExtensionState(), deadline=deadline)
            await dispatcher.invoke(scope, unknown_call, ExtensionState(), deadline=deadline)
            await dispatcher.execute_approved(scope, _proposal(scope), deadline=deadline)
            with pytest.raises(PersistenceError):
                await failing_dispatcher.execute_approved(scope, _proposal(scope), deadline=deadline)

            raw = stream.getvalue()
            assert tool_marker not in raw
            assert arg_marker not in raw
            assert content_marker not in raw
            return _parse_records(stream)

    records = asyncio.run(run())
    proposed = next(r for r in records if r["event"] == "tool_proposal_created")
    assert proposed["tool_name"] == "file_replace"
    assert proposed["status"] == "proposed"
    assert isinstance(proposed["proposal_id"], str)

    denied = next(r for r in records if r["event"] == "tool_call_finished" and r["status"] == "denied")
    assert denied["tool_name"] == "unknown_tool"
    assert denied["error_code"] == "tool_unavailable"

    effect_ok = next(r for r in records if r["event"] == "effect_execution_finished")
    assert effect_ok["effect_status"] == "succeeded"
    assert effect_ok["cleanup"] == "confirmed"

    effect_fail = next(r for r in records if r["event"] == "effect_execution_failed")
    assert effect_fail["status"] == "unrecorded"
    assert effect_fail["error_code"] == "store_unavailable"
    assert "effect_status" not in effect_fail


class _ScheduleStub:
    def __init__(self, counts: list[int]) -> None:
        self._counts = counts

    async def enqueue_due(self, *, destination: int, limit: int) -> int:
        _ = (destination, limit)
        return self._counts.pop(0) if self._counts else 0


class _OutboxStub:
    def __init__(self, deliveries: list[Delivery], *, recovered: int) -> None:
        self._deliveries = deliveries
        self._recovered = recovered

    async def recover_deliveries(self) -> int:
        return self._recovered

    async def claim_delivery(self) -> Delivery | None:
        return self._deliveries.pop(0) if self._deliveries else None

    @staticmethod
    async def finish_delivery(delivery: Delivery, result: SendResult) -> None:
        _ = (delivery, result)


class _TransportStub:
    def __init__(self, results: list[SendResult]) -> None:
        self._results = results

    async def send(self, delivery: Delivery, *, deadline: Deadline) -> SendResult:
        _ = (delivery, deadline)
        return self._results.pop(0)


def test_scheduler_and_delivery_sender_logs_and_excludes_payloads() -> None:
    text_marker = "MARKER_REMINDER_TEXT"
    button_marker = "MARKER_CALLBACK_DATA"
    chat_id_marker = 987654321

    delivery_a = Delivery(
        uuid4(),
        chat_id_marker,
        text_marker,
        ({"text": "Confirm", "callback_data": button_marker},),
        1,
    )
    delivery_b = Delivery(uuid4(), chat_id_marker, text_marker, (), 2)

    async def run() -> list[dict[str, object]]:
        with _capture_logs("INFO") as stream:
            empty_scheduler = Scheduler(_ScheduleStub([0]), destination=chat_id_marker)
            full_scheduler = Scheduler(_ScheduleStub([2]), destination=chat_id_marker)
            sender = DeliverySender(
                _OutboxStub([delivery_a, delivery_b], recovered=3),
                _TransportStub(
                    [
                        SendResult("uncertain", error_code="delivery_unknown"),
                        SendResult("rejected_temporary", error_code="telegram_rate_limit", retry_at=datetime.now(UTC)),
                    ]
                ),
            )
            tasks = [
                asyncio.create_task(empty_scheduler.run()),
                asyncio.create_task(full_scheduler.run()),
                asyncio.create_task(sender.run()),
            ]
            try:
                await asyncio.sleep(0.1)
            finally:
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)

            raw = stream.getvalue()
            assert text_marker not in raw
            assert button_marker not in raw
            assert str(chat_id_marker) not in raw
            return _parse_records(stream)

    records = asyncio.run(run())
    enqueued = [r for r in records if r["event"] == "reminders_enqueued"]
    assert len(enqueued) == 1
    assert enqueued[0]["enqueued_count"] == 2

    recovered = [r for r in records if r["event"] == "deliveries_recovered"]
    assert len(recovered) == 1
    assert recovered[0]["recovered_count"] == 3

    attempts = [r for r in records if r["event"] == "delivery_attempt_finished"]
    assert len(attempts) == 2
    assert attempts[0]["delivery_id"] == str(delivery_a.id)
    assert attempts[0]["status"] == "uncertain"
    assert attempts[0]["level"] == "ERROR"
    assert attempts[1]["delivery_id"] == str(delivery_b.id)
    assert attempts[1]["status"] == "rejected_temporary"
    assert attempts[1]["attempt_count"] == 2


def _raise_marker_error(message: str) -> None:
    raise RuntimeError(message)


def test_secrets_excluded_from_docker_gateway_and_tracebacks(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    docker_marker = "MARKER_DOCKER_STDERR_DATA"
    http_marker = "MARKER_HTTP_EXCEPTION_DATA"
    tb_marker = "MARKER_TRACEBACK_DATA"

    def fail_transport(request: httpx.Request) -> httpx.Response:
        logging.getLogger("httpcore.http11").debug("Trace url=%s token=%s", request.url, http_marker)
        raise httpx.ReadError(http_marker, request=request)

    async def run() -> str:
        with _capture_logs("DEBUG") as stream:
            runtime = DockerContainerRuntime(limits=ContainerLimits())
            runtime.mark_blocked(f"Leftover {docker_marker}", leftover_count=1)
            assert docker_marker in (runtime.blocked_reason or "")

            monkeypatch.setattr(
                "assistant.infrastructure.docker.runtime.resolve_local_docker_host",
                AsyncMock(return_value="unix:///var/run/docker.sock"),
            )
            monkeypatch.setattr(
                "assistant.infrastructure.docker.runtime.inspect_local_image",
                AsyncMock(return_value="sha256:" + "a" * 64),
            )
            monkeypatch.setattr(
                "assistant.infrastructure.docker.runtime.run_bounded_docker_command",
                AsyncMock(return_value=(0, "", "", False)),
            )
            monkeypatch.setattr(
                "assistant.infrastructure.docker.workspace.inspect_local_image",
                AsyncMock(return_value="sha256:" + "a" * 64),
            )
            monkeypatch.setattr(
                "assistant.infrastructure.docker.workspace.has_nested_mounts",
                lambda _path: False,
            )
            monkeypatch.setattr(
                "assistant.infrastructure.docker.workspace.cleanup_docker_container",
                AsyncMock(side_effect=RuntimeError(docker_marker)),
            )

            fresh_runtime = DockerContainerRuntime(limits=ContainerLimits())
            backend = DockerWorkspaceBackend(
                {"ws-1": tmp_path},
                runtime=fresh_runtime,
                validate_paths=False,
            )
            await backend.verify_ready(deadline=Deadline.after(5))
            op_result = await backend.execute(
                _scope(1),
                WorkspaceRequest("file_tree", {"path": "."}),
                deadline=Deadline.after(5),
            )
            assert op_result.cleanup == "unconfirmed"
            assert docker_marker in (fresh_runtime.blocked_reason or "")

            mcp = DockerMCPRuntime()
            monkeypatch.setattr(
                "assistant.infrastructure.docker.mcp.resolve_local_docker_host",
                AsyncMock(return_value="unix:///var/run/docker.sock"),
            )
            monkeypatch.setattr(
                "assistant.infrastructure.docker.mcp.inspect_local_image",
                AsyncMock(return_value="sha256:" + "a" * 64),
            )
            monkeypatch.setattr(
                "assistant.infrastructure.docker.mcp.run_bounded_docker_command",
                AsyncMock(return_value=(0, f"barmaley-mcp-{docker_marker}\n", docker_marker, False)),
            )
            with pytest.raises(AssistantError):
                await mcp.verify_ready()

            gateway = LiteLLMGateway(
                "http://localhost:4000", http_marker, transport=httpx.MockTransport(fail_transport)
            )
            try:
                with pytest.raises(AssistantError):
                    await gateway.complete(
                        messages=(), tools=(), model="assistant-chat", max_output=16, deadline=Deadline.after(3)
                    )
            finally:
                await gateway.close()

            try:
                _raise_marker_error(tb_marker)
            except RuntimeError:
                logging.getLogger("assistant.test.exc").exception("task_aborted")

            return stream.getvalue()

    raw_logs = asyncio.run(run())
    assert docker_marker not in raw_logs
    assert http_marker not in raw_logs
    assert tb_marker not in raw_logs
    for line in raw_logs.splitlines():
        json.loads(line)


def test_secrets_excluded_from_bootstrap_errors_and_lifecycle_events(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dsn_marker = "postgresql://user:MARKER_DSN_CREDENTIAL@localhost:5432/db"
    key_marker = "sk-MARKER-LITELLM-CREDENTIAL"

    for key, value in {
        "ASSISTANT_OWNER_ID": "owner",
        "ASSISTANT_WORKSPACE_ID": "ws",
        "ASSISTANT_WORKSPACE_PATH": str(tmp_path),
        "ASSISTANT_TIMEZONE": "UTC",
        "ASSISTANT_POLICY_VERSION": "1",
        "ASSISTANT_WORKSPACE_VERSION": "1",
        "ASSISTANT_DATABASE_URL": dsn_marker,
        "ASSISTANT_STATE_DIR": str(tmp_path / "state"),
        "LITELLM_BASE_URL": "http://localhost:4000",
        "LITELLM_API_KEY": key_marker,
        "ASSISTANT_CONTEXT_WINDOW": "8192",
        "ASSISTANT_LOG_LEVEL": "INFO",
    }.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setattr(sys, "argv", ["assistant", "serve"])

    async def fail_open(_self: object) -> None:
        await asyncio.sleep(0)
        msg = "store_unavailable"
        raise PersistenceError(msg, dsn_marker)

    monkeypatch.setattr(bootstrap.PostgresPool, "open", fail_open)
    monkeypatch.setattr(bootstrap.PostgresPool, "close", AsyncMock())
    monkeypatch.setattr(bootstrap.LiteLLMGateway, "close", AsyncMock())

    with _capture_logs("INFO") as fail_stream:
        monkeypatch.setattr(bootstrap, "configure_logging", lambda _level: None)
        assert bootstrap.main() == 1
        assert dsn_marker not in fail_stream.getvalue()
        assert key_marker not in fail_stream.getvalue()
        fail_records = _parse_records(fail_stream)

    fail_events = [r["event"] for r in fail_records]
    assert "daemon_starting" in fail_events
    assert "daemon_ready" not in fail_events
    assert "daemon_stopped" in fail_events
    assert any(r["event"] == "application_failed" and r["error_code"] == "store_unavailable" for r in fail_records)

    async def stop_worker(_self: object) -> None:
        signal.raise_signal(signal.SIGTERM)
        await asyncio.Event().wait()

    monkeypatch.setattr(bootstrap.PostgresPool, "open", AsyncMock())
    monkeypatch.setattr(bootstrap.DockerWorkspaceBackend, "verify_ready", AsyncMock(return_value="sha256:" + "a" * 64))
    monkeypatch.setattr(bootstrap.DockerMCPRuntime, "verify_ready", AsyncMock())
    monkeypatch.setattr(bootstrap.MCPAdapter, "discover", AsyncMock(return_value=()))
    monkeypatch.setattr(bootstrap.Worker, "run", stop_worker)

    with _capture_logs("INFO") as ok_stream:
        monkeypatch.setattr(bootstrap, "configure_logging", lambda _level: None)
        assert bootstrap.main() == 0
        ok_records = _parse_records(ok_stream)

    assert [r["event"] for r in ok_records] == [
        "daemon_starting",
        "daemon_initialized",
        "daemon_stopping",
        "daemon_stopped",
    ]
    assert ok_records[1]["status"] == "ready"


@contextmanager
def _restore_logging_state() -> Generator[None]:
    root_logger = logging.getLogger()
    assistant_logger = logging.getLogger("assistant")
    old_root = (list(root_logger.handlers), root_logger.level)
    old_assistant = (list(assistant_logger.handlers), assistant_logger.level, assistant_logger.propagate)
    old_last_resort = logging.lastResort
    try:
        yield
    finally:
        logging.lastResort = old_last_resort
        root_logger.handlers.clear()
        for handler in old_root[0]:
            root_logger.addHandler(handler)
        root_logger.setLevel(old_root[1])

        assistant_logger.handlers.clear()
        for handler in old_assistant[0]:
            assistant_logger.addHandler(handler)
        assistant_logger.setLevel(old_assistant[1])
        assistant_logger.propagate = old_assistant[2]


def test_configure_logging_controls_root_last_resort_children_and_repeats(
    capsys: pytest.CaptureFixture[str],
) -> None:
    bot_marker = "MARKER_BOT_CREDENTIAL_IN_THIRD_PARTY_LOG"
    captured_existing = StringIO()
    existing_handler = logging.StreamHandler(captured_existing)
    last_resort_stream = StringIO()

    with _restore_logging_state():
        root_logger = logging.getLogger()
        assistant_logger = logging.getLogger("assistant")
        logging.lastResort = logging.StreamHandler(last_resort_stream)

        root_logger.handlers.clear()
        configure_logging("INFO")

        root_logger.addHandler(existing_handler)
        configure_logging("INFO")
        configure_logging("DEBUG")

        assert len(root_logger.handlers) == 1
        assert not assistant_logger.handlers

        for third_party in (
            "httpx",
            "httpcore",
            "httpcore.http11",
            "psycopg",
            "psycopg.pool",
            "mcp",
            "asyncio",
            "opentelemetry",
            "opentelemetry.exporter.otlp.proto.http.trace_exporter",
            "requests",
            "urllib3",
            "urllib3.connectionpool",
        ):
            logging.getLogger(third_party).warning("leak %s", bot_marker)
        logging.getLogger().warning("root leak %s", bot_marker)

        logging.getLogger("assistant.test.once").info("daemon_initialized", extra={"status": "ready"})

    captured = capsys.readouterr()
    assert not captured.out
    assert not last_resort_stream.getvalue()
    assert not captured_existing.getvalue()
    assert bot_marker not in captured.err

    lines = [line for line in captured.err.splitlines() if line]
    assert len(lines) == 1
    raw_record: object = json.loads(lines[0])
    assert isinstance(raw_record, dict)
    record = {str(key): value for key, value in raw_record.items()}
    assert record["event"] == "daemon_initialized"
    assert record["status"] == "ready"


def test_diagnostic_span_exporter_logs_safe_rate_limited_failure() -> None:
    export_url = "https://collector.example:4318/v1/traces?auth=MARKER_EXPORT_URL"

    class _FailingExporter(SpanExporter):
        @override
        def export(self, spans: Sequence[ReadableSpan]) -> SpanExportResult:
            _ = spans
            msg = f"Failed connecting to {export_url}"
            raise OSError(msg)

        @override
        def force_flush(self, timeout_millis: int = 30000) -> bool:
            _ = timeout_millis
            return True

        @override
        def shutdown(self) -> None:
            return None

    exporter = DiagnosticSpanExporter(_FailingExporter(), failure_log_interval=60.0)
    with _capture_logs("WARNING") as stream:
        exporter.export(())
        exporter.export(())

    raw = stream.getvalue()
    assert export_url not in raw
    assert "Traceback" not in raw
    records = _parse_records(stream)
    assert len(records) == 1
    assert records[0]["event"] == "trace_export_failed"
    assert records[0]["error_code"] == "export_connection_error"


def test_worker_ready_is_omitted_on_guard_recovery_or_blocked_failure() -> None:
    @asynccontextmanager
    async def failing_guard() -> AsyncGenerator[WorkerQueue]:
        msg = "worker_running"
        raise PersistenceError(msg, "Lock busy")
        yield _QueueStub([])

    class _FailingStore(_WorkerStoreStub):
        def __init__(self, *, guard_fails: bool = False, recover_fails: bool = False) -> None:
            super().__init__([])
            self._guard_fails = guard_fails
            self._recover_fails = recover_fails

        @asynccontextmanager
        @override
        async def worker_guard(self) -> AsyncGenerator[WorkerQueue]:
            if self._guard_fails:
                async with failing_guard() as queue:
                    yield queue
                return

            class _RecoverQueue(_QueueStub):
                @staticmethod
                @override
                async def recover() -> None:
                    if recover_fails:
                        msg = "store_unavailable"
                        raise PersistenceError(msg, "Recovery failed")

            recover_fails = self._recover_fails
            yield _RecoverQueue([])

    async def run_guard_failure() -> list[dict[str, object]]:
        worker = Worker(
            _FailingStore(guard_fails=True),
            _TurnExecutorStub(lambda: TurnResult(Transcript((TextMessage("user", "a"), AssistantMessage("b"))))),
            _UnusedEffectExecutor(),
            owner_id="owner-1",
            authorization=_AUTH,
        )
        with _capture_logs("INFO") as stream:
            with pytest.raises(PersistenceError):
                await worker.run()
            return _parse_records(stream)

    async def run_recovery_failure() -> list[dict[str, object]]:
        worker = Worker(
            _FailingStore(recover_fails=True),
            _TurnExecutorStub(lambda: TurnResult(Transcript((TextMessage("user", "a"), AssistantMessage("b"))))),
            _UnusedEffectExecutor(),
            owner_id="owner-1",
            authorization=_AUTH,
        )
        with _capture_logs("INFO") as stream:
            with pytest.raises(PersistenceError):
                await worker.run()
            return _parse_records(stream)

    async def run_blocked() -> list[dict[str, object]]:
        worker = Worker(
            _WorkerStoreStub([]),
            _TurnExecutorStub(lambda: TurnResult(Transcript((TextMessage("user", "a"), AssistantMessage("b"))))),
            _UnusedEffectExecutor(),
            owner_id="owner-1",
            authorization=_AUTH,
            is_blocked=lambda: "Leftover containers present",
        )
        with _capture_logs("INFO") as stream:
            task = asyncio.create_task(worker.run())
            try:
                await asyncio.sleep(0.05)
            finally:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
            return _parse_records(stream)

    guard_events = [r["event"] for r in asyncio.run(run_guard_failure())]
    assert "worker_ready" not in guard_events

    recovery_events = [r["event"] for r in asyncio.run(run_recovery_failure())]
    assert "worker_started" in recovery_events
    assert "worker_ready" not in recovery_events

    blocked_events = [r["event"] for r in asyncio.run(run_blocked())]
    assert "agent_worker_blocked" in blocked_events
    assert "worker_ready" not in blocked_events


def test_untrusted_tool_result_code_is_sanitized_in_logs_and_spans() -> None:
    untrusted_marker = "sensitive_marker_abc123"
    scope = _scope(88)

    class _UntrustedCodeWorkspace(_StubWorkspace):
        @staticmethod
        @override
        async def execute(
            scope: Scope,
            request: WorkspaceRequest,
            *,
            deadline: Deadline,
            observe: EffectObserver | None = None,
        ) -> OperationResult:
            _ = (scope, request, deadline, observe)
            return OperationResult(
                "failed",
                {"code": untrusted_marker, "message": "Backend returned sensitive code"},
                cleanup="confirmed",
            )

    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))

    dispatcher = ToolDispatcher(
        _UntrustedCodeWorkspace(),
        UnavailableExtensions(),
        _UnusedReminders(),
        _StubProposalStore(),
        _StubJournal(),
    )

    async def run() -> tuple[ToolResult, list[dict[str, object]], str]:
        with _capture_logs("DEBUG") as stream, use_tracer_provider(provider):
            res = await dispatcher.invoke(
                scope,
                ToolCall("call-1", "file_read", encode_json({"path": "notes.txt"})),
                ExtensionState(),
                deadline=Deadline.after(5),
            )
            return res, _parse_records(stream), stream.getvalue()

    result, records, raw_logs = asyncio.run(run())
    assert result.status == "failed"
    assert result.content.get("code") == untrusted_marker
    assert untrusted_marker not in raw_logs

    finished = next(r for r in records if r["event"] == "tool_call_finished")
    assert finished["error_code"] == "tool_error"

    spans = exporter.get_finished_spans()
    assert len(spans) == 1
    attrs = dict(spans[0].attributes or {})
    assert attrs["assistant.error.code"] == "tool_error"
    assert untrusted_marker not in str(attrs)
