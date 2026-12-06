import asyncio
import json
import logging
import multiprocessing
import socket
import sys
import threading
from collections.abc import AsyncGenerator, Callable, Generator, Sequence
from contextlib import asynccontextmanager, contextmanager
from datetime import UTC, datetime, timedelta
from io import StringIO
from pathlib import Path
from time import monotonic
from typing import Literal, override
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import httpx
import pytest
import requests
from opentelemetry import trace
from opentelemetry.sdk.trace import ReadableSpan, TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import StatusCode

from assistant import bootstrap
from assistant.agent.context import ContextBuilder, ContextLimits
from assistant.agent.loop import AgentLoop
from assistant.application.memory import MemoryService
from assistant.application.ports import WorkerQueue
from assistant.application.worker import Worker
from assistant.channels.delivery import DeliverySender
from assistant.channels.telegram.models import IgnoredUpdate, TelegramMessage, TelegramOwner, TelegramReply
from assistant.channels.telegram.polling import TelegramPoller
from assistant.config import TracingConfigurationError, load_settings
from assistant.domain.delivery import Delivery, SendResult
from assistant.domain.errors import AssistantError, FatalExecutionError, PersistenceError
from assistant.domain.extensions import ExtensionState
from assistant.domain.identity import Authorization, RequestKey, Scope
from assistant.domain.json import Object, encode_json
from assistant.domain.memory import (
    Embedding,
    HistoryItem,
    HistorySnapshot,
    MemoryHit,
    MemoryRecord,
    MessageRef,
    Summary,
)
from assistant.domain.messages import AssistantMessage, TextMessage, ToolCall, Transcript
from assistant.domain.reminders import Reminder
from assistant.domain.tasks import EffectJob, Job, Proposal, TaskOutcome, TerminalStatus, TurnJob, TurnResult
from assistant.domain.time import Deadline
from assistant.domain.tools import (
    ApprovedResult,
    EffectIntent,
    EffectObservation,
    KnownEffectStatus,
    OperationResult,
    WorkspaceRequest,
)
from assistant.extensions.unavailable import UnavailableExtensions
from assistant.infrastructure.docker.mcp import DockerMCPRuntime, ServerProfile
from assistant.infrastructure.docker.runtime import CleanupResult, ContainerLimits, DockerContainerRuntime
from assistant.infrastructure.docker.workspace import DockerWorkspaceBackend
from assistant.infrastructure.litellm.gateway import LiteLLMGateway
from assistant.infrastructure.telegram.transport import TelegramTransport
from assistant.infrastructure.telemetry.logging import configure_logging
from assistant.infrastructure.telemetry.tracing import (
    TracingHandle,
    build_resource,
    configure_tracing,
    create_otlp_exporter,
)
from assistant.tools.dispatcher import ToolDispatcher
from assistant.tools.ports import EffectObserver
from assistant.tracing import get_tracer, safe_span, use_tracer_provider

_AUTH = Authorization("ws-1", frozenset({"file.write", "reminder.write"}), "1", "1")


def _scope(task_id: int = 1) -> Scope:
    return Scope("owner-1", uuid4(), task_id, _AUTH)


def _new_provider() -> tuple[TracerProvider, InMemorySpanExporter]:
    exporter = InMemorySpanExporter()
    provider = TracerProvider(resource=build_resource())
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    return provider, exporter


@contextmanager
def _capture_json_logs(level: str = "DEBUG") -> Generator[StringIO]:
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


def _span_id_hex(span: ReadableSpan) -> str:
    ctx = span.get_span_context()
    assert ctx is not None
    return f"{ctx.span_id:016x}"


def _trace_id_hex(span: ReadableSpan) -> str:
    ctx = span.get_span_context()
    assert ctx is not None
    return f"{ctx.trace_id:032x}"


def _parent_id_hex(span: ReadableSpan) -> str | None:
    if span.parent is None:
        return None
    return f"{span.parent.span_id:016x}"


def _attrs(span: ReadableSpan) -> dict[str, object]:
    return dict(span.attributes or {})


def _base_env(tmp_path: Path) -> dict[str, str]:
    return {
        "ASSISTANT_OWNER_ID": "owner-1",
        "ASSISTANT_WORKSPACE_ID": "ws-1",
        "ASSISTANT_WORKSPACE_PATH": str(tmp_path),
        "ASSISTANT_TIMEZONE": "UTC",
        "ASSISTANT_POLICY_VERSION": "1",
        "ASSISTANT_WORKSPACE_VERSION": "1",
        "ASSISTANT_DATABASE_URL": "postgresql://assistant:pass@127.0.0.1:5432/assistant_db",
        "LITELLM_BASE_URL": "http://127.0.0.1:4000/v1",
        "LITELLM_API_KEY": "sk-test-virtual-key",
        "ASSISTANT_CONTEXT_WINDOW": "8192",
    }


def _make_proposal(scope: Scope, *, tool_name: str = "file_replace") -> Proposal:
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


class _ContextStoreStub:
    def __init__(self, snapshot: HistorySnapshot, *, save_ok: bool = True) -> None:
        self._snapshot = snapshot
        self._save_ok = save_ok

    async def history(self, owner_id: str, conversation_id: UUID) -> HistorySnapshot:
        _ = (owner_id, conversation_id)
        return self._snapshot

    async def save_summary(
        self,
        owner_id: str,
        conversation_id: UUID,
        summary: Summary,
        *,
        expected_history_seq: int,
        expected_summary_seq: int,
    ) -> bool:
        _ = (owner_id, conversation_id, summary, expected_history_seq, expected_summary_seq)
        return self._save_ok

    @staticmethod
    async def search_memories(scope: Scope, embedding: Embedding, *, limit: int) -> tuple[MemoryHit, ...]:
        _ = (scope, embedding, limit)
        return (MemoryHit(uuid4(), "MARKER_MEMORY_HIT", 0.1),)


class _WorkspaceStub:
    def __init__(self, handler: Callable[[WorkspaceRequest], OperationResult]) -> None:
        self._handler = handler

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
        _ = (scope, deadline)
        result = self._handler(request)
        if observe is not None and result.effect is not None:
            await observe(result.effect.status, result.effect.result)
        return result


class _ProposalStoreStub:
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


class _JournalStub:
    def __init__(self, *, record_outcome_error: BaseException | None = None) -> None:
        self._outcome_error = record_outcome_error

    @staticmethod
    async def record_intent(scope: Scope, *, tool_name: str, invocation_key: str) -> EffectIntent:
        _ = (scope, tool_name, invocation_key)
        return EffectIntent(id=uuid4(), status="pending", created=True)

    async def record_outcome(self, effect_id: UUID, status: KnownEffectStatus, result: Object) -> None:
        _ = (effect_id, status, result)
        if self._outcome_error is not None:
            raise self._outcome_error


class _ReminderStub:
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
        return self._jobs.pop(0) if self._jobs else None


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


def _turn_gateway_handler() -> Callable[[httpx.Request], httpx.Response]:
    chat_calls = 0
    token_calls = 0

    def handle(request: httpx.Request) -> httpx.Response:
        nonlocal chat_calls, token_calls
        if request.url.path == "/v1/embeddings":
            return httpx.Response(200, json={"data": [{"index": 0, "embedding": [0.1, 0.2]}]})
        if request.url.path == "/utils/token_counter":
            token_calls += 1
            return httpx.Response(200, json={"total_tokens": 900 if token_calls == 1 else 200})
        if request.url.path == "/v1/chat/completions":
            payload: object = json.loads(request.content.decode("utf-8"))
            assert isinstance(payload, dict)
            if payload.get("max_tokens") == 128:
                return httpx.Response(
                    200,
                    json={
                        "choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": "sum"}}],
                        "usage": {"prompt_tokens": 50, "completion_tokens": 10},
                    },
                )
            chat_calls += 1
            if chat_calls == 1:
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
                                            "function": {"name": "file_read", "arguments": '{"path":"notes.txt"}'},
                                        }
                                    ],
                                },
                            }
                        ],
                        "usage": {"prompt_tokens": 100, "completion_tokens": 20},
                    },
                )
            return httpx.Response(
                200,
                json={
                    "choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": "done"}}],
                    "usage": {"prompt_tokens": 120, "completion_tokens": 15},
                },
            )
        return httpx.Response(404)

    return handle


def test_turn_and_background_delivery_trace_structure() -> None:
    provider, exporter = _new_provider()

    async def run() -> None:
        snapshot = HistorySnapshot(
            last_seq=2,
            summary=None,
            items=(
                HistoryItem(1, 1, "message", {"role": "user", "content": "hi"}),
                HistoryItem(2, 1, "message", {"role": "assistant", "content": "hello"}),
            ),
        )
        gateway = LiteLLMGateway(
            "http://127.0.0.1:4000", "sk-key", transport=httpx.MockTransport(_turn_gateway_handler())
        )
        ctx_builder = ContextBuilder(
            _ContextStoreStub(snapshot),
            gateway,
            UnavailableExtensions(),
            limits=ContextLimits(window=2048, output=512, reserve=512, summary_output=128),
            timezone="UTC",
            embedding_model="assistant-embed",
            embedding_space="space-v1",
        )
        dispatcher = ToolDispatcher(
            _WorkspaceStub(lambda _req: OperationResult("ok", {"content": "ok"}, cleanup="confirmed")),
            UnavailableExtensions(),
            _ReminderStub(),
            _ProposalStoreStub(),
            _JournalStub(),
        )
        loop = AgentLoop(gateway, ctx_builder, dispatcher, max_output=256)

        scope1, scope2 = _scope(10), _scope(11)
        job1 = TurnJob(scope1, "cli", "read notes", datetime.now(UTC) + timedelta(minutes=5))
        job2 = TurnJob(scope2, "cli", "second", datetime.now(UTC) + timedelta(minutes=5))

        class _OutboxStub:
            def __init__(self) -> None:
                self._items = [Delivery(uuid4(), 42, "hello", (), 1)]

            @staticmethod
            async def recover_deliveries() -> int:
                return 0

            async def claim_delivery(self) -> Delivery | None:
                return self._items.pop(0) if self._items else None

            @staticmethod
            async def finish_delivery(delivery: Delivery, result: SendResult) -> None:
                _ = (delivery, result)

        class _DeliveryTransportStub:
            @staticmethod
            async def send(delivery: Delivery, *, deadline: Deadline) -> SendResult:
                _ = (delivery, deadline)
                return SendResult("sent", external_message_id=99)

        worker = Worker(_WorkerStoreStub([job1, job2]), loop, dispatcher, owner_id="owner-1", authorization=_AUTH)
        sender = DeliverySender(_OutboxStub(), _DeliveryTransportStub())

        with use_tracer_provider(provider):
            worker_task = asyncio.create_task(worker.run())
            sender_task = asyncio.create_task(sender.run())
            try:
                await asyncio.sleep(0.2)
            finally:
                worker_task.cancel()
                sender_task.cancel()
                await asyncio.gather(worker_task, sender_task, return_exceptions=True)
                await gateway.close()

    asyncio.run(run())
    spans = exporter.get_finished_spans()
    roots = [s for s in spans if s.parent is None]
    assert {"assistant.turn", "delivery.send"} <= {s.name for s in roots}

    t1, t2 = [s for s in roots if s.name == "assistant.turn"]
    t1_trace = _trace_id_hex(t1)
    assert t1_trace != _trace_id_hex(t2)

    t1_spans = [s for s in spans if _trace_id_hex(s) == t1_trace]
    by_name = {s.name: [x for x in t1_spans if x.name == s.name] for s in t1_spans}

    assert _parent_id_hex(by_name["context.begin"][0]) == _span_id_hex(t1)
    assert _parent_id_hex(by_name["context.history"][0]) == _span_id_hex(by_name["context.begin"][0])
    assert _parent_id_hex(by_name["gateway.embedding"][0]) == _span_id_hex(by_name["context.begin"][0])
    assert _parent_id_hex(by_name["context.memory_search"][0]) == _span_id_hex(by_name["context.begin"][0])
    assert len(by_name["agent.step"]) == 2
    assert len(by_name["context.prepare"]) == 2
    assert _parent_id_hex(by_name["context.compact"][0]) == _span_id_hex(by_name["context.prepare"][0])
    assert _parent_id_hex(by_name["context.save_summary"][0]) == _span_id_hex(by_name["context.compact"][0])
    assert len(by_name["gateway.chat"]) == 3
    assert _parent_id_hex(by_name["tool.invoke"][0]) == _span_id_hex(by_name["agent.step"][0])
    assert _parent_id_hex(by_name["task.finish"][0]) == _span_id_hex(t1)

    delivery_root = next(s for s in roots if s.name == "delivery.send")
    assert _trace_id_hex(delivery_root) not in {t1_trace, _trace_id_hex(t2)}


def test_effect_job_trace_structure() -> None:
    provider, exporter = _new_provider()

    class _UnusedTurn:
        @staticmethod
        async def run(scope: Scope, text: str, *, deadline: Deadline) -> TurnResult:
            _ = (scope, text, deadline)
            msg = "unused"
            raise AssertionError(msg)

    async def run() -> None:
        scope = _scope(30)
        proposal = _make_proposal(scope)
        job = EffectJob(scope, "telegram", proposal, datetime.now(UTC) + timedelta(minutes=5))
        dispatcher = ToolDispatcher(
            _WorkspaceStub(
                lambda _req: OperationResult(
                    "ok",
                    {"path": "notes.txt"},
                    effect=EffectObservation("succeeded", {"path": "notes.txt"}),
                    cleanup="confirmed",
                )
            ),
            UnavailableExtensions(),
            _ReminderStub(),
            _ProposalStoreStub(),
            _JournalStub(),
        )
        worker = Worker(_WorkerStoreStub([job]), _UnusedTurn(), dispatcher, owner_id="owner-1", authorization=_AUTH)
        with use_tracer_provider(provider):
            task = asyncio.create_task(worker.run())
            try:
                await asyncio.sleep(0.1)
            finally:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)

    asyncio.run(run())
    spans = exporter.get_finished_spans()
    root = next(s for s in spans if s.name == "assistant.effect")
    assert root.parent is None
    trace_id = _trace_id_hex(root)
    by_name = {s.name: s for s in spans if _trace_id_hex(s) == trace_id}
    assert _parent_id_hex(by_name["tool.execute_approved"]) == _span_id_hex(root)
    assert _parent_id_hex(by_name["effect.record_intent"]) == _span_id_hex(by_name["tool.execute_approved"])
    assert _parent_id_hex(by_name["effect.record_outcome"]) == _span_id_hex(by_name["tool.execute_approved"])
    assert _parent_id_hex(by_name["task.finish"]) == _span_id_hex(root)
    assert _attrs(by_name["effect.record_outcome"])["assistant.effect.recorded"] is True


def test_standalone_memory_trace() -> None:
    provider, exporter = _new_provider()

    class _MemoryStoreStub:
        @staticmethod
        async def replay_remember(
            request: RequestKey, *, seq: int, visibility: Literal["conversation", "owner"]
        ) -> MemoryRecord | None:
            _ = (request, seq, visibility)
            return None

        @staticmethod
        async def reserve_remember(
            request: RequestKey,
            source: MessageRef,
            visibility: Literal["conversation", "owner"],
            *,
            embedding_space: str,
        ) -> str | MemoryRecord:
            _ = (request, source, visibility, embedding_space)
            return "remembered content"

        @staticmethod
        async def finish_remember(
            request: RequestKey,
            source: MessageRef,
            visibility: Literal["conversation", "owner"],
            *,
            content: str,
            embedding: Embedding,
        ) -> MemoryRecord:
            _ = (request, source, content)
            return MemoryRecord(
                uuid4(),
                source,
                visibility,
                content,
                embedding.space,
                len(embedding.values),
                datetime.now(UTC),
            )

        @staticmethod
        async def fail_remember(request: RequestKey, *, code: str, uncertain: bool) -> None:
            _ = (request, code, uncertain)

    async def run() -> None:
        gateway = LiteLLMGateway(
            "http://127.0.0.1:4000",
            "sk-key",
            transport=httpx.MockTransport(
                lambda _req: httpx.Response(200, json={"data": [{"index": 0, "embedding": [0.25, 0.75, 0.5]}]})
            ),
        )
        memory = MemoryService(_MemoryStoreStub(), gateway, owner_id="owner-1", model="embed-model", space="v1")
        with use_tracer_provider(provider):
            await memory.remember(RequestKey("owner-1", "cli", "k1"), MessageRef(uuid4(), 1), "conversation")
        await gateway.close()

    asyncio.run(run())
    spans = exporter.get_finished_spans()
    mem_root = next(s for s in spans if s.name == "memory.remember")
    assert mem_root.parent is None
    assert "assistant.task.id" not in _attrs(mem_root)
    assert _attrs(mem_root)["assistant.memory.dimension"] == 3
    embed_span = next(s for s in spans if s.name == "gateway.embedding")
    assert _parent_id_hex(embed_span) == _span_id_hex(mem_root)


def test_telegram_handle_trace_excludes_payloads() -> None:
    provider, exporter = _new_provider()

    class _UpdateSource:
        def __init__(self) -> None:
            self.done = asyncio.Event()
            self._batches: list[tuple[TelegramMessage | IgnoredUpdate, ...]] = [
                (IgnoredUpdate(1), TelegramMessage(2, 42, 42, "private", 1, "private_user_text"))
            ]

        @staticmethod
        async def get_me(*, deadline: Deadline) -> int:
            _ = deadline
            return 1

        async def get_updates(
            self, *, offset: int | None, poll_timeout: int, limit: int, deadline: Deadline
        ) -> tuple[TelegramMessage | IgnoredUpdate, ...]:
            _ = (offset, poll_timeout, limit, deadline)
            if self._batches:
                return self._batches.pop(0)
            self.done.set()
            await asyncio.Event().wait()
            return ()

    class _UpdatesStore:
        @staticmethod
        async def checkpoint(bot_id: int) -> tuple[UUID, int | None, datetime | None, datetime]:
            _ = bot_id
            return uuid4(), None, None, datetime.now(UTC)

        @staticmethod
        async def reset_offset(bot_id: int, generation: UUID) -> UUID:
            _ = (bot_id, generation)
            return uuid4()

        @staticmethod
        async def advance(
            bot_id: int, generation: UUID, update_id: int, *, observed_at: datetime | None = None
        ) -> None:
            _ = (bot_id, generation, update_id, observed_at)

    class _HandlerStub:
        @staticmethod
        async def handle(request: RequestKey, update: object, *, bot_id: int) -> TelegramReply:
            _ = (request, update, bot_id)
            return TelegramReply("ok reply")

    async def run() -> None:
        source = _UpdateSource()
        transport = TelegramTransport(
            "123:BOT_CREDENTIAL_MARKER",
            42,
            transport=httpx.MockTransport(
                lambda _req: httpx.Response(200, json={"ok": True, "result": {"message_id": 7}})
            ),
        )
        poller = TelegramPoller(
            source,
            _UpdatesStore(),
            _HandlerStub(),
            owner=TelegramOwner("owner-1", 42, 42),
            replies=transport,
        )
        with use_tracer_provider(provider):
            poll_task = asyncio.create_task(poller.run())
            try:
                await asyncio.wait_for(source.done.wait(), timeout=2.0)
            finally:
                poll_task.cancel()
                await asyncio.gather(poll_task, return_exceptions=True)
                await transport.close()

    asyncio.run(run())
    spans = exporter.get_finished_spans()
    tg_handles = [s for s in spans if s.name == "telegram.handle"]
    assert len(tg_handles) == 1
    tg_send = next(s for s in spans if s.name == "telegram.send_message")
    assert _parent_id_hex(tg_send) == _span_id_hex(tg_handles[0])
    assert "private_user_text" not in str(_attrs(tg_handles[0]))
    assert "42" not in str(_attrs(tg_handles[0]))


def test_log_correlation_trace_and_span_ids() -> None:
    provider, exporter = _new_provider()

    with _capture_json_logs("INFO") as stream, use_tracer_provider(provider):
        log = logging.getLogger("assistant.test.correlation")
        tracer = get_tracer("assistant.test.correlation")

        log.info("daemon_initialized", extra={"trace_id": "f" * 32, "span_id": "e" * 16})
        with safe_span(tracer, "outer.op") as outer_span:
            log.info("task_started")
            with safe_span(tracer, "inner.op") as inner_span:
                log.info("tool_call_finished")
            log.info("task_finished")
        log.info("daemon_stopped")

    records = _parse_logs(stream)
    assert len(records) == 5
    before, outer_log, inner_log, after_inner_log, after = records

    assert "trace_id" not in before
    assert "span_id" not in before
    assert "trace_id" not in after
    assert "span_id" not in after

    outer_ctx = outer_span.get_span_context()
    inner_ctx = inner_span.get_span_context()
    expected_trace = f"{outer_ctx.trace_id:032x}"
    expected_outer_span = f"{outer_ctx.span_id:016x}"
    expected_inner_span = f"{inner_ctx.span_id:016x}"

    assert len(expected_trace) == 32
    assert len(expected_outer_span) == 16
    assert outer_log["trace_id"] == expected_trace
    assert outer_log["span_id"] == expected_outer_span
    assert inner_log["trace_id"] == expected_trace
    assert inner_log["span_id"] == expected_inner_span
    assert expected_inner_span != expected_outer_span
    assert after_inner_log["trace_id"] == expected_trace
    assert after_inner_log["span_id"] == expected_outer_span
    assert len(exporter.get_finished_spans()) == 2


def test_async_trace_and_log_context_isolation() -> None:
    provider, exporter = _new_provider()

    async def run() -> list[dict[str, object]]:
        with _capture_json_logs("INFO") as stream, use_tracer_provider(provider):
            log = logging.getLogger("assistant.test.async")
            tracer = get_tracer("assistant.test.async")
            ready_a = asyncio.Event()
            ready_b = asyncio.Event()

            async def job_a() -> None:
                with safe_span(tracer, "assistant.turn", attributes={"assistant.task.id": 1}):
                    log.info("task_started")
                    ready_a.set()
                    await ready_b.wait()

                    async def child() -> None:
                        await asyncio.sleep(0)
                        log.info("tool_call_finished")

                    await asyncio.create_task(child())

            async def job_b() -> None:
                with safe_span(tracer, "assistant.turn", attributes={"assistant.task.id": 2}):
                    await ready_a.wait()
                    log.info("task_started")
                    ready_b.set()

            async def cancelled_job() -> None:
                with safe_span(tracer, "assistant.turn", attributes={"assistant.task.id": 3}) as span:
                    try:
                        await asyncio.Event().wait()
                    except asyncio.CancelledError:
                        span.set_status(trace.Status(StatusCode.ERROR))
                        raise

            c_task = asyncio.create_task(cancelled_job())
            await asyncio.sleep(0)
            c_task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await c_task

            await asyncio.gather(job_a(), job_b())
            assert not trace.get_current_span().get_span_context().is_valid
            return _parse_logs(stream)

    records = asyncio.run(run())
    a_start, b_start, a_child = records
    assert a_start["trace_id"] != b_start["trace_id"]
    assert a_child["trace_id"] == a_start["trace_id"]
    assert len(exporter.get_finished_spans()) == 3


def test_worker_span_status_semantics() -> None:
    provider, exporter = _new_provider()

    class _TurnStub:
        def __init__(self, *, fail: bool = False) -> None:
            self._fail = fail

        async def run(self, scope: Scope, text: str, *, deadline: Deadline) -> TurnResult:
            _ = (scope, text, deadline)
            if self._fail:
                msg = "model_budget_exceeded"
                raise AssistantError(msg, "Budget exhausted")
            return TurnResult(Transcript((TextMessage("user", "hi"), AssistantMessage("ok"))))

    async def run_job(
        job: Job,
        *,
        turn_fail: bool = False,
        finish_status: TerminalStatus | None = None,
        finish_error: BaseException | None = None,
        effect_status: KnownEffectStatus = "succeeded",
    ) -> None:
        dispatcher = ToolDispatcher(
            _WorkspaceStub(
                lambda _req: OperationResult(
                    "ok" if effect_status == "succeeded" else "failed",
                    {"path": "notes.txt"},
                    effect=EffectObservation(effect_status, {"path": "notes.txt"}),
                    cleanup="confirmed",
                )
            ),
            UnavailableExtensions(),
            _ReminderStub(),
            _ProposalStoreStub(),
            _JournalStub(),
        )
        worker = Worker(
            _WorkerStoreStub([job], finish_status=finish_status, finish_error=finish_error),
            _TurnStub(fail=turn_fail),
            dispatcher,
            owner_id="owner-1",
            authorization=_AUTH,
        )
        with use_tracer_provider(provider):
            task = asyncio.create_task(worker.run())
            try:
                await asyncio.sleep(0.08)
                if finish_error is not None:
                    await task
            finally:
                if not task.done():
                    task.cancel()
                await asyncio.gather(task, return_exceptions=True)

    async def run_all() -> None:
        future = datetime.now(UTC) + timedelta(minutes=5)
        await run_job(TurnJob(_scope(1), "cli", "ok", future))
        await run_job(TurnJob(_scope(2), "cli", "fail", future), turn_fail=True)
        await run_job(TurnJob(_scope(3), "cli", "cancel", future), finish_status="cancelled")
        s4 = _scope(4)
        await run_job(EffectJob(s4, "telegram", _make_proposal(s4), future), effect_status="uncertain")
        with pytest.raises(PersistenceError):
            await run_job(
                TurnJob(_scope(5), "cli", "err", future),
                finish_error=PersistenceError("store_unavailable", "PG down"),
            )

    asyncio.run(run_all())
    spans = exporter.get_finished_spans()
    by_task = {_attrs(s)["assistant.task.id"]: s for s in spans if s.name == "assistant.turn"}

    assert _attrs(by_task[1])["assistant.task.status"] == "completed"
    assert by_task[1].status.status_code == StatusCode.UNSET
    assert _attrs(by_task[2])["assistant.task.status"] == "failed"
    assert by_task[2].status.status_code == StatusCode.ERROR
    assert _attrs(by_task[3])["assistant.task.status"] == "cancelled"
    assert by_task[3].status.status_code == StatusCode.UNSET
    assert _attrs(by_task[5])["assistant.task.status"] == "aborted"
    assert by_task[5].status.status_code == StatusCode.ERROR

    effect_root = next(s for s in spans if s.name == "assistant.effect")
    assert _attrs(effect_root)["assistant.task.status"] == "uncertain"
    assert effect_root.status.status_code == StatusCode.ERROR


def test_dispatcher_span_status_semantics() -> None:
    provider, exporter = _new_provider()

    async def run_all() -> None:
        s6 = _scope(6)
        failing_dispatcher = ToolDispatcher(
            _WorkspaceStub(
                lambda _req: OperationResult(
                    "ok",
                    {"path": "notes.txt"},
                    effect=EffectObservation("succeeded", {"path": "notes.txt"}),
                    cleanup="confirmed",
                )
            ),
            UnavailableExtensions(),
            _ReminderStub(),
            _ProposalStoreStub(),
            _JournalStub(record_outcome_error=PersistenceError("store_unavailable", "DB fail")),
        )
        with use_tracer_provider(provider), pytest.raises(PersistenceError):
            await failing_dispatcher.execute_approved(s6, _make_proposal(s6), deadline=Deadline.after(5))

        proposal_dispatcher = ToolDispatcher(
            _WorkspaceStub(lambda _req: OperationResult("failed", {"code": "not_found"}, cleanup="confirmed")),
            UnavailableExtensions(),
            _ReminderStub(),
            _ProposalStoreStub(),
            _JournalStub(),
        )
        replace_args = encode_json(
            {
                "path": "notes.txt",
                "expected_version": "sha256:" + "a" * 64,
                "old_text": "a",
                "new_text": "b",
                "replace_all": False,
            }
        )
        with use_tracer_provider(provider):
            await proposal_dispatcher.invoke(
                _scope(7), ToolCall("c1", "file_replace", replace_args), ExtensionState(), deadline=Deadline.after(5)
            )
            await proposal_dispatcher.invoke(
                _scope(7), ToolCall("c2", "nonexistent_tool", "{}"), ExtensionState(), deadline=Deadline.after(5)
            )
            await proposal_dispatcher.invoke(
                _scope(7),
                ToolCall("c3", "file_read", encode_json({"path": "missing.txt"})),
                ExtensionState(),
                deadline=Deadline.after(5),
            )

    asyncio.run(run_all())
    spans = exporter.get_finished_spans()

    unrecorded_outcome = next(
        s for s in spans if s.name == "effect.record_outcome" and _attrs(s).get("assistant.effect.recorded") is False
    )
    assert unrecorded_outcome.status.status_code == StatusCode.ERROR
    unrecorded_exec = next(
        s for s in spans if s.name == "tool.execute_approved" and _attrs(s).get("assistant.tool.status") == "unrecorded"
    )
    assert "assistant.effect.status" not in _attrs(unrecorded_exec)

    proposed_span = next(
        s for s in spans if s.name == "tool.invoke" and _attrs(s).get("assistant.tool.status") == "proposed"
    )
    assert proposed_span.status.status_code == StatusCode.UNSET
    assert "assistant.effect.status" not in _attrs(proposed_span)

    denied_span = next(
        s for s in spans if s.name == "tool.invoke" and _attrs(s).get("assistant.tool.name") == "unknown_tool"
    )
    assert _attrs(denied_span)["assistant.tool.status"] == "denied"
    assert denied_span.status.status_code == StatusCode.UNSET

    failed_tool = next(
        s for s in spans if s.name == "tool.invoke" and _attrs(s).get("assistant.tool.status") == "failed"
    )
    assert failed_tool.status.status_code == StatusCode.ERROR


def test_gateway_docker_and_delivery_error_span_semantics(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    provider, exporter = _new_provider()

    def gw_transport(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/chat/completions":
            return httpx.Response(200, json={"choices": []})
        return httpx.Response(200, json={"total_tokens": 0})

    class _FailingOutbox:
        def __init__(self) -> None:
            self._items = [Delivery(uuid4(), 42, "hi", (), 1)]

        @staticmethod
        async def recover_deliveries() -> int:
            return 0

        async def claim_delivery(self) -> Delivery | None:
            return self._items.pop(0) if self._items else None

        @staticmethod
        async def finish_delivery(delivery: Delivery, result: SendResult) -> None:
            _ = (delivery, result)
            msg = "store_unavailable"
            raise PersistenceError(msg, "PG failed")

    class _UncertainTransport:
        @staticmethod
        async def send(delivery: Delivery, *, deadline: Deadline) -> SendResult:
            _ = (delivery, deadline)
            return SendResult("uncertain", error_code="delivery_unknown")

    async def run() -> None:
        gateway = LiteLLMGateway("http://127.0.0.1:4000", "sk-key", transport=httpx.MockTransport(gw_transport))
        with use_tracer_provider(provider):
            with pytest.raises(AssistantError):
                await gateway.complete(messages=(), tools=(), model="chat", max_output=16, deadline=Deadline.after(3))
            with pytest.raises(AssistantError):
                await gateway.count_tokens(messages=(), tools=(), model="chat", deadline=Deadline.after(3))
        await gateway.close()

        monkeypatch.setattr(
            "assistant.infrastructure.docker.workspace.inspect_local_image",
            AsyncMock(return_value="sha256:" + "a" * 64),
        )
        monkeypatch.setattr("assistant.infrastructure.docker.workspace.has_nested_mounts", lambda _p: False)
        monkeypatch.setattr(
            "assistant.infrastructure.docker.workspace.cleanup_docker_container",
            AsyncMock(side_effect=RuntimeError("RAW_CLEANUP_ERR")),
        )
        monkeypatch.setattr(
            "assistant.infrastructure.docker.runtime.resolve_local_docker_host",
            AsyncMock(return_value="unix:///var/run/docker.sock"),
        )
        monkeypatch.setattr(
            "assistant.infrastructure.docker.runtime.run_bounded_docker_command",
            AsyncMock(return_value=(0, "", "", False)),
        )
        rt = DockerContainerRuntime(limits=ContainerLimits())
        backend = DockerWorkspaceBackend({"ws-1": tmp_path}, runtime=rt, validate_paths=False)
        await backend.verify_ready(deadline=Deadline.after(5))
        with use_tracer_provider(provider):
            await backend.execute(_scope(9), WorkspaceRequest("file_tree", {"path": "."}), deadline=Deadline.after(5))

        sender = DeliverySender(_FailingOutbox(), _UncertainTransport())
        with use_tracer_provider(provider), pytest.raises(PersistenceError):
            await sender.run()

    asyncio.run(run())
    spans = exporter.get_finished_spans()

    chat_err = next(s for s in spans if s.name == "gateway.chat")
    assert chat_err.status.status_code == StatusCode.ERROR
    assert _attrs(chat_err)["assistant.error.code"] == "invalid_model_response"

    tc_err = next(s for s in spans if s.name == "gateway.token_count")
    assert tc_err.status.status_code == StatusCode.ERROR

    cleanup_err = next(s for s in spans if s.name == "docker.cleanup")
    assert _attrs(cleanup_err)["assistant.cleanup.status"] == "unconfirmed"
    assert _attrs(cleanup_err)["assistant.docker.blocked"] is True
    assert cleanup_err.status.status_code == StatusCode.ERROR

    deliv = next(s for s in spans if s.name == "delivery.send")
    assert _attrs(deliv)["assistant.delivery.send_status"] == "uncertain"
    assert _attrs(deliv)["assistant.delivery.outbox_recorded"] is False
    assert deliv.status.status_code == StatusCode.ERROR


def test_secrets_and_raw_exceptions_never_appear_in_spans_or_logs(monkeypatch: pytest.MonkeyPatch) -> None:
    provider, exporter = _new_provider()
    markers = (
        "123:MARKER_BOT_CREDENTIAL",
        "sk-MARKER-API-KEY",
        "postgresql://user:MARKER_PG_DSN@127.0.0.1:5432/db",
        "MARKER_USER_MESSAGE",
        "MARKER_SYSTEM_PROMPT",
        "MARKER_MODEL_COMPLETION",
        "MARKER_TOOL_ARGUMENTS",
        "MARKER_SHELL_SCRIPT",
        "MARKER_FILE_CONTENT",
        "MARKER_MCP_RESULT",
        "MARKER_MEMORY_TEXT",
        "MARKER_RAW_EXCEPTION_MSG",
        "untrusted_marker_code_99",
    )

    class _ExplodingTransport(httpx.AsyncBaseTransport):
        @override
        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            msg = f"Failure with {markers[11]} and {markers[1]} and {markers[0]}"
            raise httpx.ConnectError(msg, request=request)

    async def run() -> str:
        with _capture_json_logs("DEBUG") as stream, use_tracer_provider(provider):
            gateway = LiteLLMGateway("http://127.0.0.1:4000", markers[1], transport=_ExplodingTransport())
            tg_transport = TelegramTransport(markers[0], 42, transport=_ExplodingTransport())
            dispatcher = ToolDispatcher(
                _WorkspaceStub(
                    lambda _req: OperationResult(
                        "failed",
                        {"code": markers[12], "message": f"{markers[8]} {markers[9]}"},
                        cleanup="confirmed",
                    )
                ),
                UnavailableExtensions(),
                _ReminderStub(),
                _ProposalStoreStub(),
                _JournalStub(),
            )
            ctx_builder = ContextBuilder(
                _ContextStoreStub(
                    HistorySnapshot(
                        1,
                        Summary(1, markers[4]),
                        (HistoryItem(1, 1, "message", {"role": "user", "content": markers[3]}),),
                    )
                ),
                gateway,
                UnavailableExtensions(),
                limits=ContextLimits(window=4096, output=512, reserve=512, summary_output=256),
                timezone="UTC",
                embedding_model="embed",
                embedding_space="v1",
            )
            scope = _scope(99)
            await ctx_builder.begin(scope, markers[10], deadline=Deadline.after(5))
            messages: tuple[Object, ...] = (
                {"role": "system", "content": markers[4]},
                {"role": "user", "content": markers[5]},
            )
            with pytest.raises(AssistantError):
                await gateway.complete(
                    messages=messages,
                    tools=(),
                    model="assistant-chat",
                    max_output=64,
                    deadline=Deadline.after(5),
                )
            await dispatcher.invoke(
                scope,
                ToolCall("call-1", "shell_run", encode_json({"script": f"{markers[7]} {markers[6]}"})),
                ExtensionState(),
                deadline=Deadline.after(5),
            )
            await tg_transport.send_reply(TelegramReply(markers[3]), deadline=Deadline.after(5))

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
                AsyncMock(return_value=(0, "", "", False)),
            )
            mcp = DockerMCPRuntime()
            mcp_profile = ServerProfile("everything", "sha256:" + "a" * 64, frozenset({"echo"}))
            await mcp.verify_ready()
            monkeypatch.setattr(
                "assistant.infrastructure.docker.mcp.run_bounded_docker_command",
                AsyncMock(side_effect=RuntimeError(markers[11])),
            )
            monkeypatch.setattr(
                "assistant.infrastructure.docker.mcp.cleanup_docker_container",
                AsyncMock(return_value=CleanupResult(confirmed=False, reason=markers[11])),
            )
            with pytest.raises(FatalExecutionError):
                async with mcp.prepare(mcp_profile, deadline=Deadline.after(5)):
                    pass

            await gateway.close()
            await tg_transport.close()
            return stream.getvalue()

    raw_logs = asyncio.run(run())
    spans = exporter.get_finished_spans()
    assert spans

    all_span_text = "\n".join(
        "|".join(
            (
                s.name,
                repr(dict(s.attributes or {})),
                repr(dict(s.resource.attributes)),
                str(s.status.description or ""),
                repr([(e.name, dict(e.attributes or {})) for e in s.events]),
            )
        )
        for s in spans
    )

    for span in spans:
        assert not any(event.name == "exception" for event in span.events)
        assert span.status.description in {None, ""}

    for marker in markers:
        assert marker not in raw_logs
        assert marker not in all_span_text


def test_otlp_endpoint_validation_resource_and_lifecycle(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    env = _base_env(tmp_path)
    disabled_settings = load_settings(env)
    assert disabled_settings.otlp_endpoint is None
    assert not disabled_settings.otlp_configuration_invalid

    disabled_handle = configure_tracing(None)
    assert not disabled_handle.enabled
    disabled_handle.shutdown()
    disabled_handle.shutdown()

    before_threads = threading.active_count()
    monkeypatch.setattr(sys, "argv", ["assistant", "check-config"])
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
    assert bootstrap.main() == 0
    assert threading.active_count() == before_threads
    assert "Configuration syntax is valid" in capsys.readouterr().out

    for bad_endpoint in (
        "ftp://127.0.0.1:4318",
        "http://user:pass@127.0.0.1:4318",
        "http://127.0.0.1:4318?query=1",
        "http://127.0.0.1:4318#fragment",
        "http://127.0.0.1:99999",
        "http://127.0.0.1:4318/v1/traces",
        "http://127.0.0.1:4318/a/../b",
        " http://127.0.0.1:4318 ",
    ):
        with pytest.raises(TracingConfigurationError):
            load_settings({**env, "OTEL_EXPORTER_OTLP_ENDPOINT": bad_endpoint})

        tolerated = load_settings({**env, "OTEL_EXPORTER_OTLP_ENDPOINT": bad_endpoint}, tolerate_invalid_otlp=True)
        assert tolerated.otlp_endpoint is None
        assert tolerated.otlp_configuration_invalid

    monkeypatch.setenv("OTEL_SERVICE_NAME", "spoofed-service")
    monkeypatch.setenv("OTEL_RESOURCE_ATTRIBUTES", "os.user=attacker,db.url=secret")
    resource = build_resource()
    assert resource.attributes["service.name"] == "barmaley-ai"
    assert resource.attributes["service.namespace"] == "barmaley"
    assert "os.user" not in resource.attributes
    assert "db.url" not in resource.attributes


def _hung_shutdown_child(port: int) -> None:
    configure_logging("INFO")
    handle = configure_tracing(f"http://127.0.0.1:{port}")
    assert handle.enabled
    assert configure_tracing("http://127.0.0.1:1") is handle

    tracer = get_tracer("test.hung")
    with safe_span(tracer, "assistant.turn"):
        pass

    started = monotonic()
    handle.shutdown(timeout_seconds=1.2)
    handle.shutdown(timeout_seconds=1.2)
    elapsed = monotonic() - started
    assert elapsed < 2.5


def test_tracing_shutdown_is_bounded_when_endpoint_hangs() -> None:
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.bind(("127.0.0.1", 0))
    server.listen(4)
    port = server.getsockname()[1]
    accepted: list[socket.socket] = []
    stop_accept = threading.Event()

    def accept_loop() -> None:
        server.settimeout(0.2)
        while not stop_accept.is_set():
            try:
                conn, _ = server.accept()
                accepted.append(conn)
            except TimeoutError:
                continue
            except OSError:
                break

    acceptor = threading.Thread(target=accept_loop, daemon=True)
    acceptor.start()

    ctx = multiprocessing.get_context("spawn")
    proc = ctx.Process(target=_hung_shutdown_child, args=(port,))
    try:
        proc.start()
        proc.join(timeout=8.0)
        if proc.is_alive():
            proc.kill()
            proc.join(timeout=1.0)
            msg = "Child process hung during tracing shutdown"
            raise AssertionError(msg)
        assert proc.exitcode == 0
    finally:
        stop_accept.set()
        acceptor.join(timeout=1.0)
        for conn in accepted:
            conn.close()
        server.close()


@pytest.mark.parametrize(
    "bad_endpoint",
    [
        "http://[::1",
        "http://[::1:4318",
        "http://127.0.0.1:abc",
        "http://127.0.0.1:0",
        "http://127.0.0.1:99999",
        "http://user:MARKER_OTLP_PASS@127.0.0.1:4318",
        "http://127.0.0.1:4318/v1/traces",
    ],
)
def test_malformed_otlp_endpoint_normalized_to_tracing_configuration_error(tmp_path: Path, bad_endpoint: str) -> None:
    env = _base_env(tmp_path)

    with pytest.raises(TracingConfigurationError) as exc_info:
        load_settings({**env, "OTEL_EXPORTER_OTLP_ENDPOINT": bad_endpoint})

    assert bad_endpoint not in str(exc_info.value)
    assert "MARKER_OTLP_PASS" not in str(exc_info.value)

    tolerated = load_settings({**env, "OTEL_EXPORTER_OTLP_ENDPOINT": bad_endpoint}, tolerate_invalid_otlp=True)
    assert tolerated.otlp_endpoint is None
    assert tolerated.otlp_configuration_invalid


@pytest.mark.parametrize(
    "ambient_var",
    [
        "OTEL_EXPORTER_OTLP_HEADERS",
        "OTEL_EXPORTER_OTLP_TRACES_HEADERS",
        "OTEL_EXPORTER_OTLP_CERTIFICATE",
        "OTEL_EXPORTER_OTLP_TRACES_CERTIFICATE",
        "OTEL_EXPORTER_OTLP_CLIENT_KEY",
        "OTEL_EXPORTER_OTLP_TRACES_CLIENT_KEY",
        "OTEL_EXPORTER_OTLP_CLIENT_CERTIFICATE",
        "OTEL_EXPORTER_OTLP_TRACES_CLIENT_CERTIFICATE",
    ],
)
def test_unsupported_ambient_otlp_env_vars_rejected_when_tracing_enabled(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, ambient_var: str
) -> None:
    env = _base_env(tmp_path)
    disabled = load_settings({**env, ambient_var: "MARKER_AMBIENT_SECRET"})
    assert disabled.otlp_endpoint is None
    assert not disabled.otlp_configuration_invalid

    enabled_env = {**env, "OTEL_EXPORTER_OTLP_ENDPOINT": "http://127.0.0.1:4318", ambient_var: "MARKER_AMBIENT_SECRET"}
    with pytest.raises(TracingConfigurationError) as exc_info:
        load_settings(enabled_env)
    assert "MARKER_AMBIENT_SECRET" not in str(exc_info.value)

    tolerated = load_settings(enabled_env, tolerate_invalid_otlp=True)
    assert tolerated.otlp_endpoint is None
    assert tolerated.otlp_configuration_invalid

    monkeypatch.setenv(ambient_var, "MARKER_AMBIENT_SECRET")
    with pytest.raises(ValueError, match="Unsupported ambient OTLP"):
        create_otlp_exporter("http://127.0.0.1:4318")


def test_create_otlp_exporter_disables_trust_env_and_closes_session(monkeypatch: pytest.MonkeyPatch) -> None:
    created: list[requests.Session] = []
    closed = False
    original_session = requests.Session

    class _TrackedSession(original_session):
        def __init__(self) -> None:
            super().__init__()
            created.append(self)

        @override
        def close(self) -> None:
            nonlocal closed
            closed = True
            super().close()

    monkeypatch.setattr("assistant.infrastructure.telemetry.tracing.requests.Session", _TrackedSession)

    exporter = create_otlp_exporter("http://127.0.0.1:4318")
    assert len(created) == 1
    assert created[0].trust_env is False
    assert not closed

    exporter.shutdown()
    assert closed


class _ReclassifyingStore:
    def __init__(
        self,
        job: Job,
        *,
        returned_status: TerminalStatus,
        cancel_flag: bool = False,
        finish_exc: BaseException | None = None,
    ) -> None:
        self._jobs = [job]
        self._returned_status = returned_status
        self._cancel_flag = cancel_flag
        self._finish_exc = finish_exc

    @asynccontextmanager
    async def worker_guard(self) -> AsyncGenerator[WorkerQueue]:
        yield _QueueStub(self._jobs)

    async def cancel_requested(self, scope: Scope) -> bool:
        _ = scope
        return self._cancel_flag

    async def finish(self, scope: Scope, outcome: TaskOutcome) -> TerminalStatus:
        _ = (scope, outcome)
        if self._finish_exc is not None:
            raise self._finish_exc
        return self._returned_status


class _SimpleTurnStub:
    def __init__(self, *, fail_code: str | None = None, wait_forever: bool = False) -> None:
        self._fail_code = fail_code
        self._wait_forever = wait_forever

    async def run(self, scope: Scope, text: str, *, deadline: Deadline) -> TurnResult:
        _ = (scope, text, deadline)
        if self._wait_forever:
            await asyncio.sleep(10)
        if self._fail_code is not None:
            raise AssistantError(self._fail_code, "simulated failure")
        return TurnResult(Transcript((TextMessage("user", text), AssistantMessage("ok"))), ())


class _UnusedEffectStub:
    @staticmethod
    async def execute_approved(scope: Scope, proposal: Proposal, *, deadline: Deadline) -> ApprovedResult:
        _ = (scope, proposal, deadline)
        msg = "unused"
        raise AssertionError(msg)


async def _run_reclassification_case(
    provider: TracerProvider,
    store: _ReclassifyingStore,
    turn: _SimpleTurnStub,
    *,
    expect_error: type[BaseException] | None = None,
) -> None:
    worker = Worker(store, turn, _UnusedEffectStub(), owner_id="owner-1", authorization=_AUTH)
    with use_tracer_provider(provider):
        task = asyncio.create_task(worker.run())
        try:
            await asyncio.sleep(0.08)
        finally:
            if not task.done():
                task.cancel()
            (result,) = await asyncio.gather(task, return_exceptions=True)
            if expect_error is not None:
                assert isinstance(result, expect_error)


def test_worker_span_reclassification_and_pre_finish_cancellation() -> None:
    provider, exporter = _new_provider()
    future = datetime.now(UTC) + timedelta(minutes=5)

    async def run_all() -> None:
        await _run_reclassification_case(
            provider,
            _ReclassifyingStore(TurnJob(_scope(101), "cli", "hi", future), returned_status="uncertain"),
            _SimpleTurnStub(fail_code="gateway_unavailable"),
        )
        await _run_reclassification_case(
            provider,
            _ReclassifyingStore(
                TurnJob(_scope(102), "cli", "hi", future), returned_status="uncertain", cancel_flag=True
            ),
            _SimpleTurnStub(wait_forever=True),
        )
        await _run_reclassification_case(
            provider,
            _ReclassifyingStore(TurnJob(_scope(103), "cli", "hi", future), returned_status="cancelled"),
            _SimpleTurnStub(),
        )
        await _run_reclassification_case(
            provider,
            _ReclassifyingStore(TurnJob(_scope(104), "cli", "hi", future), returned_status="cancelled"),
            _SimpleTurnStub(fail_code="gateway_unavailable"),
        )
        await _run_reclassification_case(
            provider,
            _ReclassifyingStore(
                TurnJob(_scope(105), "cli", "hi", future),
                returned_status="failed",
                finish_exc=PersistenceError("store_unavailable", "pg down"),
            ),
            _SimpleTurnStub(),
            expect_error=PersistenceError,
        )
        await _run_reclassification_case(
            provider,
            _ReclassifyingStore(
                TurnJob(_scope(106), "cli", "hi", future),
                returned_status="completed",
                finish_exc=asyncio.CancelledError(),
            ),
            _SimpleTurnStub(),
        )

    asyncio.run(run_all())
    spans = exporter.get_finished_spans()
    roots = {_attrs(s)["assistant.task.id"]: s for s in spans if s.name == "assistant.turn"}
    finishes = {_attrs(s)["assistant.task.id"]: s for s in spans if s.name == "task.finish"}

    for span in (roots[101], finishes[101], roots[102], finishes[102]):
        assert _attrs(span)["assistant.task.status"] == "uncertain"
        assert _attrs(span)["assistant.error.code"] == "effect_uncertain"
        assert span.status.status_code == StatusCode.ERROR

    for span in (roots[103], finishes[103], roots[104], finishes[104]):
        assert _attrs(span)["assistant.task.status"] == "cancelled"
        assert "assistant.error.code" not in _attrs(span)
        assert span.status.status_code == StatusCode.UNSET

    for span in (roots[105], finishes[105]):
        assert _attrs(span)["assistant.task.status"] == "aborted"
        assert _attrs(span)["assistant.error.code"] == "store_unavailable"
        assert span.status.status_code == StatusCode.ERROR

    for span in (roots[106], finishes[106]):
        assert _attrs(span)["assistant.task.status"] == "aborted"
        assert _attrs(span)["assistant.error.code"] == "cancelled"
        assert span.status.status_code == StatusCode.ERROR


def test_tracing_handle_shutdown_handles_force_flush_outcomes() -> None:
    class _FakeProvider(TracerProvider):
        def __init__(self, flush_action: Callable[[int], bool]) -> None:
            super().__init__(resource=build_resource(), shutdown_on_exit=False)
            self._flush_action = flush_action
            self.shutdown_called = False

        @override
        def force_flush(self, timeout_millis: int = 30000) -> bool:
            return self._flush_action(timeout_millis)

        @override
        def shutdown(self) -> None:
            self.shutdown_called = True

    with _capture_json_logs("WARNING") as stream:
        ok_provider = _FakeProvider(lambda _ms: True)
        TracingHandle(provider=ok_provider).shutdown(timeout_seconds=1.0)
        assert ok_provider.shutdown_called
        assert _parse_logs(stream) == []

    with _capture_json_logs("WARNING") as stream:
        false_provider = _FakeProvider(lambda _ms: False)
        TracingHandle(provider=false_provider).shutdown(timeout_seconds=1.0)
        records = _parse_logs(stream)
        assert any(r["event"] == "trace_flush_failed" and r["error_code"] == "trace_flush_failed" for r in records)

    def _raise_flush(_ms: int) -> bool:
        msg = "MARKER_FLUSH_SECRET"
        raise RuntimeError(msg)

    with _capture_json_logs("WARNING") as stream:
        err_provider = _FakeProvider(_raise_flush)
        TracingHandle(provider=err_provider).shutdown(timeout_seconds=1.0)
        records = _parse_logs(stream)
        assert any(r["event"] == "trace_flush_failed" and r["error_code"] == "trace_flush_error" for r in records)
        assert "MARKER_FLUSH_SECRET" not in stream.getvalue()

    release = threading.Event()
    try:
        with _capture_json_logs("WARNING") as stream:
            slow_provider = _FakeProvider(lambda _ms: release.wait(2.0))
            started = monotonic()
            TracingHandle(provider=slow_provider).shutdown(timeout_seconds=0.2)
            elapsed = monotonic() - started
            records = _parse_logs(stream)
            assert any(
                r["event"] == "trace_flush_timeout" and r["error_code"] == "trace_flush_timeout" for r in records
            )
            assert elapsed < 0.8
    finally:
        release.set()
