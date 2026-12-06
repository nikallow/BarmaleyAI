import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable, Sequence
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import pytest

from assistant.agent.loop import AgentLoop
from assistant.application.scheduler import Scheduler
from assistant.application.worker import Worker
from assistant.channels.delivery import DeliverySender
from assistant.domain.delivery import Delivery, SendResult
from assistant.domain.errors import (
    AssistantError,
    ConflictError,
    FatalExecutionError,
    PersistenceError,
    UnavailableError,
)
from assistant.domain.extensions import ExtensionState
from assistant.domain.identity import Authorization, Scope
from assistant.domain.json import Object, encode_json
from assistant.domain.memory import Embedding
from assistant.domain.messages import AssistantMessage, Message, ModelResponse, TextMessage, ToolCall, Transcript, Usage
from assistant.domain.reminders import Reminder
from assistant.domain.tasks import EffectJob, Job, Proposal, TaskOutcome, TerminalStatus, TurnJob, TurnResult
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
from assistant.tools.dispatcher import ToolDispatcher
from assistant.tools.ports import EffectObserver

_AUTH = Authorization("ws-1", frozenset({"file.write", "reminder.write"}), "1", "1")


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


class _FakeQueue:
    def __init__(self, jobs: Sequence[Job], *, lose_ownership_after: int | None = None) -> None:
        self._jobs = list(jobs)
        self._lose_after = lose_ownership_after
        self.ownership_checks = 0
        self.recovered = 0
        self.claimed: list[int] = []

    async def check_ownership(self) -> None:
        self.ownership_checks += 1
        if self._lose_after is not None and self.ownership_checks > self._lose_after:
            msg = "worker_ownership_lost"
            raise FatalExecutionError(msg, "Advisory lock lost")

    async def recover(self) -> None:
        self.recovered += 1

    async def claim(self, *, execution_seconds: float) -> Job | None:
        _ = execution_seconds
        if not self._jobs:
            return None

        job = self._jobs.pop(0)
        self.claimed.append(job.scope.task_id)
        return job


class _FakeWorkerStore:
    def __init__(
        self,
        jobs: Sequence[Job],
        *,
        cancel_tasks: set[int] | None = None,
        finish_error: BaseException | None = None,
        lose_ownership_after: int | None = None,
    ) -> None:
        self.queue = _FakeQueue(jobs, lose_ownership_after=lose_ownership_after)
        self._cancel_tasks = cancel_tasks or set()
        self._finish_error = finish_error
        self.guard_held = False
        self.finished: list[tuple[int, TaskOutcome]] = []

    @asynccontextmanager
    async def worker_guard(self) -> AsyncGenerator[_FakeQueue]:
        self.guard_held = True
        try:
            yield self.queue
        finally:
            self.guard_held = False

    async def cancel_requested(self, scope: Scope) -> bool:
        return scope.task_id in self._cancel_tasks

    async def finish(self, scope: Scope, outcome: TaskOutcome) -> TerminalStatus:
        if self._finish_error is not None:
            raise self._finish_error

        self.finished.append((scope.task_id, outcome))
        return outcome.status


class _FakeReminderOutbox:
    def __init__(self) -> None:
        self.enqueued = 0
        self.pending: list[Delivery] = []
        self.sent: list[UUID] = []

    async def enqueue_due(self, *, destination: int, limit: int) -> int:
        _ = limit
        if self.enqueued > 0:
            return 0

        self.enqueued += 1
        self.pending.append(
            Delivery(
                id=uuid4(),
                destination=destination,
                text="Reminder due",
                buttons=(),
                attempt_count=1,
            )
        )

        return 1

    @staticmethod
    async def recover_deliveries() -> int:
        return 0

    async def claim_delivery(self) -> Delivery | None:
        if not self.pending:
            return None
        return self.pending.pop(0)

    async def finish_delivery(self, delivery: Delivery, result: SendResult) -> None:
        if result.status == "sent":
            self.sent.append(delivery.id)


class _FakeTransport:
    @staticmethod
    async def send(delivery: Delivery, *, deadline: Deadline) -> SendResult:
        _ = (delivery, deadline)
        return SendResult("sent", external_message_id=101)


class _StubTurnExecutor:
    def __init__(self, handler: BaseException | Callable[[], Awaitable[TurnResult]]) -> None:
        self._handler = handler

    async def run(self, scope: Scope, text: str, *, deadline: Deadline) -> TurnResult:
        _ = (scope, text, deadline)
        if isinstance(self._handler, BaseException):
            raise self._handler
        return await self._handler()


class _StubEffectExecutor:
    def __init__(self, handler: BaseException | Callable[[], Awaitable[ApprovedResult]]) -> None:
        self._handler = handler

    async def execute_approved(self, scope: Scope, proposal: Proposal, *, deadline: Deadline) -> ApprovedResult:
        _ = (scope, proposal, deadline)
        if isinstance(self._handler, BaseException):
            raise self._handler
        return await self._handler()


def test_worker_blocked_at_startup_keeps_scheduler_and_delivery_running() -> None:
    scope = _scope(1)
    job = TurnJob(scope, "cli", "hello", datetime.now(UTC) + timedelta(minutes=5))
    store = _FakeWorkerStore([job])
    outbox = _FakeReminderOutbox()
    delivered = asyncio.Event()

    async def _run() -> None:
        worker = Worker(
            store,
            _StubTurnExecutor(AssertionError("must not run")),
            _StubEffectExecutor(AssertionError("must not run")),
            owner_id="owner-1",
            authorization=_AUTH,
            is_blocked=lambda: "Refusing to start with leftover containers: barmaley-sbx-1",
        )
        scheduler = Scheduler(outbox, destination=42)
        sender = DeliverySender(outbox, _FakeTransport())

        tasks = [
            asyncio.create_task(worker.run()),
            asyncio.create_task(scheduler.run()),
            asyncio.create_task(sender.run()),
        ]
        try:
            for _ in range(40):
                if outbox.sent:
                    delivered.set()
                    break
                await asyncio.sleep(0.05)

            assert delivered.is_set()
            assert store.guard_held is True
            assert store.queue.recovered == 1
            assert store.queue.claimed == []
            assert worker.blocked_reason is not None
            assert "leftover" in worker.blocked_reason
            assert not tasks[0].done()
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

    asyncio.run(_run())


def test_worker_unconfirmed_cleanup_blocks_next_task_but_keeps_scheduler_and_delivery() -> None:
    scope1 = _scope(1)
    scope2 = _scope(2)
    job1 = EffectJob(scope1, "cli", _proposal(scope1), datetime.now(UTC) + timedelta(minutes=5))
    job2 = TurnJob(scope2, "cli", "next", datetime.now(UTC) + timedelta(minutes=5))
    store = _FakeWorkerStore([job1, job2])
    outbox = _FakeReminderOutbox()

    async def _effect_unconfirmed() -> ApprovedResult:
        await asyncio.sleep(0)
        return ApprovedResult(
            content={"path": "notes.txt", "version": "sha256:new"},
            effect=EffectObservation("succeeded", {"path": "notes.txt", "version": "sha256:new"}),
            cleanup="unconfirmed",
        )

    async def _run() -> None:
        worker = Worker(
            store,
            _StubTurnExecutor(AssertionError("second task must not execute")),
            _StubEffectExecutor(_effect_unconfirmed),
            owner_id="owner-1",
            authorization=_AUTH,
        )
        scheduler = Scheduler(outbox, destination=42)
        sender = DeliverySender(outbox, _FakeTransport())

        tasks = [
            asyncio.create_task(worker.run()),
            asyncio.create_task(scheduler.run()),
            asyncio.create_task(sender.run()),
        ]
        try:
            for _ in range(40):
                if outbox.sent and store.finished:
                    break
                await asyncio.sleep(0.05)

            assert outbox.sent
            assert store.queue.claimed == [1]
            assert len(store.finished) == 1
            task_id, outcome = store.finished[0]
            assert task_id == 1
            assert outcome.status == "failed"
            assert outcome.error_code == "cleanup_unconfirmed"
            assert outcome.events
            assert outcome.events[0].data["effect"] == "succeeded"
            assert worker.blocked_reason is not None
            assert store.guard_held is True
            assert not tasks[0].done()
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

    asyncio.run(_run())


def test_worker_cancel_during_unconfirmed_cleanup_blocks_next_task() -> None:
    scope1 = _scope(1)
    scope2 = _scope(2)
    job1 = TurnJob(scope1, "cli", "first", datetime.now(UTC) + timedelta(minutes=5))
    job2 = TurnJob(scope2, "cli", "second", datetime.now(UTC) + timedelta(minutes=5))
    store = _FakeWorkerStore([job1, job2], cancel_tasks={1})
    runtime_blocked: list[str] = []

    async def _slow_turn_with_unconfirmed_cleanup() -> TurnResult:
        try:
            await asyncio.sleep(10)
        except asyncio.CancelledError:
            runtime_blocked.append("Cleanup unconfirmed after cancel")
            raise
        msg = "unreachable"
        raise AssertionError(msg)

    async def _run() -> None:
        worker = Worker(
            store,
            _StubTurnExecutor(_slow_turn_with_unconfirmed_cleanup),
            _StubEffectExecutor(AssertionError("unused")),
            owner_id="owner-1",
            authorization=_AUTH,
            is_blocked=lambda: runtime_blocked[0] if runtime_blocked else None,
        )
        task = asyncio.create_task(worker.run())
        try:
            for _ in range(40):
                if store.finished:
                    break
                await asyncio.sleep(0.05)
            await asyncio.sleep(0.15)

            assert store.queue.claimed == [1]
            assert len(store.finished) == 1
            assert store.finished[0][1].status == "cancelled"
            assert store.finished[0][1].error_code == "cleanup_unconfirmed"
            assert worker.blocked_reason == "Cleanup unconfirmed after cancel"
            assert store.guard_held is True
            assert not task.done()
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    asyncio.run(_run())


def test_worker_ownership_loss_propagates() -> None:
    store = _FakeWorkerStore([], lose_ownership_after=1)
    worker = Worker(
        store,
        _StubTurnExecutor(AssertionError("unused")),
        _StubEffectExecutor(AssertionError("unused")),
        owner_id="owner-1",
        authorization=_AUTH,
        is_blocked=lambda: "Docker blocked",
    )

    with pytest.raises(FatalExecutionError, match="Advisory lock lost"):
        asyncio.run(worker.run())


def test_worker_propagates_persistence_error_and_continues_on_normal_task_error() -> None:
    scope1 = _scope(1)
    job1 = TurnJob(scope1, "cli", "hello", datetime.now(UTC) + timedelta(minutes=5))
    store = _FakeWorkerStore([job1])
    worker = Worker(
        store,
        _StubTurnExecutor(PersistenceError("store_unavailable", "DB down during history read")),
        _StubEffectExecutor(AssertionError("unused")),
        owner_id="owner-1",
        authorization=_AUTH,
    )

    with pytest.raises(PersistenceError, match="DB down"):
        asyncio.run(worker.run())

    assert store.finished == []

    # PersistenceError during finish() also propagates
    async def _ok_turn() -> TurnResult:
        await asyncio.sleep(0)
        return TurnResult(Transcript((TextMessage("user", "hello"), AssistantMessage("ok"))))

    store2 = _FakeWorkerStore(
        [TurnJob(scope1, "cli", "hello", datetime.now(UTC) + timedelta(minutes=5))],
        finish_error=PersistenceError("store_unavailable", "DB down on finish"),
    )
    worker2 = Worker(
        store2,
        _StubTurnExecutor(_ok_turn),
        _StubEffectExecutor(AssertionError("unused")),
        owner_id="owner-1",
        authorization=_AUTH,
    )

    with pytest.raises(PersistenceError, match="DB down on finish"):
        asyncio.run(worker2.run())

    # Normal AssistantError finishes task as failed and continues to the next task
    scope2 = _scope(2)
    jobs = [
        TurnJob(scope1, "cli", "fail", datetime.now(UTC) + timedelta(minutes=5)),
        TurnJob(scope2, "cli", "ok", datetime.now(UTC) + timedelta(minutes=5)),
    ]
    call_count = 0

    async def _fail_then_ok() -> TurnResult:
        nonlocal call_count
        await asyncio.sleep(0)
        call_count += 1
        if call_count == 1:
            msg = "model_budget_exceeded"
            raise AssistantError(msg, "Budget exceeded")
        return TurnResult(Transcript((TextMessage("user", "ok"), AssistantMessage("done"))))

    store3 = _FakeWorkerStore(jobs)
    worker3 = Worker(
        store3,
        _StubTurnExecutor(_fail_then_ok),
        _StubEffectExecutor(AssertionError("unused")),
        owner_id="owner-1",
        authorization=_AUTH,
    )

    async def _run_two() -> None:
        task = asyncio.create_task(worker3.run())
        try:
            for _ in range(40):
                if len(store3.finished) == 2:
                    break
                await asyncio.sleep(0.05)
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    asyncio.run(_run_two())

    assert [tid for tid, _ in store3.finished] == [1, 2]
    assert store3.finished[0][1].status == "failed"
    assert store3.finished[1][1].status == "completed"


class _StubWorkspace:
    def __init__(self, *, available: bool = True) -> None:
        self._available = available
        self.executed = 0

    @property
    def available(self) -> bool:
        return self._available

    async def execute(
        self,
        scope: Scope,
        request: WorkspaceRequest,
        *,
        deadline: Deadline,
        observe: EffectObserver | None = None,
    ) -> OperationResult:
        _ = (scope, request, deadline)
        self.executed += 1
        res_obj: Object = {"path": "notes.txt", "version": "sha256:new"}

        if observe is not None:
            await observe("succeeded", res_obj)

        return OperationResult("ok", res_obj, effect=EffectObservation("succeeded", res_obj), cleanup="confirmed")


class _StubReminders:
    def __init__(self, *, preview_error: BaseException | None = None) -> None:
        self._preview_error = preview_error

    @property
    def configured(self) -> bool:
        return True

    @staticmethod
    async def list(owner_id: str) -> tuple[Reminder, ...]:
        _ = owner_id
        return ()

    async def preview(self, scope: Scope, name: str, arguments: Object) -> Object:
        _ = (scope, name, arguments)
        if self._preview_error is not None:
            raise self._preview_error
        return {"ok": True}

    @staticmethod
    async def apply(scope: Scope, proposal: Proposal) -> OperationResult:
        _ = (scope, proposal)
        return OperationResult("ok", {"ok": True}, effect=EffectObservation("succeeded", {"ok": True}))


class _StubProposalStore:
    def __init__(self, *, error: BaseException | None = None) -> None:
        self._error = error

    async def create_proposal(
        self, scope: Scope, *, tool_name: str, arguments: Object, preview: Object, expires_at: datetime
    ) -> Proposal:
        if self._error is not None:
            raise self._error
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
    def __init__(
        self, *, intent_error: BaseException | None = None, outcome_error: BaseException | None = None
    ) -> None:
        self._intent_error = intent_error
        self._outcome_error = outcome_error

    async def record_intent(self, scope: Scope, *, tool_name: str, invocation_key: str) -> EffectIntent:
        _ = (scope, tool_name, invocation_key)
        if self._intent_error is not None:
            raise self._intent_error
        return EffectIntent(id=uuid4(), status="pending", created=True)

    async def record_outcome(self, effect_id: UUID, status: KnownEffectStatus, result: Object) -> None:
        _ = (effect_id, status, result)
        if self._outcome_error is not None:
            raise self._outcome_error


def test_dispatcher_distinguishes_persistence_errors_from_recoverable_tool_errors() -> None:
    scope = _scope(1)
    deadline = Deadline.after(10)
    replace_call = ToolCall(
        "c1",
        "file_replace",
        encode_json(
            {
                "path": "notes.txt",
                "expected_version": "sha256:" + "a" * 64,
                "old_text": "old",
                "new_text": "new",
                "replace_all": False,
            }
        ),
    )

    # 1. PersistenceError during create_proposal must NOT become ToolResult
    dispatcher_prop_err = ToolDispatcher(
        _StubWorkspace(),
        UnavailableExtensions(),
        _StubReminders(),
        _StubProposalStore(error=PersistenceError("store_unavailable", "PG down")),
        _StubJournal(),
    )

    with pytest.raises(PersistenceError, match="PG down"):
        asyncio.run(dispatcher_prop_err.invoke(scope, replace_call, ExtensionState(), deadline=deadline))

    # 2. PersistenceError during record_intent must prevent external execution
    ws = _StubWorkspace()
    dispatcher_intent_err = ToolDispatcher(
        ws,
        UnavailableExtensions(),
        _StubReminders(),
        _StubProposalStore(),
        _StubJournal(intent_error=PersistenceError("store_unavailable", "Cannot record intent")),
    )

    with pytest.raises(PersistenceError, match="Cannot record intent"):
        asyncio.run(dispatcher_intent_err.execute_approved(scope, _proposal(scope), deadline=deadline))

    assert ws.executed == 0

    # 3. PersistenceError during record_outcome propagates out of execute_approved
    dispatcher_outcome_err = ToolDispatcher(
        _StubWorkspace(),
        UnavailableExtensions(),
        _StubReminders(),
        _StubProposalStore(),
        _StubJournal(outcome_error=PersistenceError("store_unavailable", "Cannot record outcome")),
    )

    with pytest.raises(PersistenceError, match="Cannot record outcome"):
        asyncio.run(dispatcher_outcome_err.execute_approved(scope, _proposal(scope), deadline=deadline))

    # 4. Domain ConflictError and non-persistence UnavailableError remain normal ToolResult
    cancel_call = ToolCall("c2", "cancel_reminder", encode_json({"id": str(uuid4())}))
    dispatcher_conflict = ToolDispatcher(
        _StubWorkspace(),
        UnavailableExtensions(),
        _StubReminders(preview_error=ConflictError("reminder_already_enqueued", "Already enqueued")),
        _StubProposalStore(),
        _StubJournal(),
    )

    conflict_res = asyncio.run(dispatcher_conflict.invoke(scope, cancel_call, ExtensionState(), deadline=deadline))

    assert conflict_res.status == "failed"
    assert conflict_res.content["code"] == "reminder_already_enqueued"

    dispatcher_unavail = ToolDispatcher(
        _StubWorkspace(),
        UnavailableExtensions(),
        _StubReminders(preview_error=UnavailableError("optional_unavailable", "Optional service down")),
        _StubProposalStore(),
        _StubJournal(),
    )

    unavail_res = asyncio.run(dispatcher_unavail.invoke(scope, cancel_call, ExtensionState(), deadline=deadline))

    assert unavail_res.status == "failed"
    assert unavail_res.content["code"] == "optional_unavailable"


class _LoopGateway:
    def __init__(self) -> None:
        self.calls = 0

    async def complete(
        self,
        *,
        messages: Sequence[Object],
        tools: Sequence[Object],
        model: str,
        max_output: int,
        deadline: Deadline,
    ) -> ModelResponse:
        _ = (messages, tools, model, max_output, deadline)
        self.calls += 1
        return ModelResponse(
            AssistantMessage(None, (ToolCall("c1", "first_tool", "{}"), ToolCall("c2", "second_tool", "{}"))),
            "tool_calls",
            Usage(1, 1),
        )

    @staticmethod
    async def count_tokens(
        *, messages: Sequence[Object], tools: Sequence[Object], model: str, deadline: Deadline
    ) -> int:
        _ = (messages, tools, model, deadline)
        return 10

    @staticmethod
    async def embed(*, text: str, model: str, space: str, deadline: Deadline) -> Embedding:
        _ = (text, model, space, deadline)
        return Embedding("s", (1.0,))


class _LoopContextSession:
    def __init__(self) -> None:
        self._extensions = ExtensionState()

    @property
    def extensions(self) -> ExtensionState:
        return self._extensions

    @staticmethod
    async def prepare(current: Sequence[Message], tools: Sequence[Object], *, deadline: Deadline) -> tuple[Object, ...]:
        _ = (current, tools, deadline)
        return ({"role": "user", "content": "hi"},)


class _LoopContextProvider:
    @staticmethod
    async def begin(scope: Scope, text: str, *, deadline: Deadline) -> _LoopContextSession:
        _ = (scope, text, deadline)
        return _LoopContextSession()


class _LoopFailingDispatcher:
    def __init__(self) -> None:
        self.invoked: list[str] = []

    @staticmethod
    def schemas(scope: Scope, extensions: ExtensionState) -> tuple[Object, ...]:
        _ = (scope, extensions)
        return ({"type": "function", "function": {"name": "first_tool"}},)

    async def invoke(
        self, scope: Scope, call: ToolCall, extensions: ExtensionState, *, deadline: Deadline
    ) -> ToolResult:
        _ = (scope, extensions, deadline)
        self.invoked.append(call.name)
        msg = "store_unavailable"
        raise PersistenceError(msg, "PostgreSQL unavailable")


def test_agent_loop_stops_immediately_on_persistence_error() -> None:
    scope = _scope(1)
    gateway = _LoopGateway()
    dispatcher = _LoopFailingDispatcher()
    loop = AgentLoop(gateway, _LoopContextProvider(), dispatcher, max_output=128)

    with pytest.raises(PersistenceError, match="PostgreSQL unavailable"):
        asyncio.run(loop.run(scope, "hi", deadline=Deadline.after(10)))

    assert gateway.calls == 1
    assert dispatcher.invoked == ["first_tool"]
