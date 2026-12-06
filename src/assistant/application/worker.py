import asyncio
import logging
from collections.abc import Callable, Sequence
from contextlib import suppress
from datetime import UTC, datetime
from time import monotonic
from typing import Literal, NoReturn

from opentelemetry.trace import Span, Tracer

from assistant.application.ports import EffectExecutor, TurnExecutor, WorkerQueue, WorkerStore
from assistant.domain.errors import AssistantError, FatalExecutionError, PersistenceError
from assistant.domain.identity import Authorization, Channel, Scope
from assistant.domain.json import encode_json
from assistant.domain.tasks import ApplicationEvent, EffectJob, Job, TaskOutcome, TerminalStatus, TurnJob
from assistant.domain.time import Deadline
from assistant.domain.tools import OperationCancelledError
from assistant.log_context import bind_log_context
from assistant.tracing import elapsed_ms, get_tracer, mark_span_error, safe_span, sanitize_code, set_span_attributes

_log = logging.getLogger("assistant.worker")
type _WorkerTask = asyncio.Task[TaskOutcome] | asyncio.Task[str]

_TRUSTED_TASK_ERROR_CODES = frozenset(
    {
        "authorization_changed",
        "budget_exceeded",
        "cancelled",
        "cleanup_unconfirmed",
        "context_too_large",
        "deadline_exceeded",
        "docker_blocked",
        "docker_leftover_containers",
        "docker_unavailable",
        "effect_already_recorded",
        "effect_failed",
        "effect_outcome_conflict",
        "effect_record_unconfirmed",
        "effect_uncertain",
        "gateway_forbidden",
        "gateway_rate_limit",
        "gateway_rejected",
        "gateway_unauthorized",
        "gateway_unavailable",
        "invalid_backend_result",
        "invalid_model_response",
        "invalid_proposal",
        "invalid_tool_result",
        "leftover_containers",
        "memory_unavailable",
        "model_budget_exceeded",
        "runtime_blocked",
        "shutdown_budget_exceeded",
        "store_unavailable",
        "task_already_finished",
        "task_failed",
        "task_not_found",
        "task_not_running",
        "token_counter_unavailable",
        "unexpected_error",
        "worker_ownership_lost",
        "workspace_unavailable",
    }
)


def _tracer() -> Tracer:
    return get_tracer("assistant.application.worker")


def _safe_task_error_code(raw: object) -> str:
    return sanitize_code(raw, _TRUSTED_TASK_ERROR_CODES, fallback="task_error")


def _diagnostic_error_code(status: TerminalStatus, outcome: TaskOutcome) -> str | None:
    if status == "completed":
        return None

    same_status = outcome.status == status
    raw_code = outcome.error_code if same_status and outcome.error_code not in {None, ""} else None
    if status == "cancelled":
        return _safe_task_error_code(raw_code) if raw_code is not None else None
    if status == "uncertain":
        return _safe_task_error_code(raw_code) if raw_code is not None else "effect_uncertain"

    return _safe_task_error_code(raw_code) if raw_code is not None else "task_failed"


def _record_terminal_span(span: Span, status: TerminalStatus, outcome: TaskOutcome) -> None:
    set_span_attributes(span, {"assistant.task.status": status})
    code = _diagnostic_error_code(status, outcome)
    if status in {"failed", "uncertain"}:
        mark_span_error(span, error_code=code)
    elif code is not None:
        set_span_attributes(span, {"assistant.error.code": code})


def _blocked_error_code(reason: str) -> str:
    lowered = reason.lower()
    if "leftover" in lowered:
        return "leftover_containers"
    if "cleanup" in lowered:
        return "cleanup_unconfirmed"
    if "shutdown" in lowered:
        return "shutdown_budget_exceeded"

    return "runtime_blocked"


def _log_task_finished(
    source: Channel, kind: Literal["turn", "effect"], status: TerminalStatus, duration_ms: float
) -> None:
    level = logging.ERROR if status == "uncertain" else (logging.WARNING if status == "failed" else logging.INFO)
    _log.log(
        level,
        "task_finished",
        extra={"source": source, "kind": kind, "status": status, "duration_ms": duration_ms},
    )


async def _cancel_and_wait(
    tasks: Sequence[_WorkerTask],
    *,
    deadline: Deadline,
) -> tuple[bool, bool]:
    pending: set[_WorkerTask] = {task for task in tasks if not task.done()}
    for task in pending:
        task.cancel()

    cancelled = False
    while pending:
        remaining = deadline.remaining()
        if remaining <= 0:
            return False, cancelled

        waiter = asyncio.create_task(asyncio.wait(pending, timeout=remaining))
        try:
            _, pending = await asyncio.shield(waiter)
        except asyncio.CancelledError:
            cancelled = True
            if not waiter.done():
                waiter.cancel()
                with suppress(asyncio.CancelledError):
                    await waiter
            pending = {task for task in pending if not task.done()}
            for task in pending:
                task.cancel()

    return True, cancelled


class Worker:
    def __init__(
        self,
        store: WorkerStore,
        agent: TurnExecutor,
        effects: EffectExecutor,
        *,
        owner_id: str,
        authorization: Authorization,
        execution_seconds: float = 300,
        shutdown_seconds: float = 10,
        is_blocked: Callable[[], str | None] | None = None,
        abort_process: Callable[[str], NoReturn] | None = None,
    ) -> None:
        self._store = store
        self._agent = agent
        self._effects = effects
        self._owner_id = owner_id
        self._authorization = authorization
        self._execution_seconds = execution_seconds
        self._shutdown_seconds = shutdown_seconds
        self._is_blocked = is_blocked
        self._abort_process = abort_process
        self._blocked_reason: str | None = None

    @property
    def blocked_reason(self) -> str | None:
        return self._blocked_reason

    def _check_blocked(self) -> str | None:
        if self._blocked_reason is not None:
            return self._blocked_reason
        if self._is_blocked is not None:
            reason = self._is_blocked()
            if reason is not None:
                self._blocked_reason = reason
                return reason

        return None

    @staticmethod
    async def _hold_blocked(queue: WorkerQueue, reason: str) -> None:
        _log.error("agent_worker_blocked", extra={"error_code": _blocked_error_code(reason)})

        while True:
            await queue.check_ownership()
            await queue.expire_queued()
            await asyncio.sleep(1.0)

    async def run(self) -> None:
        async with self._store.worker_guard() as queue:
            _log.info("worker_started")
            await queue.recover()
            _log.info("worker_recovery_completed")

            await queue.check_ownership()
            if (reason := self._check_blocked()) is not None:
                await self._hold_blocked(queue, reason)
                return
            _log.info("worker_ready", extra={"status": "ready"})

            while True:
                await queue.check_ownership()
                if (reason := self._check_blocked()) is not None:
                    await self._hold_blocked(queue, reason)
                    return

                job = await queue.claim(execution_seconds=self._execution_seconds)
                if job is None:
                    await asyncio.sleep(0.5)
                    continue

                await self._run_job(queue, job)

    def _abort_unsafe_shutdown(self, reason: str) -> NoReturn:
        self._blocked_reason = reason
        _log.critical("agent_worker_abort", extra={"error_code": "shutdown_budget_exceeded"})
        if self._abort_process is not None:
            self._abort_process(reason)

        msg = "shutdown_budget_exceeded"
        raise FatalExecutionError(msg, reason)

    async def _execute(
        self,
        job: Job,
        deadline: Deadline,
        interrupted_events: list[ApplicationEvent],
    ) -> TaskOutcome:
        if job.scope.owner_id != self._owner_id or job.scope.authorization != self._authorization:
            msg = "authorization_changed"
            raise AssistantError(msg, "Task authorization is no longer current")

        if isinstance(job, TurnJob):
            turn = await self._agent.run(job.scope, job.text, deadline=deadline)
            return TaskOutcome(
                "completed", final_text=turn.final_text, transcript=turn.transcript, proposal_ids=turn.proposal_ids
            )

        try:
            result = await self._effects.execute_approved(job.scope, job.proposal, deadline=deadline)
        except OperationCancelledError as exc:
            if exc.result.effect is not None:
                interrupted_events.append(
                    ApplicationEvent(
                        "effect_result",
                        {
                            "proposal_id": str(job.proposal.id),
                            "result": exc.result.content,
                            "effect": exc.result.effect.status,
                            "cleanup": exc.result.cleanup,
                        },
                    )
                )
            raise asyncio.CancelledError from None

        event = ApplicationEvent(
            "effect_result",
            {
                "proposal_id": str(job.proposal.id),
                "result": result.content,
                "effect": result.effect.status,
                "cleanup": result.cleanup,
            },
        )

        if result.effect.status == "uncertain":
            return TaskOutcome("uncertain", error_code="effect_uncertain", events=(event,))
        if result.cleanup == "unconfirmed":
            return TaskOutcome("failed", error_code="cleanup_unconfirmed", events=(event,))
        if result.effect.status == "failed":
            return TaskOutcome("failed", error_code="effect_failed", events=(event,))

        return TaskOutcome("completed", final_text=encode_json(result.content), events=(event,))

    async def _watch(self, queue: WorkerQueue, job: Job, deadline: Deadline) -> str:
        while True:
            await queue.check_ownership()
            if await self._store.cancel_requested(job.scope):
                return "cancelled"
            if deadline.remaining() <= 0:
                return "deadline_exceeded"

            await asyncio.sleep(min(0.5, deadline.remaining()))

    def _outcome_from_fatal(self, exc: FatalExecutionError) -> TaskOutcome:
        err_code = exc.failure.code
        if err_code == "worker_ownership_lost":
            raise exc
        if err_code == "cleanup_unconfirmed":
            self._blocked_reason = exc.failure.message

        status: TerminalStatus = "uncertain" if err_code == "effect_uncertain" else "failed"
        return TaskOutcome(status, error_code=err_code)

    async def _resolve_interrupted(
        self,
        execution: asyncio.Task[TaskOutcome],
        *,
        reason: str,
        shutdown_deadline: Deadline,
        interrupted_events: Sequence[ApplicationEvent],
    ) -> TaskOutcome:
        cancelled = False
        if not execution.done():
            all_done, cancelled = await _cancel_and_wait((execution,), deadline=shutdown_deadline)
            if not all_done:
                self._abort_unsafe_shutdown("Task execution did not complete within shutdown budget")

        return self._extract_interrupted_outcome(
            execution, reason=reason, cancelled=cancelled, events=tuple(interrupted_events)
        )

    def _extract_interrupted_outcome(
        self,
        execution: asyncio.Task[TaskOutcome],
        *,
        reason: str,
        cancelled: bool,
        events: tuple[ApplicationEvent, ...],
    ) -> TaskOutcome:
        if execution.cancelled():
            if cancelled:
                raise asyncio.CancelledError
            return self._interrupted_outcome(reason, events=events)

        exc = execution.exception()
        if isinstance(exc, PersistenceError):
            raise exc
        if cancelled:
            raise asyncio.CancelledError
        if isinstance(exc, FatalExecutionError):
            return self._outcome_from_fatal(exc)
        if exc is not None:
            if not isinstance(exc, AssistantError):
                raise exc
            return self._interrupted_outcome(reason, events=events)

        outcome = execution.result()
        if outcome.error_code == "cleanup_unconfirmed":
            self._blocked_reason = "Container cleanup was not confirmed"
        return outcome

    def _interrupted_outcome(self, reason: str, *, events: tuple[ApplicationEvent, ...] = ()) -> TaskOutcome:
        if any(event.data.get("effect") == "uncertain" for event in events):
            return TaskOutcome("uncertain", error_code="effect_uncertain", events=events)

        unconfirmed_cleanup = any(event.data.get("cleanup") == "unconfirmed" for event in events)
        if unconfirmed_cleanup and self._blocked_reason is None:
            self._blocked_reason = "Container cleanup was not confirmed"

        if self._check_blocked() is not None or unconfirmed_cleanup:
            status: TerminalStatus = "cancelled" if reason == "cancelled" else "failed"
            return TaskOutcome(status, error_code="cleanup_unconfirmed", events=events)
        if reason == "cancelled":
            return TaskOutcome("cancelled", error_code="cancelled", events=events)

        return TaskOutcome("failed", error_code=reason, events=events)

    def _resolve_completed(self, execution: asyncio.Task[TaskOutcome]) -> TaskOutcome:
        try:
            outcome = execution.result()
        except PersistenceError:
            raise
        except FatalExecutionError as exc:
            return self._outcome_from_fatal(exc)
        except AssistantError as exc:
            if self._check_blocked() is not None:
                return TaskOutcome("failed", error_code="cleanup_unconfirmed")
            return TaskOutcome("failed", error_code=exc.failure.code)

        if outcome.error_code == "cleanup_unconfirmed":
            self._blocked_reason = "Container cleanup was not confirmed"

        return outcome

    async def _await_job_outcome(
        self,
        execution: asyncio.Task[TaskOutcome],
        watcher: asyncio.Task[str],
        interrupted_events: Sequence[ApplicationEvent],
    ) -> tuple[TaskOutcome, Deadline]:
        done, _ = await asyncio.wait((execution, watcher), return_when=asyncio.FIRST_COMPLETED)
        shutdown_deadline = Deadline.after(self._shutdown_seconds)

        if watcher in done:
            reason = watcher.result()
            level = logging.WARNING if reason == "deadline_exceeded" else logging.INFO
            _log.log(level, "task_interrupted", extra={"error_code": reason})
            outcome = await self._resolve_interrupted(
                execution,
                reason=reason,
                shutdown_deadline=shutdown_deadline,
                interrupted_events=interrupted_events,
            )
            return outcome, shutdown_deadline

        outcome = self._resolve_completed(execution)
        all_done, cancelled = await _cancel_and_wait((watcher,), deadline=shutdown_deadline)
        if not all_done:
            self._blocked_reason = "Task watcher did not stop within shutdown budget"
            msg = "shutdown_budget_exceeded"
            raise FatalExecutionError(msg, self._blocked_reason)
        if cancelled:
            raise asyncio.CancelledError

        return outcome, shutdown_deadline

    async def _cleanup_job_tasks(
        self,
        execution: asyncio.Task[TaskOutcome],
        watcher: asyncio.Task[str],
        *,
        shutdown_deadline: Deadline | None,
        active_error: BaseException | None,
    ) -> None:
        shutdown_exhausted = isinstance(active_error, FatalExecutionError) and (
            active_error.failure.code == "shutdown_budget_exceeded"
        )
        cleanup_tasks: list[_WorkerTask] = [
            task for task in (execution, watcher) if not task.done() and not (shutdown_exhausted and task is execution)
        ]
        cancelled = False
        if cleanup_tasks:
            budget = shutdown_deadline or Deadline.after(self._shutdown_seconds)
            all_done, cancelled = await _cancel_and_wait(cleanup_tasks, deadline=budget)
            if not all_done:
                if not execution.done():
                    self._abort_unsafe_shutdown("Task execution did not complete within shutdown budget")
                self._blocked_reason = "Task watcher did not stop within shutdown budget"
                if active_error is None:
                    msg = "shutdown_budget_exceeded"
                    raise FatalExecutionError(msg, self._blocked_reason)

        self._propagate_cleanup_error(execution, watcher, active_error=active_error, cancelled=cancelled)

    @staticmethod
    def _propagate_cleanup_error(
        execution: asyncio.Task[TaskOutcome],
        watcher: asyncio.Task[str],
        *,
        active_error: BaseException | None,
        cancelled: bool,
    ) -> None:
        critical_error: BaseException | None = None
        for task in (execution, watcher):
            if not task.done() or task.cancelled():
                continue
            exc = task.exception()
            if isinstance(exc, PersistenceError) and critical_error is None:
                critical_error = exc

        if critical_error is not None and (active_error is None or isinstance(active_error, asyncio.CancelledError)):
            raise critical_error
        if cancelled and active_error is None:
            raise asyncio.CancelledError

    async def _finish_task(self, scope: Scope, outcome: TaskOutcome) -> TerminalStatus:
        with safe_span(_tracer(), "task.finish", attributes={"assistant.task.id": scope.task_id}) as span:
            try:
                status = await self._store.finish(scope, outcome)
            except AssistantError as exc:
                set_span_attributes(span, {"assistant.task.status": "aborted"})
                mark_span_error(span, error_code=_safe_task_error_code(exc.failure.code))
                raise
            except asyncio.CancelledError:
                set_span_attributes(span, {"assistant.task.status": "aborted"})
                mark_span_error(span, error_code="cancelled")
                raise

            _record_terminal_span(span, status, outcome)
            return status

    @staticmethod
    def _record_job_finished(span: Span, status: TerminalStatus, outcome: TaskOutcome) -> None:
        _record_terminal_span(span, status, outcome)

    async def _run_job(self, queue: WorkerQueue, job: Job) -> None:
        kind: Literal["turn", "effect"] = "turn" if isinstance(job, TurnJob) else "effect"
        started_at = monotonic()
        root_attributes: dict[str, str | int] = {
            "assistant.task.id": job.scope.task_id,
            "assistant.conversation.id": str(job.scope.conversation_id),
            "assistant.task.kind": kind,
            "assistant.task.source": job.source,
        }
        if isinstance(job, EffectJob):
            root_attributes["assistant.proposal.id"] = str(job.proposal.id)

        with (
            bind_log_context(task_id=job.scope.task_id, conversation_id=job.scope.conversation_id),
            safe_span(_tracer(), f"assistant.{kind}", attributes=root_attributes) as root_span,
        ):
            _log.info("task_started", extra={"source": job.source, "kind": kind})

            remaining = (job.execution_deadline_at - datetime.now(UTC)).total_seconds()
            if remaining <= 0:
                await self._finish_expired_job(job, kind=kind, started_at=started_at, root_span=root_span)
                return

            deadline = Deadline.after(min(self._execution_seconds, remaining))
            await self._run_active_job(
                queue, job, kind=kind, deadline=deadline, started_at=started_at, root_span=root_span
            )

    async def _finish_expired_job(
        self,
        job: Job,
        *,
        kind: Literal["turn", "effect"],
        started_at: float,
        root_span: Span,
    ) -> None:
        expired_outcome = TaskOutcome("failed", error_code="deadline_exceeded")
        try:
            status = await self._finish_task(job.scope, expired_outcome)
        except (PersistenceError, FatalExecutionError) as exc:
            code = _safe_task_error_code(exc.failure.code)
            set_span_attributes(root_span, {"assistant.task.status": "aborted"})
            mark_span_error(root_span, error_code=code)
            _log.error(
                "task_aborted",
                extra={"source": job.source, "kind": kind, "error_code": code, "duration_ms": elapsed_ms(started_at)},
            )
            raise
        except AssistantError as exc:
            set_span_attributes(root_span, {"assistant.task.status": "aborted"})
            mark_span_error(root_span, error_code=_safe_task_error_code(exc.failure.code))
            raise
        except asyncio.CancelledError:
            set_span_attributes(root_span, {"assistant.task.status": "aborted"})
            mark_span_error(root_span, error_code="cancelled")
            raise

        self._record_job_finished(root_span, status, expired_outcome)
        _log_task_finished(job.source, kind, status, elapsed_ms(started_at))

    async def _run_active_job(
        self,
        queue: WorkerQueue,
        job: Job,
        *,
        kind: Literal["turn", "effect"],
        deadline: Deadline,
        started_at: float,
        root_span: Span,
    ) -> None:
        interrupted_events: list[ApplicationEvent] = []
        execution = asyncio.create_task(self._execute(job, deadline, interrupted_events))
        watcher = asyncio.create_task(self._watch(queue, job, deadline))
        shutdown_deadline: Deadline | None = None
        active_error: BaseException | None = None

        try:
            outcome, shutdown_deadline = await self._await_job_outcome(execution, watcher, interrupted_events)
            status = await self._confirm_and_finish_job(queue, job.scope, outcome)
            self._record_job_finished(root_span, status, outcome)
            _log_task_finished(job.source, kind, status, elapsed_ms(started_at))
        except BaseException as exc:
            active_error = exc
            self._record_job_exception(root_span, job, kind=kind, started_at=started_at, exc=exc)
            raise
        finally:
            self._check_blocked()
            await self._cleanup_job_tasks(
                execution, watcher, shutdown_deadline=shutdown_deadline, active_error=active_error
            )

    async def _confirm_and_finish_job(self, queue: WorkerQueue, scope: Scope, outcome: TaskOutcome) -> TerminalStatus:
        self._check_blocked()
        await queue.check_ownership()
        return await self._finish_task(scope, outcome)

    @staticmethod
    def _record_job_exception(
        root_span: Span,
        job: Job,
        *,
        kind: Literal["turn", "effect"],
        started_at: float,
        exc: BaseException,
    ) -> None:
        if isinstance(exc, asyncio.CancelledError):
            set_span_attributes(root_span, {"assistant.task.status": "aborted"})
            mark_span_error(root_span, error_code="cancelled")
        elif isinstance(exc, (PersistenceError, FatalExecutionError)):
            code = _safe_task_error_code(exc.failure.code)
            set_span_attributes(root_span, {"assistant.task.status": "aborted"})
            mark_span_error(root_span, error_code=code)
            _log.error(
                "task_aborted",
                extra={"source": job.source, "kind": kind, "error_code": code, "duration_ms": elapsed_ms(started_at)},
            )
        elif isinstance(exc, AssistantError):
            set_span_attributes(root_span, {"assistant.task.status": "aborted"})
            mark_span_error(root_span, error_code=_safe_task_error_code(exc.failure.code))
        else:
            set_span_attributes(root_span, {"assistant.task.status": "aborted"})
            mark_span_error(root_span, error_code="unexpected_error")
