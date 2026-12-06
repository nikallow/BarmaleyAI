import asyncio
from collections.abc import AsyncIterator, Callable
from contextlib import AbstractContextManager, AsyncExitStack, ExitStack, asynccontextmanager, nullcontext
from datetime import UTC, datetime
from json import dumps
from logging import getLogger

from psycopg import Error
from psycopg.errors import QueryCanceled
from psycopg_pool import PoolTimeout

from ..config import AuthorizationError, RuntimeSettings
from ..domain import Actor, EffectJob, Job, TaskOutcome, TurnError, TurnOutput
from .ports import (
    CheckWorkerGuard,
    RunEffect,
    RunTurn,
    StoreConflictError,
    StoreNotFoundError,
    StoreUnavailableError,
    WorkerGuardError,
    WorkerQueue,
    WorkerStore,
)

_log = getLogger(__name__)

type Watchdog = Callable[[float], AbstractContextManager[None]]


class WorkerError(RuntimeError):
    """The worker stopped because a durable task operation could not be established."""


class Worker:
    def __init__(
        self,
        store: WorkerStore,
        settings: RuntimeSettings,
        *,
        run_turn: RunTurn | None = None,
        run_effect: RunEffect | None = None,
        watchdog: Watchdog | None = None,
    ) -> None:
        self._store = store
        self._settings = settings
        self._run_turn = run_turn
        self._run_effect = run_effect
        self._watchdog = watchdog

    async def run(self, stop: asyncio.Event) -> None:
        """Run until stop is set. The caller owns the Store and awaits worker shutdown."""
        try:
            async with self._worker_guard() as queue:
                _log.info("worker_started")
                if stop.is_set():
                    return

                with self._watch_database():
                    async with asyncio.timeout(self._settings.guard_timeout):
                        recovered = await queue.recover_interrupted()

                _log.info("worker_recovered", extra={"recovered_count": recovered})
                while not stop.is_set():
                    with self._watch_database():
                        await queue.check_guard()
                        if stop.is_set():
                            break

                        async with asyncio.timeout(self._settings.guard_timeout):
                            job = await queue.claim_next()

                    if job is None:
                        try:
                            async with asyncio.timeout(self._settings.poll_interval):
                                await stop.wait()
                        except TimeoutError:
                            pass
                        continue

                    _log.info("task_claimed", extra={"task_id": job.ref.id, "source": job.source})
                    await self._process(job, stop, queue.check_guard)
        except WorkerGuardError:
            _log.error("worker_ownership_unavailable")
            raise
        except (Error, TimeoutError, StoreNotFoundError, StoreConflictError, StoreUnavailableError) as exc:
            if isinstance(exc, StoreUnavailableError):
                reason = exc.reason
            elif isinstance(exc, PoolTimeout):
                reason = "pool_acquisition_timeout"
            elif isinstance(exc, QueryCanceled):
                reason = "sql_execution_timeout"
            elif isinstance(exc, TimeoutError):
                reason = "database_operation_timeout"
            else:
                reason = "database_error"

            _log.error("worker_persistence_failed", extra={"reason": reason})
            raise WorkerError("Worker could not establish durable task state") from None
        finally:
            _log.info("worker_stopped")

    @asynccontextmanager
    async def _worker_guard(self) -> AsyncIterator[WorkerQueue]:
        with ExitStack() as cleanup_watchdog:
            async with AsyncExitStack() as guard:
                with self._watch_database():
                    queue = await guard.enter_async_context(self._store.worker_guard(self._settings.guard_timeout))

                try:
                    yield queue
                finally:
                    # The execution has already stopped. Keep this deadline armed through guard exit.
                    cleanup_watchdog.enter_context(self._watch(self._settings.shutdown_grace))

    async def _process(self, job: Job, stop: asyncio.Event, check_guard: CheckWorkerGuard) -> None:
        try:
            outcome = await self._run_job(job, stop, check_guard)
        except asyncio.CancelledError:
            grace = self._settings.shutdown_grace
            try:
                with self._watch(grace):
                    async with asyncio.timeout(grace):
                        await self._finish(job, TaskOutcome("failed", error_code="worker_shutdown"), check_guard)
            except Exception:
                _log.error("task_shutdown_finalization_failed", extra={"task_id": job.ref.id})
            raise

        await self._finish(job, outcome, check_guard)

    async def _finish(self, job: Job, outcome: TaskOutcome, check_guard: CheckWorkerGuard) -> None:
        with self._watch_database():
            await check_guard()
            status = await self._store.finish(job.ref, outcome, reconcile=True)

        _log.info("task_finished", extra={"task_id": job.ref.id, "status": status})

    async def _run_job(self, job: Job, stop: asyncio.Event, check_guard: CheckWorkerGuard) -> TaskOutcome:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + (job.deadline_at - datetime.now(UTC)).total_seconds()
        if deadline <= loop.time():
            return TaskOutcome("failed", error_code="deadline_exceeded")

        if stop.is_set():
            return TaskOutcome("failed", error_code="worker_shutdown")

        with self._watch_database():
            if not await self._authorized(job):
                return TaskOutcome("failed", error_code="authorization_changed")

            if await self._store.is_cancel_requested(job.ref):
                return TaskOutcome("cancelled", error_code="cancelled")

            await check_guard()

        if stop.is_set():
            return TaskOutcome("failed", error_code="worker_shutdown")

        if deadline <= loop.time():
            return TaskOutcome("failed", error_code="deadline_exceeded")

        # Cover the deadline even if the executor blocks the asyncio event loop.
        with self._watch(deadline - loop.time() + self._settings.shutdown_grace):
            execution = asyncio.create_task(self._execute(job, deadline))
            try:
                while not execution.done():
                    if stop.is_set():
                        return TaskOutcome("failed", error_code="worker_shutdown")

                    remaining = deadline - loop.time()
                    if remaining <= 0:
                        return TaskOutcome("failed", error_code="deadline_exceeded")

                    done, _ = await asyncio.wait({execution}, timeout=min(remaining, self._settings.poll_interval))
                    if done or stop.is_set() or loop.time() >= deadline:
                        continue

                    with self._watch_database():
                        await check_guard()
                        if not execution.done() and await self._store.is_cancel_requested(job.ref):
                            return TaskOutcome("cancelled", error_code="cancelled")

                if execution.cancelled():
                    return TaskOutcome("failed", error_code="executor_cancelled")

                return execution.result()
            finally:
                await self._stop_execution(job, execution)

    async def _authorized(self, job: Job) -> bool:
        scope = job.scope
        actor = Actor(scope.owner)
        try:
            current = self._settings.authorize(actor, scope.workspace, scope.target_os)
        except AuthorizationError:
            return False

        if not scope.grants <= current.grants:
            return False

        if isinstance(job, EffectJob) and (job.effect.policy_version, job.effect.workspace_version) != (
            current.policy_version,
            current.workspace_version,
        ):
            return False

        conversation = await self._store.get_conversation(actor, scope.conversation)
        return conversation is not None and (conversation.workspace_id, conversation.target_os) == (
            scope.workspace,
            scope.target_os,
        )

    async def _execute(self, job: Job, deadline: float) -> TaskOutcome:
        if deadline <= asyncio.get_running_loop().time():
            return TaskOutcome("failed", error_code="deadline_exceeded")

        budget = asyncio.timeout_at(deadline)
        try:
            async with budget:
                outcome = await self._invoke(job, deadline)
        except Error, StoreUnavailableError:
            # Database errors can obscure whether the journal was updated. Stop the worker.
            raise
        except TurnError as exc:
            outcome = TaskOutcome("failed", error_code=exc.code)
        except Exception:
            if not budget.expired():
                _log.error("task_executor_failed", extra={"task_id": job.ref.id})

            outcome = TaskOutcome("failed", error_code="executor_failed")

        if budget.expired() or asyncio.get_running_loop().time() >= deadline:
            return TaskOutcome("failed", error_code="deadline_exceeded")

        return outcome

    async def _invoke(self, job: Job, deadline: float) -> TaskOutcome:
        if isinstance(job, EffectJob):
            if self._run_effect is None:
                return TaskOutcome("failed", error_code="executor_unavailable")

            result = await self._run_effect(job.scope, job.effect, deadline=deadline)
            if not isinstance(result, str):
                return TaskOutcome("failed", error_code="invalid_effect_output")

            return TaskOutcome("completed", final_text=result)

        if self._run_turn is None:
            return TaskOutcome("failed", error_code="executor_unavailable")

        output = await self._run_turn(job.scope, job.text, deadline=deadline)
        final_text = _final_text(output, job.text)
        if final_text is None:
            return TaskOutcome("failed", error_code="invalid_turn_output")

        return TaskOutcome("completed", final_text=final_text, output=output)

    async def _stop_execution(self, job: Job, execution: asyncio.Task[TaskOutcome]) -> None:
        interrupted = False
        if not execution.done():
            grace = self._settings.shutdown_grace
            loop = asyncio.get_running_loop()
            limit: float | None = loop.time() + grace
            with self._watch(grace):
                # The deadline may already have cancelled the executor and started cleanup.
                if not execution.cancelling():
                    execution.cancel()

                while not execution.done():
                    try:
                        await asyncio.wait({execution}, timeout=None if limit is None else max(0, limit - loop.time()))
                    except asyncio.CancelledError:
                        interrupted = True

                    if not execution.done() and limit is not None and loop.time() >= limit:
                        _log.warning("task_cleanup_delayed", extra={"task_id": job.ref.id})
                        # Without a process watchdog, keep the guard until the executor exits.
                        limit = None

        if not execution.cancelled():
            # A journal write can fail during cleanup. Do not mask that failure with
            # a cancellation/deadline outcome and then claim another job.
            execution.result()

        if interrupted:
            raise asyncio.CancelledError

    def _watch(self, seconds: float) -> AbstractContextManager[None]:
        return nullcontext() if self._watchdog is None else self._watchdog(seconds)

    def _watch_database(self) -> AbstractContextManager[None]:
        # A driver timeout can still leave rollback or connection cleanup in progress.
        return self._watch(self._settings.guard_timeout + self._settings.shutdown_grace)


def _final_text(output: TurnOutput, submitted_text: str) -> str | None:
    if not isinstance(output, TurnOutput) or not isinstance(output.messages, tuple):
        return None

    messages = output.messages
    if len(messages) < 2 or any(not isinstance(message, dict) for message in messages):
        return None

    first, last = messages[0], messages[-1]
    if first.get("role") != "user" or first.get("content") != submitted_text:
        return None

    final_text = last.get("content")
    if last.get("role") != "assistant" or not isinstance(final_text, str):
        return None

    try:
        dumps(messages, sort_keys=True, allow_nan=False)
    except TypeError, ValueError, RecursionError:
        return None

    return final_text
