import asyncio
from datetime import UTC, datetime
from json import dumps
from logging import getLogger

from psycopg import Error

from .ports import (
    CheckWorkerGuard,
    RunEffect,
    RunTurn,
    StoreConflictError,
    StoreNotFoundError,
    WorkerGuardError,
    WorkerStore,
)
from .runtime import AuthorizationError, RuntimeSettings
from .types import Actor, EffectJob, Job, TaskOutcome, TurnError, TurnOutput

_log = getLogger(__name__)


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
    ) -> None:
        self._store = store
        self._settings = settings
        self._run_turn = run_turn
        self._run_effect = run_effect

    async def run(self, stop: asyncio.Event) -> None:
        """Run until stop is set. The caller owns the Store and awaits worker shutdown."""
        try:
            async with self._store.worker_guard(self._settings.guard_timeout) as queue:
                _log.info("worker_started")
                if stop.is_set():
                    return

                recovered = await queue.recover_interrupted()
                _log.info("worker_recovered", extra={"recovered_count": recovered})
                while not stop.is_set():
                    await queue.check_guard()
                    if stop.is_set():
                        break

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
        except Error, TimeoutError, StoreNotFoundError, StoreConflictError:
            _log.error("worker_persistence_failed")
            raise WorkerError("Worker could not establish durable task state") from None
        finally:
            _log.info("worker_stopped")

    async def _process(self, job: Job, stop: asyncio.Event, check_guard: CheckWorkerGuard) -> None:
        try:
            outcome = await self._run_job(job, stop, check_guard)
        except asyncio.CancelledError:
            try:
                async with asyncio.timeout(self._settings.shutdown_grace):
                    await self._finish(job, TaskOutcome("failed", error_code="worker_shutdown"), check_guard)
            except Exception:
                _log.error("task_shutdown_finalization_failed", extra={"task_id": job.ref.id})
            raise

        await self._finish(job, outcome, check_guard)

    async def _finish(self, job: Job, outcome: TaskOutcome, check_guard: CheckWorkerGuard) -> None:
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

        if not await self._authorized(job):
            return TaskOutcome("failed", error_code="authorization_changed")

        if await self._cancel_requested(job):
            return TaskOutcome("cancelled", error_code="cancelled")

        await check_guard()
        if stop.is_set():
            return TaskOutcome("failed", error_code="worker_shutdown")

        if deadline <= loop.time():
            return TaskOutcome("failed", error_code="deadline_exceeded")

        execution = asyncio.create_task(self._execute(job, deadline))
        try:
            while not execution.done():
                await asyncio.wait({execution}, timeout=self._settings.poll_interval)
                if execution.done():
                    break

                if stop.is_set():
                    return TaskOutcome("failed", error_code="worker_shutdown")

                await check_guard()
                if not execution.done() and await self._cancel_requested(job):
                    return TaskOutcome("cancelled", error_code="cancelled")

            if execution.cancelled():
                return TaskOutcome("failed", error_code="executor_cancelled")

            return execution.result()
        finally:
            await self._stop_execution(job, execution)

    async def _cancel_requested(self, job: Job) -> bool:
        async with asyncio.timeout(self._settings.guard_timeout):
            return await self._store.is_cancel_requested(job.ref)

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

        async with asyncio.timeout(self._settings.guard_timeout):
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
        except Error:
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
        # A deadline may already have cancelled the task and started its cleanup.
        if not execution.done() and not execution.cancelling():
            execution.cancel()

        interrupted = False
        grace: float | None = self._settings.shutdown_grace
        while not execution.done():
            try:
                _, pending = await asyncio.wait({execution}, timeout=grace)
            except asyncio.CancelledError:
                interrupted = True
            else:
                if pending:
                    _log.warning("task_cleanup_delayed", extra={"task_id": job.ref.id})
                    grace = None

        if not execution.cancelled():
            execution.exception()

        if interrupted:
            raise asyncio.CancelledError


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
