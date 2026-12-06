import asyncio
import logging
from collections.abc import Callable
from datetime import UTC, datetime

from assistant.application.ports import EffectExecutor, TurnExecutor, WorkerQueue, WorkerStore
from assistant.domain.errors import AssistantError, FatalExecutionError, PersistenceError
from assistant.domain.identity import Authorization
from assistant.domain.json import encode_json
from assistant.domain.tasks import ApplicationEvent, Job, TaskOutcome, TerminalStatus, TurnJob
from assistant.domain.time import Deadline

_log = logging.getLogger("assistant.worker")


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
        is_blocked: Callable[[], str | None] | None = None,
    ) -> None:
        self._store = store
        self._agent = agent
        self._effects = effects
        self._owner_id = owner_id
        self._authorization = authorization
        self._execution_seconds = execution_seconds
        self._is_blocked = is_blocked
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
        _log.error("agent_worker_blocked", extra={"reason": reason})

        while True:
            await queue.check_ownership()
            await asyncio.sleep(1.0)

    async def run(self) -> None:
        async with self._store.worker_guard() as queue:
            await queue.recover()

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

    async def _execute(self, job: Job, deadline: Deadline) -> TaskOutcome:
        if job.scope.owner_id != self._owner_id or job.scope.authorization != self._authorization:
            msg = "authorization_changed"
            raise AssistantError(msg, "Task authorization is no longer current")

        if isinstance(job, TurnJob):
            turn = await self._agent.run(job.scope, job.text, deadline=deadline)
            return TaskOutcome(
                "completed", final_text=turn.final_text, transcript=turn.transcript, proposal_ids=turn.proposal_ids
            )

        result = await self._effects.execute_approved(job.scope, job.proposal, deadline=deadline)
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

    async def _resolve_interrupted(self, execution: asyncio.Task[TaskOutcome], *, reason: str) -> TaskOutcome:
        if not execution.done():
            execution.cancel()
            try:
                # Backend must perform bounded cleanup and preserve known effect observations.
                async with asyncio.timeout(10):
                    exec_results = await asyncio.gather(execution, return_exceptions=True)
            except TimeoutError:
                self._blocked_reason = "Container cleanup did not complete within shutdown budget"
                return TaskOutcome("failed", error_code="cleanup_unconfirmed")

            result = exec_results[0]
        else:
            exec_results = await asyncio.gather(execution, return_exceptions=True)
            result = exec_results[0]

        if isinstance(result, PersistenceError):
            raise result
        if isinstance(result, FatalExecutionError):
            return self._outcome_from_fatal(result)
        if isinstance(result, TaskOutcome):
            if result.error_code == "cleanup_unconfirmed":
                self._blocked_reason = "Container cleanup was not confirmed"
            return result

        if self._check_blocked() is not None:
            status: TerminalStatus = "cancelled" if reason == "cancelled" else "failed"
            return TaskOutcome(status, error_code="cleanup_unconfirmed")
        if reason == "cancelled":
            return TaskOutcome("cancelled", error_code="cancelled")

        return TaskOutcome("failed", error_code=reason)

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

    async def _run_job(self, queue: WorkerQueue, job: Job) -> None:
        remaining = (job.execution_deadline_at - datetime.now(UTC)).total_seconds()
        if remaining <= 0:
            await self._store.finish(job.scope, TaskOutcome("failed", error_code="deadline_exceeded"))
            return

        deadline = Deadline.after(min(self._execution_seconds, remaining))
        execution = asyncio.create_task(self._execute(job, deadline))
        watcher = asyncio.create_task(self._watch(queue, job, deadline))

        try:
            done, _ = await asyncio.wait((execution, watcher), return_when=asyncio.FIRST_COMPLETED)
            if watcher in done:
                reason = watcher.result()
                outcome = await self._resolve_interrupted(execution, reason=reason)
            else:
                outcome = self._resolve_completed(execution)

            if not watcher.done():
                watcher.cancel()
                await asyncio.gather(watcher, return_exceptions=True)

            self._check_blocked()
            await queue.check_ownership()

            await self._store.finish(job.scope, outcome)
        finally:
            self._check_blocked()
            for task in (execution, watcher):
                if not task.done():
                    task.cancel()

            async with asyncio.timeout(10):
                await asyncio.gather(execution, watcher, return_exceptions=True)
