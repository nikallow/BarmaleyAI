from typing import Protocol

from .types import (
    Actor,
    Conversation,
    MessageRecord,
    RunResult,
    RunSpec,
    Scope,
    SubmitRequest,
    TargetOS,
    TaskOutcome,
    TaskRef,
    TaskStatus,
    TaskView,
    TurnJob,
    TurnOutput,
)


class StoreNotFoundError(LookupError):
    """The entity is missing or inaccessible to the caller."""


class StoreConflictError(ValueError):
    """The request conflicts with persisted input or state."""


class ServiceStore(Protocol):
    async def create_conversation(
        self, actor: Actor, *, title: str, workspace_id: str, target_os: TargetOS
    ) -> Conversation: ...

    async def list_conversations(self, actor: Actor) -> tuple[Conversation, ...]: ...

    async def get_conversation(self, actor: Actor, conversation_id: str) -> Conversation | None: ...

    async def enqueue(self, actor: Actor, request: SubmitRequest) -> TaskRef: ...

    async def get_task(self, actor: Actor, task_id: str) -> TaskView | None: ...

    async def list_history(self, actor: Actor, conversation_id: str) -> tuple[MessageRecord, ...] | None: ...

    async def request_cancel(self, actor: Actor, task_id: str) -> TaskStatus | None: ...


class WorkerStore(Protocol):
    async def claim_next(self) -> TurnJob | None: ...

    async def is_cancel_requested(self, task: TaskRef) -> bool: ...

    async def finish(self, task: TaskRef, outcome: TaskOutcome) -> None:
        """Finalize a claimed task. A pending cancellation requires a cancelled outcome."""
        ...


class RunTurn(Protocol):
    async def __call__(self, scope: Scope, text: str, *, deadline: float) -> TurnOutput: ...


class SandboxRunner(Protocol):
    async def execute(self, scope: Scope, request: RunSpec, *, deadline: float) -> RunResult: ...
