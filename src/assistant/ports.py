from datetime import datetime
from typing import Protocol

from .types import (
    Actor,
    ApprovedEffect,
    Channel,
    Conversation,
    EffectAuthorization,
    EffectIntent,
    EffectOutcome,
    Embedding,
    HistorySnapshot,
    Job,
    Json,
    MemoryHit,
    MemoryRecord,
    MemoryVisibility,
    MessageRecord,
    MessageRef,
    Proposal,
    RunResult,
    RunSpec,
    Scope,
    SubmitRequest,
    Summary,
    TargetOS,
    TaskOutcome,
    TaskRef,
    TaskStatus,
    TaskView,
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

    async def list_history(
        self, actor: Actor, conversation_id: str, after_seq: int = 0
    ) -> tuple[MessageRecord, ...] | None: ...

    async def request_cancel(self, actor: Actor, task_id: str) -> TaskStatus | None: ...


class WorkerStore(Protocol):
    async def claim_next(self) -> Job | None: ...

    async def is_cancel_requested(self, task: TaskRef) -> bool: ...

    async def finish(self, task: TaskRef, outcome: TaskOutcome) -> None:
        """Finalize a claimed job.

        Pending cancellation permits cancelled or uncertain. Unresolved effects require uncertain.
        A completed effect returns final_text. A completed turn also requires output.
        """
        ...


class ContextStore(Protocol):
    async def history(self, actor: Actor, conversation_id: str) -> HistorySnapshot: ...

    async def save_summary_if_current(
        self,
        actor: Actor,
        conversation_id: str,
        summary: Summary,
        *,
        expected_history_seq: int,
        expected_summary_seq: int,
    ) -> bool:
        """Advance the summary if both versions match. The initial summary version is zero."""
        ...


class MemoryStore(Protocol):
    async def get_message(self, actor: Actor, source: MessageRef) -> MessageRecord | None: ...

    async def insert_memory(
        self,
        actor: Actor,
        source: MessageRef,
        *,
        visibility: MemoryVisibility,
        content: str,
        embedding: Embedding,
    ) -> MemoryRecord: ...

    async def search_memories(
        self, actor: Actor, conversation_id: str, embedding: Embedding, *, limit: int
    ) -> tuple[MemoryHit, ...]:
        """Return the closest visible matches. The limit must be between 1 and 100."""
        ...


class ProposalStore(Protocol):
    async def create_proposal(
        self,
        scope: Scope,
        *,
        tool_name: str,
        arguments_json: str,
        preview: Json,
        policy_version: str,
        workspace_version: str,
        expires_at: datetime,
    ) -> Proposal:
        """Persist validated arguments and the trusted scope grants approved for the effect."""
        ...


class ApprovalStore(Protocol):
    async def confirm_and_enqueue(
        self,
        actor: Actor,
        proposal_id: str,
        *,
        source: Channel,
        delivery_key: str,
        deadline_at: datetime,
        authorization: EffectAuthorization,
    ) -> TaskRef:
        """Confirm using current trusted authorization. A retry returns the original job."""
        ...


class EffectJournal(Protocol):
    async def record_intent(self, scope: Scope, tool_name: str, invocation_key: str) -> EffectIntent:
        """Only a newly created intent permits the caller to execute the action."""
        ...

    async def record_outcome(self, effect_id: str, status: EffectOutcome) -> None: ...

    async def has_unresolved_effects(self, task_id: str) -> bool:
        """Report whether any effects are pending or uncertain."""
        ...

    async def has_effects(self, task_id: str) -> bool: ...


class RunTurn(Protocol):
    async def __call__(self, scope: Scope, text: str, *, deadline: float) -> TurnOutput: ...


class RunEffect(Protocol):
    async def __call__(self, scope: Scope, effect: ApprovedEffect, *, deadline: float) -> str: ...


class SandboxRunner(Protocol):
    async def execute(self, scope: Scope, request: RunSpec, *, deadline: float) -> RunResult: ...
