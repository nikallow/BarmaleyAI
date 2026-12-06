from collections.abc import Awaitable, Callable
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from datetime import datetime
from typing import Literal, Protocol

from .types import (
    Actor,
    ApprovedEffect,
    AssistantTurn,
    Channel,
    Conversation,
    ConversationItem,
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
    Obj,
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
    TerminalStatus,
    ToolCall,
    ToolResult,
    TurnContextBudget,
    TurnOutput,
)


class StoreNotFoundError(LookupError):
    """The entity is missing or inaccessible to the caller."""


class StoreConflictError(ValueError):
    """The request conflicts with persisted input or state."""


class StoreUnavailableError(RuntimeError):
    """A database failure safe to report at the application boundary."""

    def __init__(
        self,
        reason: Literal[
            "pool_acquisition_timeout", "sql_execution_timeout", "database_operation_timeout", "database_error"
        ],
        *,
        retryable: bool = False,
    ) -> None:
        self.reason = reason
        self.retryable = retryable
        super().__init__(
            {
                "pool_acquisition_timeout": "Timed out acquiring a database connection.",
                "sql_execution_timeout": "Database statement timed out.",
                "database_operation_timeout": "Database operation timed out.",
                "database_error": "Database operation failed.",
            }[reason]
        )


class ChatGateway(Protocol):
    async def complete(
        self,
        *,
        messages: list[Obj],
        tools: list[Obj],
        model: str,
        max_output: int,
    ) -> AssistantTurn: ...


class Dispatcher(Protocol):
    def schemas(self, scope: Scope) -> list[Obj]: ...

    async def invoke(self, scope: Scope, call: ToolCall, *, deadline: float) -> ToolResult: ...


class ContextProvider(Protocol):
    async def prepare(
        self,
        scope: Scope,
        text: str,
        *,
        tools: tuple[Obj, ...],
        turn_messages: tuple[Obj, ...],
        context_budget: TurnContextBudget,
        deadline: float,
    ) -> tuple[Obj, ...]: ...


class WorkerGuardError(RuntimeError):
    """Exclusive daemon ownership could not be established or verified."""


class ServiceStore(Protocol):
    async def create_conversation(
        self, actor: Actor, *, title: str, workspace_id: str, target_os: TargetOS
    ) -> Conversation: ...

    async def list_conversations(self, actor: Actor) -> tuple[Conversation, ...]: ...

    async def get_conversation(self, actor: Actor, conversation_id: str) -> Conversation | None: ...

    async def enqueue(
        self, actor: Actor, request: SubmitRequest, *, expected_binding: tuple[str, TargetOS] | None = None
    ) -> TaskRef: ...

    async def get_task(self, actor: Actor, task_id: str) -> TaskView | None: ...

    async def list_history(
        self, actor: Actor, conversation_id: str, after_seq: int = 0
    ) -> tuple[ConversationItem, ...] | None: ...

    async def request_cancel(self, actor: Actor, task_id: str) -> TaskStatus | None: ...


type CheckWorkerGuard = Callable[[], Awaitable[None]]


@dataclass(frozen=True)
class WorkerQueue:
    check_guard: CheckWorkerGuard
    recover_interrupted: Callable[[], Awaitable[int]]
    claim_next: Callable[[], Awaitable[Job | None]]


class WorkerStore(Protocol):
    def worker_guard(self, timeout_seconds: float) -> AbstractAsyncContextManager[WorkerQueue]: ...

    async def get_conversation(self, actor: Actor, conversation_id: str) -> Conversation | None: ...

    async def is_cancel_requested(self, task: TaskRef) -> bool: ...

    async def finish(self, task: TaskRef, outcome: TaskOutcome, *, reconcile: bool = False) -> TerminalStatus:
        """Finalize a claimed job.

        Pending cancellation permits cancelled or uncertain. Unresolved effects require uncertain.
        Unsuccessful outcomes expose journaled successes through the task view and Telegram delivery.
        A completed effect returns final_text. A completed turn also requires output.
        With reconcile enabled, resolve these races and supply default Telegram delivery under the task lock.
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
    async def get_proposal(self, actor: Actor, proposal_id: str) -> Proposal | None: ...

    async def confirm_and_enqueue(
        self,
        actor: Actor,
        proposal_id: str,
        *,
        source: Channel,
        delivery_key: str,
        deadline_at: datetime,
        authorization: EffectAuthorization | None,
    ) -> TaskRef:
        """Confirm using current trusted authorization. None permits only an identical delivery retry."""
        ...


class AgentServiceStore(ServiceStore, ApprovalStore, Protocol):
    pass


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
    async def __call__(self, scope: Scope, effect: ApprovedEffect, *, deadline: float) -> str:
        """Revalidate tool policy and journal any potential external effect around execution."""
        ...


class SandboxRunner(Protocol):
    async def execute(self, scope: Scope, request: RunSpec, *, deadline: float) -> RunResult: ...
