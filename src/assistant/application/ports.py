from contextlib import AbstractAsyncContextManager
from datetime import datetime
from typing import Protocol
from uuid import UUID

from assistant.domain.delivery import Delivery, SendResult
from assistant.domain.identity import Authorization, RequestKey, Scope
from assistant.domain.memory import Embedding, HistoryItem, MemoryRecord, MessageRef, Visibility
from assistant.domain.tasks import Conversation, Job, Proposal, TaskOutcome, TaskView, TerminalStatus, TurnResult
from assistant.domain.time import Deadline
from assistant.domain.tools import ApprovedResult


class ServiceStore(Protocol):
    async def replay_submit(self, request: RequestKey, *, text: str) -> int | None: ...

    async def replay_conversation(self, request: RequestKey, *, title: str) -> Conversation | None: ...

    async def create_conversation(self, request: RequestKey, *, title: str, workspace_id: str) -> Conversation: ...

    async def list_conversations(self, owner_id: str) -> tuple[Conversation, ...]: ...

    async def submit(
        self,
        request: RequestKey,
        conversation_id: UUID,
        *,
        text: str,
        authorization: Authorization,
        queue_seconds: float,
    ) -> int: ...

    async def task(self, owner_id: str, task_id: int) -> TaskView: ...

    async def history_page(
        self, owner_id: str, conversation_id: UUID, *, after_seq: int, limit: int
    ) -> tuple[HistoryItem, ...]: ...

    async def cancel(self, request: RequestKey, task_id: int) -> TaskView: ...

    async def proposal(self, owner_id: str, proposal_id: UUID) -> Proposal: ...

    async def confirm(
        self, request: RequestKey, proposal_id: UUID, *, authorization: Authorization, queue_seconds: float
    ) -> int: ...


class MemoryStore(Protocol):
    async def replay_remember(
        self, request: RequestKey, *, seq: int, visibility: Visibility
    ) -> MemoryRecord | None: ...

    async def reserve_remember(
        self, request: RequestKey, source: MessageRef, visibility: Visibility, *, embedding_space: str
    ) -> str | MemoryRecord: ...

    async def finish_remember(
        self, request: RequestKey, source: MessageRef, visibility: Visibility, *, content: str, embedding: Embedding
    ) -> MemoryRecord: ...

    async def fail_remember(self, request: RequestKey, *, code: str, uncertain: bool) -> None: ...


class WorkerQueue(Protocol):
    async def check_ownership(self) -> None: ...

    async def recover(self) -> None: ...

    async def expire_queued(self) -> None: ...

    async def claim(self, *, execution_seconds: float) -> Job | None: ...


class WorkerStore(Protocol):
    def worker_guard(self) -> AbstractAsyncContextManager[WorkerQueue]: ...

    async def cancel_requested(self, scope: Scope) -> bool: ...

    async def finish(self, scope: Scope, outcome: TaskOutcome) -> TerminalStatus: ...


class TurnExecutor(Protocol):
    async def run(self, scope: Scope, text: str, *, deadline: Deadline) -> TurnResult: ...


class EffectExecutor(Protocol):
    async def execute_approved(self, scope: Scope, proposal: Proposal, *, deadline: Deadline) -> ApprovedResult: ...


class ReminderSchedule(Protocol):
    async def enqueue_due(self, *, destination: int, limit: int) -> int: ...


class Outbox(Protocol):
    async def recover_deliveries(self) -> int: ...

    async def claim_delivery(self) -> Delivery | None: ...

    async def finish_delivery(self, delivery: Delivery, result: SendResult) -> None: ...


class DeliveryTransport(Protocol):
    async def send(self, delivery: Delivery, *, deadline: Deadline) -> SendResult: ...


class TelegramUpdates(Protocol):
    async def checkpoint(self, bot_id: int) -> tuple[UUID, int | None, datetime | None, datetime]:
        """Return generation, next offset, last update time and database clock at the read."""
        ...

    async def advance(
        self, bot_id: int, generation: UUID, update_id: int, *, observed_at: datetime | None = None
    ) -> None:
        """Advance the processed prefix using the database clock read before fetching the batch, if supplied."""
        ...

    async def reset_offset(self, bot_id: int, generation: UUID) -> UUID: ...
