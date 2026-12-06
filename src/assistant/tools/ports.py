from collections.abc import Awaitable, Callable
from datetime import datetime
from typing import Protocol
from uuid import UUID

from assistant.domain.extensions import ExtensionState
from assistant.domain.identity import Scope
from assistant.domain.json import Object
from assistant.domain.reminders import Reminder
from assistant.domain.tasks import Proposal
from assistant.domain.time import Deadline
from assistant.domain.tools import EffectIntent, KnownEffectStatus, OperationResult, WorkspaceRequest
from assistant.tools.catalog import ToolDefinition

type EffectObserver = Callable[[KnownEffectStatus, Object], Awaitable[None]]


class WorkspaceBackend(Protocol):
    @property
    def available(self) -> bool: ...

    async def execute(
        self, scope: Scope, request: WorkspaceRequest, *, deadline: Deadline, observe: EffectObserver | None = None
    ) -> OperationResult: ...


class Extensions(Protocol):
    @property
    def skills_available(self) -> bool: ...

    def mcp_definitions(self) -> tuple[ToolDefinition, ...]: ...

    async def ensure_instructions(
        self, scope: Scope, path: str, state: ExtensionState, *, is_directory: bool, deadline: Deadline
    ) -> bool: ...

    async def load_skill(self, scope: Scope, name: str, state: ExtensionState, *, deadline: Deadline) -> Object: ...

    async def invoke_mcp(self, scope: Scope, name: str, args: Object, *, deadline: Deadline) -> OperationResult: ...


class ProposalStore(Protocol):
    async def create_proposal(
        self, scope: Scope, *, tool_name: str, arguments: Object, preview: Object, expires_at: datetime
    ) -> Proposal: ...


class EffectJournal(Protocol):
    async def record_intent(self, scope: Scope, *, tool_name: str, invocation_key: str) -> EffectIntent: ...

    async def record_outcome(self, effect_id: UUID, status: KnownEffectStatus, result: Object) -> None: ...


class ReminderBackend(Protocol):
    @property
    def configured(self) -> bool: ...

    async def list(self, owner_id: str) -> tuple[Reminder, ...]: ...

    async def preview(self, scope: Scope, name: str, arguments: Object) -> Object: ...

    async def apply(self, scope: Scope, proposal: Proposal) -> OperationResult: ...
