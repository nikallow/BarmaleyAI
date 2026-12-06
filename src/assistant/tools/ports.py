from collections.abc import Awaitable, Callable
from datetime import datetime
from typing import Protocol

from ..domain.identity import Scope
from ..domain.json import Json, Obj
from ..domain.tasks import Proposal
from ..domain.tools import EffectIntent, EffectOutcome, RunResult, RunSpec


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
    ) -> Proposal: ...


class EffectJournal(Protocol):
    async def record_intent(self, scope: Scope, tool_name: str, invocation_key: str) -> EffectIntent: ...

    async def record_outcome(self, effect_id: str, status: EffectOutcome) -> None: ...

    async def has_unresolved_effects(self, task_id: str) -> bool: ...

    async def has_effects(self, task_id: str) -> bool: ...


class SandboxRunner(Protocol):
    async def execute(self, scope: Scope, request: RunSpec, *, deadline: float) -> RunResult: ...


type EffectObserver = Callable[[EffectOutcome, Obj], Awaitable[None]]
