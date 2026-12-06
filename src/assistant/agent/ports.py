from dataclasses import dataclass
from typing import Protocol

from ..domain.identity import Actor, Scope
from ..domain.json import Obj
from ..domain.memory import HistorySnapshot, Summary
from ..domain.messages import AssistantTurn, ToolCall
from ..domain.tools import ToolResult


@dataclass
class TurnContextBudget:
    compactions: int = 0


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
    ) -> bool: ...
