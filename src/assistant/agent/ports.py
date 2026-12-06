from collections.abc import Sequence
from typing import Protocol
from uuid import UUID

from assistant.domain.extensions import ExtensionState
from assistant.domain.identity import Scope
from assistant.domain.json import Object
from assistant.domain.memory import Embedding, HistorySnapshot, MemoryHit, Summary
from assistant.domain.messages import Message, ModelResponse, ToolCall
from assistant.domain.time import Deadline
from assistant.domain.tools import ToolResult


class ModelGateway(Protocol):
    async def complete(
        self, *, messages: Sequence[Object], tools: Sequence[Object], model: str, max_output: int, deadline: Deadline
    ) -> ModelResponse: ...

    async def count_tokens(
        self, *, messages: Sequence[Object], tools: Sequence[Object], model: str, deadline: Deadline
    ) -> int: ...

    async def embed(self, *, text: str, model: str, space: str, deadline: Deadline) -> Embedding: ...


class ContextStore(Protocol):
    async def history(self, owner_id: str, conversation_id: UUID) -> HistorySnapshot: ...

    async def save_summary(
        self,
        owner_id: str,
        conversation_id: UUID,
        summary: Summary,
        *,
        expected_history_seq: int,
        expected_summary_seq: int,
    ) -> bool: ...

    async def search_memories(self, scope: Scope, embedding: Embedding, *, limit: int) -> tuple[MemoryHit, ...]: ...


class InstructionProvider(Protocol):
    async def begin(self, scope: Scope, *, deadline: Deadline) -> ExtensionState: ...


class ContextSession(Protocol):
    @property
    def extensions(self) -> ExtensionState: ...

    async def prepare(
        self, current: Sequence[Message], tools: Sequence[Object], *, deadline: Deadline
    ) -> tuple[Object, ...]: ...


class ContextProvider(Protocol):
    async def begin(self, scope: Scope, text: str, *, deadline: Deadline) -> ContextSession: ...


class Dispatcher(Protocol):
    def schemas(self, scope: Scope, extensions: ExtensionState) -> tuple[Object, ...]: ...

    async def invoke(
        self, scope: Scope, call: ToolCall, extensions: ExtensionState, *, deadline: Deadline
    ) -> ToolResult: ...
