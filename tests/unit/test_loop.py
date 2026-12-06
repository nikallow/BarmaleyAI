import asyncio
from collections.abc import Sequence
from typing import override
from uuid import uuid4

from assistant.agent.loop import AgentLoop
from assistant.agent.ports import ContextProvider, ContextSession, ModelGateway
from assistant.agent.ports import Dispatcher as DispatcherPort
from assistant.domain.extensions import ExtensionState
from assistant.domain.identity import Authorization, Scope
from assistant.domain.json import Object
from assistant.domain.memory import Embedding
from assistant.domain.messages import AssistantMessage, Message, ModelResponse, ToolCall, Usage
from assistant.domain.time import Deadline
from assistant.domain.tools import ToolResult


class Context(ContextProvider, ContextSession):
    @property
    @override
    def extensions(self) -> ExtensionState:
        return self._extensions

    @override
    async def begin(self, scope: Scope, text: str, *, deadline: Deadline) -> Context:
        self._extensions = ExtensionState()
        return self

    @override
    async def prepare(
        self, current: Sequence[Message], tools: Sequence[Object], *, deadline: Deadline
    ) -> tuple[Object, ...]:
        return tuple(message.to_json() for message in current)


class Gateway(ModelGateway):
    def __init__(self, group_size: int) -> None:
        self.group_size = group_size
        self.tools: list[int] = []

    @override
    async def complete(
        self, *, messages: Sequence[Object], tools: Sequence[Object], model: str, max_output: int, deadline: Deadline
    ) -> ModelResponse:
        self.tools.append(len(tools))
        if len(self.tools) == 1:
            calls = tuple(ToolCall(str(i), "file_read", "{}") for i in range(self.group_size))
            return ModelResponse(AssistantMessage(None, calls), "tool_calls", Usage(None, None))
        return ModelResponse(AssistantMessage("Done"), "stop", Usage(None, None))

    @override
    async def count_tokens(
        self, *, messages: Sequence[Object], tools: Sequence[Object], model: str, deadline: Deadline
    ) -> int:
        return 1

    @override
    async def embed(self, *, text: str, model: str, space: str, deadline: Deadline) -> Embedding:
        return Embedding(space, (1.0,))


class Dispatcher(DispatcherPort):
    def __init__(self) -> None:
        self.calls: list[str] = []

    @override
    def schemas(self, scope: Scope, extensions: ExtensionState) -> tuple[Object, ...]:
        return ({"type": "function"},)

    @override
    async def invoke(
        self, scope: Scope, call: ToolCall, extensions: ExtensionState, *, deadline: Deadline
    ) -> ToolResult:
        self.calls.append(call.id)
        return ToolResult(call.id, "invalid_args", {"code": "invalid_args"})


def test_overbudget_group_rejected_atomically() -> None:
    scope = Scope("owner", uuid4(), 1, Authorization("workspace", frozenset(), "1", "1"))
    gateway, dispatcher = Gateway(13), Dispatcher()

    result = asyncio.run(
        AgentLoop(gateway, Context(), dispatcher, max_output=64).run(scope, "Test", deadline=Deadline.after(3))
    )

    assert result.final_text == "Done"
    assert dispatcher.calls == []
    assert gateway.tools == [1, 0]
    assert len(result.transcript.messages) == 16


def test_twelve_calls_consumed_even_on_error() -> None:
    scope = Scope("owner", uuid4(), 1, Authorization("workspace", frozenset(), "1", "1"))
    gateway, dispatcher = Gateway(12), Dispatcher()

    result = asyncio.run(
        AgentLoop(gateway, Context(), dispatcher, max_output=64).run(scope, "Test", deadline=Deadline.after(3))
    )

    assert result.final_text == "Done"
    assert len(dispatcher.calls) == 12
    assert gateway.tools == [1, 0]
