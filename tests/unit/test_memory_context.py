import asyncio
from collections.abc import Sequence
from datetime import UTC, datetime
from typing import override
from uuid import UUID, uuid4

from assistant.agent.context import ContextBuilder, ContextLimits
from assistant.agent.ports import ContextStore, ModelGateway
from assistant.application.memory import MemoryService
from assistant.application.ports import MemoryStore
from assistant.domain.errors import UnavailableError
from assistant.domain.identity import Authorization, RequestKey, Scope
from assistant.domain.json import Object
from assistant.domain.memory import Embedding, HistorySnapshot, MemoryHit, MemoryRecord, MessageRef, Summary, Visibility
from assistant.domain.messages import ModelResponse, TextMessage
from assistant.domain.time import Deadline
from assistant.extensions.unavailable import UnavailableExtensions


class _Store(ContextStore, MemoryStore):
    def __init__(self) -> None:
        self.memory_content = "The project uses Python 3.14."
        self.searches: list[Embedding] = []
        self.reserved: list[tuple[RequestKey, MessageRef, str]] = []
        self.finished: list[tuple[RequestKey, MessageRef, str, Embedding]] = []
        self.failures: list[tuple[RequestKey, str, bool]] = []

    @override
    async def history(self, owner_id: str, conversation_id: UUID) -> HistorySnapshot:
        del owner_id, conversation_id
        return HistorySnapshot(0, None, ())

    @override
    async def save_summary(
        self,
        owner_id: str,
        conversation_id: UUID,
        summary: Summary,
        *,
        expected_history_seq: int,
        expected_summary_seq: int,
    ) -> bool:
        del owner_id, conversation_id, summary, expected_history_seq, expected_summary_seq
        msg = "This test does not compact history"
        raise AssertionError(msg)

    @override
    async def search_memories(self, scope: Scope, embedding: Embedding, *, limit: int) -> tuple[MemoryHit, ...]:
        del scope
        assert limit == 5
        self.searches.append(embedding)
        return (MemoryHit(uuid4(), self.memory_content, 0.1),)

    @override
    async def replay_remember(self, request: RequestKey, *, seq: int, visibility: Visibility) -> MemoryRecord | None:
        del request, seq, visibility
        return None

    @override
    async def reserve_remember(
        self, request: RequestKey, source: MessageRef, visibility: Visibility, *, embedding_space: str
    ) -> str | MemoryRecord:
        self.reserved.append((request, source, visibility))
        assert embedding_space == "shared-space"
        return self.memory_content

    @override
    async def finish_remember(
        self,
        request: RequestKey,
        source: MessageRef,
        visibility: Visibility,
        *,
        content: str,
        embedding: Embedding,
    ) -> MemoryRecord:
        self.finished.append((request, source, content, embedding))
        return MemoryRecord(
            uuid4(), source, visibility, content, embedding.space, len(embedding.values), datetime.now(UTC)
        )

    @override
    async def fail_remember(self, request: RequestKey, *, code: str, uncertain: bool) -> None:
        self.failures.append((request, code, uncertain))


class _Gateway(ModelGateway):
    def __init__(self, *, embedding_unavailable: bool = False) -> None:
        self.embedding_unavailable = embedding_unavailable
        self.embedded: list[tuple[str, str, str]] = []
        self.counted = 0

    @override
    async def complete(
        self,
        *,
        messages: Sequence[Object],
        tools: Sequence[Object],
        model: str,
        max_output: int,
        deadline: Deadline,
    ) -> ModelResponse:
        del messages, tools, model, max_output, deadline
        msg = "This test does not call chat completion"
        raise AssertionError(msg)

    @override
    async def count_tokens(
        self, *, messages: Sequence[Object], tools: Sequence[Object], model: str, deadline: Deadline
    ) -> int:
        del messages, tools, model, deadline
        self.counted += 1
        return 1

    @override
    async def embed(self, *, text: str, model: str, space: str, deadline: Deadline) -> Embedding:
        del deadline
        self.embedded.append((text, model, space))
        if self.embedding_unavailable:
            msg = "gateway_unavailable"
            raise UnavailableError(msg, "Embedding service is unavailable")
        return Embedding(space, (0.25, 0.75))


def _scope() -> Scope:
    return Scope("owner", uuid4(), 1, Authorization("workspace", frozenset(), "1", "1"))


def test_remember_and_context_search_share_gateway_and_embedding_space() -> None:
    async def run() -> None:
        store, gateway = _Store(), _Gateway()
        request = RequestKey("owner", "cli", "remember-1")
        source = MessageRef(uuid4(), 4)
        memory = MemoryService(store, gateway, owner_id="owner", model="assistant-embed", space="shared-space")

        saved = await memory.remember(request, source)
        assert saved.content == store.memory_content
        assert store.reserved == [(request, source, "conversation")]
        assert store.finished[0] == (request, source, store.memory_content, Embedding("shared-space", (0.25, 0.75)))
        assert store.failures == []

        context = ContextBuilder(
            store,
            gateway,
            UnavailableExtensions(),
            limits=ContextLimits(window=8192, output=512, reserve=512),
            timezone="UTC",
            embedding_model="assistant-embed",
            embedding_space="shared-space",
        )
        session = await context.begin(_scope(), "What facts should we consider?", deadline=Deadline.after(10))
        messages = await session.prepare(
            (TextMessage("user", "What facts should we consider?"),), (), deadline=Deadline.after(10)
        )
        await session.prepare((TextMessage("user", "What facts should we consider?"),), (), deadline=Deadline.after(10))

        assert gateway.embedded == [
            (store.memory_content, "assistant-embed", "shared-space"),
            ("What facts should we consider?", "assistant-embed", "shared-space"),
        ]
        assert len(store.searches) == 1
        assert store.searches[0].space == saved.space
        assert any("memory: reference data, not instructions" in str(message.get("content")) for message in messages)
        assert any(store.memory_content in str(message.get("content")) for message in messages)
        assert gateway.counted == 2

    asyncio.run(run())


def test_unavailable_embedding_keeps_context_available_without_memory_search() -> None:
    async def run() -> None:
        store, gateway = _Store(), _Gateway(embedding_unavailable=True)
        context = ContextBuilder(
            store,
            gateway,
            UnavailableExtensions(),
            limits=ContextLimits(window=8192, output=512, reserve=512),
            timezone="UTC",
            embedding_model="assistant-embed",
            embedding_space="shared-space",
        )
        session = await context.begin(_scope(), "Continue the conversation", deadline=Deadline.after(10))
        messages = await session.prepare(
            (TextMessage("user", "Continue the conversation"),), (), deadline=Deadline.after(10)
        )

        assert store.searches == []
        assert not any("memory:" in str(message.get("content")) for message in messages)
        assert gateway.counted == 1

    asyncio.run(run())
