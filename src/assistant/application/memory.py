from assistant.agent.ports import ModelGateway
from assistant.application.ports import MemoryStore
from assistant.domain.errors import AssistantError
from assistant.domain.identity import RequestKey
from assistant.domain.memory import MemoryRecord, MessageRef, Visibility
from assistant.domain.time import Deadline


class MemoryService:
    def __init__(
        self, store: MemoryStore, gateway: ModelGateway, *, owner_id: str, model: str | None, space: str | None
    ) -> None:
        self._store = store
        self._gateway = gateway
        self._owner_id = owner_id
        self._model = model
        self._space = space

    async def replay_remember(self, request: RequestKey, seq: int, visibility: Visibility) -> MemoryRecord | None:
        if request.owner_id != self._owner_id:
            msg = "unauthorized"
            raise AssistantError(msg, "Owner is not authorized")

        return await self._store.replay_remember(request, seq=seq, visibility=visibility)

    async def remember(
        self, request: RequestKey, source: MessageRef, visibility: Visibility = "conversation"
    ) -> MemoryRecord:
        if request.owner_id != self._owner_id:
            msg = "unauthorized"
            raise AssistantError(msg, "Owner is not authorized")
        if self._model is None or self._space is None:
            msg = "memory_unavailable"
            raise AssistantError(msg, "Embedding route is not configured")

        reserved = await self._store.reserve_remember(request, source, visibility, embedding_space=self._space)
        if isinstance(reserved, MemoryRecord):
            return reserved

        try:
            embedding = await self._gateway.embed(
                text=reserved, model=self._model, space=self._space, deadline=Deadline.after(15)
            )
        except AssistantError as exc:
            await self._store.fail_remember(request, code=exc.failure.code, uncertain=True)
            raise

        return await self._store.finish_remember(request, source, visibility, content=reserved, embedding=embedding)
