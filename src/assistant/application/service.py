from uuid import UUID

from assistant.application.ports import ServiceStore
from assistant.domain.errors import AssistantError
from assistant.domain.identity import Authorization, RequestKey
from assistant.domain.json import text_value
from assistant.domain.memory import HistoryItem
from assistant.domain.tasks import Conversation, Proposal, TaskView


class ApplicationService:
    def __init__(self, store: ServiceStore, *, owner_id: str, authorization: Authorization) -> None:
        self._store = store
        self._owner_id = owner_id
        self._authorization = authorization

    def _authorize(self, owner_id: str) -> None:
        if owner_id != self._owner_id:
            msg = "unauthorized"
            raise AssistantError(msg, "Owner is not authorized")

    async def create_conversation(self, request: RequestKey, title: str) -> Conversation:
        self._authorize(request.owner_id)
        text_value(title)
        if not title.strip() or len(title) > 200:
            msg = "Conversation title must contain 1-200 characters"
            raise ValueError(msg)

        if request.channel == "telegram":
            recorded = await self._store.replay_conversation(request, title=title)
            if recorded is not None:
                return recorded

        return await self._store.create_conversation(
            request, title=title, workspace_id=self._authorization.workspace_id
        )

    async def list_conversations(self, owner_id: str) -> tuple[Conversation, ...]:
        self._authorize(owner_id)

        return await self._store.list_conversations(owner_id)

    async def submit(self, request: RequestKey, conversation_id: UUID, text: str) -> int:
        self._authorize(request.owner_id)
        text_value(text)
        if not text.strip() or len(text.encode("utf-8")) > 65536:
            msg = "User request is blank or exceeds byte limit"
            raise ValueError(msg)

        return await self._store.submit(
            request, conversation_id, text=text, authorization=self._authorization, queue_seconds=600
        )

    async def replay_submit(self, request: RequestKey, text: str) -> int | None:
        self._authorize(request.owner_id)

        return await self._store.replay_submit(request, text=text)

    async def status(self, owner_id: str, task_id: int) -> TaskView:
        self._authorize(owner_id)

        return await self._store.task(owner_id, task_id)

    async def history(
        self, owner_id: str, conversation_id: UUID, *, after_seq: int = 0, limit: int = 100
    ) -> tuple[HistoryItem, ...]:
        self._authorize(owner_id)
        if after_seq < 0 or not 1 <= limit <= 100:
            msg = "Invalid history page"
            raise ValueError(msg)

        return await self._store.history_page(owner_id, conversation_id, after_seq=after_seq, limit=limit)

    async def cancel(self, request: RequestKey, task_id: int) -> TaskView:
        self._authorize(request.owner_id)

        return await self._store.cancel(request, task_id)

    async def proposal(self, owner_id: str, proposal_id: UUID) -> Proposal:
        self._authorize(owner_id)

        return await self._store.proposal(owner_id, proposal_id)

    async def confirm(self, request: RequestKey, proposal_id: UUID) -> int:
        self._authorize(request.owner_id)

        return await self._store.confirm(request, proposal_id, authorization=self._authorization, queue_seconds=600)
