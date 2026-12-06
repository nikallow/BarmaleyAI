from datetime import UTC, datetime, timedelta
from logging import getLogger

from ..config import AuthorizationError, RuntimeSettings
from ..domain import (
    Actor,
    Channel,
    Conversation,
    ConversationItem,
    Proposal,
    SubmitRequest,
    TaskRef,
    TaskStatus,
    TaskView,
)
from .ports import AgentServiceStore, StoreNotFoundError

_log = getLogger(__name__)


class AgentService:
    def __init__(self, store: AgentServiceStore, settings: RuntimeSettings) -> None:
        self._store = store
        self._settings = settings

    async def create_conversation(self, actor: Actor, *, title: str, workspace_id: str) -> Conversation:
        self._settings.require_owner(actor)
        binding = self._settings.workspaces.get(workspace_id)
        if binding is None:
            raise AuthorizationError("Workspace binding is not authorized")

        if not title.strip() or "\0" in title:
            raise ValueError("Conversation title must be nonempty text")

        return await self._store.create_conversation(
            actor, title=title, workspace_id=workspace_id, target_os=binding.target_os
        )

    async def list_conversations(self, actor: Actor) -> tuple[Conversation, ...]:
        self._settings.require_owner(actor)
        return await self._store.list_conversations(actor)

    async def submit(
        self,
        actor: Actor,
        conversation_id: str,
        *,
        source: Channel,
        delivery_key: str,
        text: str,
        grants: frozenset[str] = frozenset(),
    ) -> TaskRef:
        self._settings.require_owner(actor)
        _validate_delivery(source, delivery_key)
        if not text.strip():
            raise ValueError("Turn text must not be blank")

        if any(not grant.strip() or "\0" in grant for grant in grants):
            raise ValueError("Requested grants must be nonempty text")

        conversation = await self._store.get_conversation(actor, conversation_id)
        if conversation is None:
            raise StoreNotFoundError("Conversation not found")

        authorization = self._settings.authorize(actor, conversation.workspace_id, conversation.target_os)
        request = SubmitRequest(
            conversation.id, source, delivery_key, text, grants & authorization.grants, self._deadline()
        )
        task = await self._store.enqueue(
            actor, request, expected_binding=(conversation.workspace_id, conversation.target_os)
        )
        _log.info("task_submitted", extra={"task_id": task.id, "source": source, "kind": "turn"})
        return task

    async def get_task(self, actor: Actor, task_id: str) -> TaskView:
        self._settings.require_owner(actor)
        task = await self._store.get_task(actor, task_id)
        if task is None:
            raise StoreNotFoundError("Task not found")

        return task

    async def list_history(
        self, actor: Actor, conversation_id: str, after_seq: int = 0
    ) -> tuple[ConversationItem, ...]:
        self._settings.require_owner(actor)
        if not 0 <= after_seq < 2**63:
            raise ValueError("History sequence must be a nonnegative bigint")

        history = await self._store.list_history(actor, conversation_id, after_seq)
        if history is None:
            raise StoreNotFoundError("Conversation not found")

        return history

    async def cancel(self, actor: Actor, task_id: str) -> TaskStatus:
        self._settings.require_owner(actor)
        status = await self._store.request_cancel(actor, task_id)
        if status is None:
            raise StoreNotFoundError("Task not found")

        _log.info("task_cancel_requested", extra={"task_id": task_id, "status": status})
        return status

    async def get_proposal(self, actor: Actor, proposal_id: str) -> Proposal:
        self._settings.require_owner(actor)
        proposal = await self._store.get_proposal(actor, proposal_id)
        if proposal is None:
            raise StoreNotFoundError("Proposal not found")

        return proposal

    async def confirm(self, actor: Actor, proposal_id: str, *, source: Channel, delivery_key: str) -> TaskRef:
        self._settings.require_owner(actor)
        _validate_delivery(source, delivery_key)

        proposal = await self.get_proposal(actor, proposal_id)
        origin = proposal.origin
        try:
            authorization = self._settings.authorize(actor, origin.workspace, origin.target_os)
        except AuthorizationError:
            authorization = None

        if authorization is not None and (
            authorization.policy_version != proposal.authorization.policy_version
            or authorization.workspace_version != proposal.authorization.workspace_version
            or not proposal.authorization.grants <= authorization.grants
        ):
            authorization = None

        # A None authorization permits only an identical replay. The Store checks the current
        # conversation binding, expiry and unique delivery atomically for new confirmations.
        task = await self._store.confirm_and_enqueue(
            actor,
            proposal.id,
            source=source,
            delivery_key=delivery_key,
            deadline_at=self._deadline(),
            authorization=authorization,
        )
        _log.info("task_submitted", extra={"task_id": task.id, "source": source, "kind": "effect"})
        return task

    def _deadline(self) -> datetime:
        return datetime.now(UTC) + timedelta(seconds=self._settings.task_timeout)


def _validate_delivery(source: Channel, delivery_key: str) -> None:
    if source not in ("cli", "telegram") or not delivery_key.strip() or "\0" in delivery_key:
        raise ValueError("A supported source and a nonempty delivery key are required")
