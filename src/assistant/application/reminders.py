from datetime import UTC, datetime
from typing import Protocol
from uuid import UUID

from assistant.domain.errors import AssistantError
from assistant.domain.identity import Scope
from assistant.domain.json import Object
from assistant.domain.reminders import Reminder, ReminderDraft, parse_reminder
from assistant.domain.tasks import Proposal
from assistant.domain.tools import OperationResult


class ReminderStore(Protocol):
    async def list_reminders(self, owner_id: str, *, limit: int) -> tuple[Reminder, ...]: ...

    async def get_reminder(self, owner_id: str, reminder_id: UUID) -> Reminder: ...

    async def create_reminder_with_effect(
        self, scope: Scope, proposal_id: UUID, draft: ReminderDraft
    ) -> OperationResult: ...

    async def cancel_reminder_with_effect(
        self, scope: Scope, proposal_id: UUID, reminder_id: UUID
    ) -> OperationResult: ...


def _arg(args: Object, name: str) -> str:
    value = args.get(name)
    if not isinstance(value, str):
        msg = f"Invalid {name}"
        raise TypeError(msg)

    return value


def _draft(args: Object) -> ReminderDraft:
    return parse_reminder(_arg(args, "message"), _arg(args, "when"), _arg(args, "timezone"), now=datetime.now(UTC))


class ReminderService:
    def __init__(self, store: ReminderStore, *, configured: bool) -> None:
        self._store = store
        self._configured = configured

    @property
    def configured(self) -> bool:
        return self._configured

    async def list(self, owner_id: str) -> tuple[Reminder, ...]:
        return await self._store.list_reminders(owner_id, limit=100)

    async def preview(self, scope: Scope, name: str, arguments: Object) -> Object:
        if name == "create_reminder":
            if not self.configured:
                msg = "telegram_unavailable"
                raise AssistantError(msg, "Telegram is not configured")

            draft = _draft(arguments)
            return {
                "message": draft.message,
                "when": _arg(arguments, "when"),
                "timezone": draft.timezone,
                "scheduled_at": draft.scheduled_at.isoformat(),
            }

        if name != "cancel_reminder":
            msg = "Unknown reminder operation"
            raise ValueError(msg)

        reminder = await self._store.get_reminder(scope.owner_id, UUID(_arg(arguments, "id")))
        if reminder.state not in {"scheduled", "cancelled"}:
            msg = "reminder_not_cancellable"
            raise AssistantError(msg, "Reminder has already entered delivery")

        return {
            "id": str(reminder.id),
            "message": reminder.message,
            "when": reminder.scheduled_at.isoformat(),
            "timezone": reminder.timezone,
            "status": reminder.state,
        }

    async def apply(self, scope: Scope, proposal: Proposal) -> OperationResult:
        if proposal.tool_name == "create_reminder":
            if not self.configured:
                msg = "telegram_unavailable"
                raise AssistantError(msg, "Telegram is not configured")

            return await self._store.create_reminder_with_effect(scope, proposal.id, _draft(proposal.arguments))

        if proposal.tool_name == "cancel_reminder":
            return await self._store.cancel_reminder_with_effect(
                scope, proposal.id, UUID(_arg(proposal.arguments, "id"))
            )

        msg = "Unknown reminder operation"
        raise ValueError(msg)
