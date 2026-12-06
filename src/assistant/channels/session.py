from dataclasses import dataclass
from uuid import UUID

from assistant.domain.errors import AssistantError


@dataclass(slots=True)
class ChannelSession:
    active_conversation: UUID | None = None

    def require_conversation(self) -> UUID:
        if self.active_conversation is None:
            msg = "conversation_required"
            raise AssistantError(msg, "Select a conversation with /new or /use")

        return self.active_conversation
