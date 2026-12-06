from dataclasses import dataclass
from uuid import UUID

from assistant.domain.errors import AssistantError
from assistant.domain.tasks import Conversation


@dataclass(slots=True)
class ChannelSession:
    active_conversation: UUID | None = None

    def select(self, conversations: tuple[Conversation, ...], conversation_id: UUID) -> Conversation:
        for conversation in conversations:
            if conversation.id == conversation_id:
                self.active_conversation = conversation.id
                return conversation

        msg = "conversation_not_found"
        raise AssistantError(msg, "Conversation not found")

    def require_conversation(self) -> UUID:
        if self.active_conversation is None:
            msg = "conversation_required"
            raise AssistantError(msg, "Select a conversation with /new or /use")

        return self.active_conversation
