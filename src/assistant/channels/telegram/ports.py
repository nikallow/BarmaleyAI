from typing import Protocol

from assistant.channels.telegram.models import TelegramCallback, TelegramMessage, TelegramReply, TelegramUpdate
from assistant.domain.delivery import SendResult
from assistant.domain.errors import AssistantError, ProtocolError, UnavailableError
from assistant.domain.identity import RequestKey
from assistant.domain.time import Deadline


class TelegramUnavailableError(UnavailableError):
    def __init__(self, code: str, message: str, *, retry_after: int | None = None) -> None:
        super().__init__(code, message)
        self.retry_after = retry_after


class TelegramResponseTooLargeError(ProtocolError):
    def __init__(self) -> None:
        super().__init__("telegram_response_too_large", "Telegram response exceeds the byte limit")


class TelegramPollingStoppedError(AssistantError):
    """A permanent rejection or protocol problem in the inbound Bot API."""


class UpdateSource(Protocol):
    async def get_me(self, *, deadline: Deadline) -> int: ...

    async def get_updates(
        self, *, offset: int | None, poll_timeout: int, limit: int, deadline: Deadline
    ) -> tuple[TelegramUpdate, ...]:
        """Return a validated batch with strictly increasing update IDs at or above the offset."""
        ...


class UpdateHandler(Protocol):
    async def handle(
        self, request: RequestKey, update: TelegramMessage | TelegramCallback, *, bot_id: int
    ) -> TelegramReply | None:
        """Return after durable registration or completion, using stable arguments on replay."""
        ...


class ReplyTransport(Protocol):
    async def send_reply(self, reply: TelegramReply, *, deadline: Deadline) -> SendResult: ...

    async def answer_callback_query(self, callback_id: str, *, deadline: Deadline) -> None: ...
