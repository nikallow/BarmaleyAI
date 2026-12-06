from dataclasses import dataclass
from datetime import datetime
from typing import Literal
from uuid import UUID

from assistant.domain.json import Object

type DeliveryState = Literal["pending", "sending", "sent", "failed", "uncertain"]

TELEGRAM_TEXT_LIMIT = 4096


def clip_message(text: str, limit: int = TELEGRAM_TEXT_LIMIT) -> str:
    if len(text) <= limit:
        return text

    return text[: limit - 1] + "…"


@dataclass(frozen=True, slots=True)
class Delivery:
    id: UUID
    destination: int
    text: str
    buttons: tuple[Object, ...]
    attempt_count: int


@dataclass(frozen=True, slots=True)
class SendResult:
    status: Literal["sent", "rejected_temporary", "rejected_permanent", "uncertain"]
    external_message_id: int | None = None
    error_code: str | None = None
    retry_at: datetime | None = None

    def __post_init__(self) -> None:
        if self.status == "sent" and (self.external_message_id is None or self.external_message_id <= 0):
            msg = "Successful send requires a Telegram message ID"
            raise ValueError(msg)
        if self.status != "sent" and (self.external_message_id is not None or self.error_code in {None, ""}):
            msg = "Rejected or uncertain send requires an error code and no external ID"
            raise ValueError(msg)
        if self.retry_at is not None and self.status != "rejected_temporary":
            msg = "Only a known temporary rejection may retry"
            raise ValueError(msg)
