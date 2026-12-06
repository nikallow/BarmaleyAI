from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Literal
from uuid import UUID
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from assistant.domain.json import text_value

type ReminderState = Literal["scheduled", "delivering", "delivered", "failed", "uncertain", "cancelled"]


@dataclass(frozen=True, slots=True)
class ReminderDraft:
    message: str
    scheduled_at: datetime
    timezone: str


@dataclass(frozen=True, slots=True)
class Reminder:
    id: UUID
    message: str
    scheduled_at: datetime
    timezone: str
    state: ReminderState


def parse_reminder(message: str, when: str, timezone: str, *, now: datetime) -> ReminderDraft:
    text_value(message)
    if not message.strip() or len(message) > 3000:
        msg = "Reminder message must contain 1-3000 characters"
        raise ValueError(msg)

    try:
        local = datetime.fromisoformat(when)
        zone = ZoneInfo(timezone)
    except (ValueError, ZoneInfoNotFoundError) as exc:
        msg = "Invalid ISO timestamp or IANA timezone"
        raise ValueError(msg) from exc

    if local.utcoffset() is None or now.utcoffset() is None:
        msg = "Explicit UTC offset is required"
        raise ValueError(msg)

    utc = local.astimezone(UTC)
    canonical = utc.astimezone(zone)
    if canonical.replace(tzinfo=None) != local.replace(tzinfo=None) or canonical.utcoffset() != local.utcoffset():
        msg = "Timestamp does not match timezone"
        raise ValueError(msg)
    if utc <= now.astimezone(UTC):
        msg = "Reminder must be in the future"
        raise ValueError(msg)

    return ReminderDraft(message, utc, timezone)
