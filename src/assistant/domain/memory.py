from dataclasses import dataclass
from datetime import datetime
from math import isfinite
from struct import pack, unpack
from typing import Literal
from uuid import UUID

from assistant.domain.json import Object

type Visibility = Literal["conversation", "owner"]


@dataclass(frozen=True, slots=True)
class MessageRef:
    conversation_id: UUID
    seq: int


@dataclass(frozen=True, slots=True)
class HistoryItem:
    seq: int
    task_id: int
    kind: Literal["message", "event"]
    data: Object


@dataclass(frozen=True, slots=True)
class Summary:
    through_seq: int
    text: str


@dataclass(frozen=True, slots=True)
class HistorySnapshot:
    last_seq: int
    summary: Summary | None
    items: tuple[HistoryItem, ...]


@dataclass(frozen=True, slots=True)
class Embedding:
    space: str
    values: tuple[float, ...]

    def __post_init__(self) -> None:
        if not self.space.strip() or not 1 <= len(self.values) <= 16000:
            msg = "Invalid embedding space or dimensions"
            raise ValueError(msg)

        try:
            normalized = tuple(unpack("!f", pack("!f", value))[0] for value in self.values)
        except (OverflowError, TypeError) as exc:
            msg = "Embedding is not representable as float32"
            raise ValueError(msg) from exc

        if not all(isfinite(value) for value in normalized) or not any(normalized):
            msg = "Embedding must contain finite values and have nonzero norm"
            raise ValueError(msg)

        object.__setattr__(self, "values", normalized)


@dataclass(frozen=True, slots=True)
class MemoryHit:
    id: UUID
    content: str
    distance: float


@dataclass(frozen=True, slots=True)
class MemoryRecord:
    id: UUID
    source: MessageRef
    visibility: Visibility
    content: str
    space: str
    dimension: int
    created_at: datetime
