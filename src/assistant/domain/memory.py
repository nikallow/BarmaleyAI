from dataclasses import dataclass
from datetime import datetime
from typing import Literal

from .json import Obj
from .tools import EffectEventName

type MemoryVisibility = Literal["conversation", "owner"]


@dataclass(frozen=True)
class MessageRecord:
    seq: int
    task_id: str
    data: Obj
    created_at: datetime


@dataclass(frozen=True)
class ApplicationEvent:
    seq: int
    task_id: str
    name: EffectEventName
    proposal_id: str
    tool_name: str
    result: str | None
    error_code: str | None
    created_at: datetime


type ConversationItem = MessageRecord | ApplicationEvent


@dataclass(frozen=True)
class Summary:
    through_seq: int
    text: str


@dataclass(frozen=True)
class HistorySnapshot:
    summary: Summary | None
    history_seq: int
    items: tuple[ConversationItem, ...]


@dataclass(frozen=True)
class Embedding:
    model: str
    vector: tuple[float, ...]


@dataclass(frozen=True)
class MessageRef:
    conversation: str
    seq: int


@dataclass(frozen=True)
class MemoryRecord:
    id: str
    owner: str
    source: MessageRef
    visibility: MemoryVisibility
    content: str
    embedding: Embedding


@dataclass(frozen=True)
class MemoryHit:
    id: str
    content: str
    distance: float
    source: MessageRef
