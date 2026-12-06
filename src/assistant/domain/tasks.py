from dataclasses import dataclass
from datetime import datetime
from typing import Literal

from .identity import EffectAuthorization, Scope, TargetOS
from .json import Json
from .messages import TurnOutput
from .tools import ApprovedEffect

type Channel = Literal["cli", "telegram"]
type TerminalStatus = Literal["completed", "failed", "cancelled", "uncertain"]
type TaskStatus = Literal["queued", "running", TerminalStatus]
type TaskKind = Literal["turn", "effect"]


@dataclass(frozen=True)
class Conversation:
    id: str
    owner_id: str
    title: str
    workspace_id: str
    target_os: TargetOS
    last_seq: int
    created_at: datetime


@dataclass(frozen=True)
class SubmitRequest:
    conversation_id: str
    source: Channel
    delivery_key: str
    text: str
    grants: frozenset[str]
    deadline_at: datetime


@dataclass(frozen=True)
class TaskRef:
    id: str
    owner_id: str


@dataclass(frozen=True)
class TaskView:
    id: str
    conversation_id: str
    text: str | None
    status: TaskStatus
    cancel_requested: bool
    final_text: str | None
    error_code: str | None
    created_at: datetime
    deadline_at: datetime
    started_at: datetime | None
    finished_at: datetime | None
    kind: TaskKind
    source: Channel
    proposal_id: str | None
    completed_effects: bool = False


@dataclass(frozen=True)
class Proposal:
    id: str
    origin: Scope
    tool_name: str
    arguments_json: str
    preview: Json
    authorization: EffectAuthorization
    expires_at: datetime
    created_at: datetime


@dataclass(frozen=True)
class TurnJob:
    scope: Scope
    text: str
    deadline_at: datetime
    source: Channel

    @property
    def ref(self) -> TaskRef:
        return TaskRef(self.scope.task, self.scope.owner)


@dataclass(frozen=True)
class EffectJob:
    scope: Scope
    effect: ApprovedEffect
    deadline_at: datetime
    source: Channel

    @property
    def ref(self) -> TaskRef:
        return TaskRef(self.scope.task, self.scope.owner)


type Job = TurnJob | EffectJob


@dataclass(frozen=True)
class DeliveryRequest:
    channel: Channel
    text: str


@dataclass(frozen=True)
class TaskOutcome:
    status: TerminalStatus
    final_text: str | None = None
    error_code: str | None = None
    output: TurnOutput | None = None
    delivery: DeliveryRequest | None = None
