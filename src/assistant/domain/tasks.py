from dataclasses import dataclass
from datetime import datetime
from typing import Literal
from uuid import UUID

from assistant.domain.identity import Authorization, Channel, Scope
from assistant.domain.json import Object, object_value, parse_json
from assistant.domain.messages import Transcript

type TaskStatus = Literal["queued", "running", "completed", "failed", "cancelled", "uncertain"]
type TerminalStatus = Literal["completed", "failed", "cancelled", "uncertain"]


@dataclass(frozen=True, slots=True)
class Conversation:
    id: UUID
    owner_id: str
    title: str
    workspace_id: str
    last_seq: int
    created_at: datetime


@dataclass(frozen=True, slots=True)
class TaskView:
    id: int
    owner_id: str
    conversation_id: UUID
    source: Channel
    kind: Literal["turn", "effect"]
    status: TaskStatus
    queue_expires_at: datetime
    execution_deadline_at: datetime | None
    cancel_requested: bool
    final_text: str | None
    error_code: str | None
    known_effects: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class Proposal:
    id: UUID
    origin_task_id: int
    conversation_id: UUID
    owner_id: str
    tool_name: str
    arguments_json: str
    preview_json: str
    authorization: Authorization
    expires_at: datetime

    @property
    def arguments(self) -> Object:
        return object_value(parse_json(self.arguments_json, max_bytes=8 * 1024 * 1024))

    @property
    def preview(self) -> Object:
        return object_value(parse_json(self.preview_json, max_bytes=8 * 1024 * 1024))


@dataclass(frozen=True, slots=True)
class TurnResult:
    transcript: Transcript
    proposal_ids: tuple[UUID, ...] = ()

    @property
    def final_text(self) -> str:
        return self.transcript.final_text


@dataclass(frozen=True, slots=True)
class TurnJob:
    scope: Scope
    source: Channel
    text: str
    execution_deadline_at: datetime


@dataclass(frozen=True, slots=True)
class EffectJob:
    scope: Scope
    source: Channel
    proposal: Proposal
    execution_deadline_at: datetime


type Job = TurnJob | EffectJob


@dataclass(frozen=True, slots=True)
class ApplicationEvent:
    name: str
    data: Object


@dataclass(frozen=True, slots=True)
class TaskOutcome:
    status: TerminalStatus
    final_text: str | None = None
    error_code: str | None = None
    transcript: Transcript | None = None
    events: tuple[ApplicationEvent, ...] = ()
    proposal_ids: tuple[UUID, ...] = ()

    def __post_init__(self) -> None:
        if self.status == "completed":
            if self.final_text is None or not self.final_text.strip() or self.error_code is not None:
                msg = "Completed task requires final text and no error"
                raise ValueError(msg)
        elif self.final_text is not None or self.transcript is not None:
            msg = "Unsuccessful task cannot publish a successful transcript"
            raise ValueError(msg)

        if self.status in {"failed", "uncertain"} and self.error_code in {None, ""}:
            msg = "Failure requires an error code"
            raise ValueError(msg)

        if self.proposal_ids and (self.status != "completed" or self.transcript is None):
            msg = "Only a completed Turn may publish proposals"
            raise ValueError(msg)

        if self.transcript is not None and self.transcript.final_text != self.final_text:
            msg = "Final answer differs from transcript"
            raise ValueError(msg)


def reconcile_status(*, proposed: TerminalStatus, cancel_requested: bool, unresolved_effect: bool) -> TerminalStatus:
    if unresolved_effect:
        return "uncertain"
    if cancel_requested:
        return "cancelled"

    return proposed


def format_known_effect_summary(tool_name: str, status: Literal["succeeded", "failed"], result: Object) -> str:
    for key in ("path", "id", "code"):
        value = result.get(key)
        if isinstance(value, str) and value:
            return f"{tool_name} ({value}): {status}"

    return f"{tool_name}: {status}"
