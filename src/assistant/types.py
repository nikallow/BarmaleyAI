from dataclasses import dataclass
from datetime import datetime
from typing import Literal

type Json = None | bool | int | float | str | list[Json] | dict[str, Json]
type Obj = dict[str, Json]
type TargetOS = Literal["linux", "windows"]
type Channel = Literal["cli", "telegram"]
type TerminalStatus = Literal["completed", "failed", "cancelled", "uncertain"]
type TaskStatus = Literal["queued", "running", TerminalStatus]


@dataclass(frozen=True)
class Scope:
    owner: str
    conversation: str
    task: str
    workspace: str
    target_os: TargetOS
    grants: frozenset[str]


@dataclass(frozen=True)
class TurnOutput:
    messages: tuple[Obj, ...]


@dataclass(frozen=True)
class Actor:
    owner_id: str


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
    text: str
    status: TaskStatus
    cancel_requested: bool
    final_text: str | None
    error_code: str | None
    created_at: datetime
    deadline_at: datetime
    started_at: datetime | None
    finished_at: datetime | None


@dataclass(frozen=True)
class TurnJob:
    scope: Scope
    text: str
    deadline_at: datetime

    @property
    def ref(self) -> TaskRef:
        return TaskRef(self.scope.task, self.scope.owner)


@dataclass(frozen=True)
class MessageRecord:
    seq: int
    task_id: str
    data: Obj
    created_at: datetime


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


@dataclass(frozen=True)
class RunSpec:
    operation: Literal["shell_run", "file_tree", "file_read", "file_replace"]
    payload: Obj


@dataclass(frozen=True)
class RunResult:
    target_os: TargetOS
    outcome: Literal["exited", "timeout", "limit", "unavailable", "runner_error"]
    exit_code: int | None
    stdout: str
    stderr: str
    truncated: bool = False
