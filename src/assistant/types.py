from dataclasses import dataclass
from datetime import datetime
from typing import Literal

type Json = None | bool | int | float | str | list[Json] | dict[str, Json]
type Obj = dict[str, Json]
type TargetOS = Literal["linux", "windows"]
type Channel = Literal["cli", "telegram"]
type TerminalStatus = Literal["completed", "failed", "cancelled", "uncertain"]
type TaskStatus = Literal["queued", "running", TerminalStatus]
type TaskKind = Literal["turn", "effect"]
type MemoryVisibility = Literal["conversation", "owner"]
type EffectOutcome = Literal["succeeded", "failed", "uncertain"]
type EffectStatus = Literal["pending", EffectOutcome]
type EffectEventName = Literal["confirmed", TerminalStatus]

CANCELLED_AFTER_EFFECTS = "cancelled_after_effects"
COMPLETED_EFFECTS_WARNING = "External actions already completed and remain in effect."


@dataclass(frozen=True)
class ToolCall:
    id: str
    name: str
    arguments: str


@dataclass(frozen=True)
class AssistantTurn:
    text: str | None
    calls: tuple[ToolCall, ...]
    finish_reason: str
    input_tokens: int | None
    output_tokens: int | None


@dataclass(frozen=True)
class ToolResult:
    call_id: str
    status: Literal["ok", "denied", "invalid_args", "failed", "limit", "proposed"]
    content: Obj
    truncated: bool = False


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


@dataclass
class TurnContextBudget:
    compactions: int = 0


class TurnError(Exception):
    """A terminal agent failure identified by a stable application error code."""

    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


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
class TurnJob:
    scope: Scope
    text: str
    deadline_at: datetime
    source: Channel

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
    """Model identifies a compatible embedding space."""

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


@dataclass(frozen=True)
class EffectAuthorization:
    policy_version: str
    workspace_version: str
    grants: frozenset[str]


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
class ApprovedEffect:
    proposal_id: str
    tool_name: str
    arguments_json: str
    policy_version: str
    workspace_version: str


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
class EffectRecord:
    id: str
    task_id: str
    invocation_key: str
    tool_name: str
    status: EffectStatus
    created_at: datetime
    finished_at: datetime | None


@dataclass(frozen=True)
class EffectIntent:
    effect: EffectRecord
    created: bool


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
