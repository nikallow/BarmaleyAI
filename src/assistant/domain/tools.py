from dataclasses import dataclass
from datetime import datetime
from typing import Literal

from .identity import TargetOS
from .json import Obj

type EffectOutcome = Literal["succeeded", "failed", "uncertain"]
type EffectStatus = Literal["pending", EffectOutcome]
type EffectEventName = Literal["confirmed", "completed", "failed", "cancelled", "uncertain"]


@dataclass(frozen=True)
class ToolResult:
    call_id: str
    status: Literal["ok", "denied", "invalid_args", "failed", "limit", "proposed"]
    content: Obj
    truncated: bool = False


@dataclass(frozen=True)
class ApprovedEffect:
    proposal_id: str
    tool_name: str
    arguments_json: str
    policy_version: str
    workspace_version: str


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
