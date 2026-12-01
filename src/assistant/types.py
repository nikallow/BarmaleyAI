from dataclasses import dataclass
from typing import Literal

type Json = None | bool | int | float | str | list[Json] | dict[str, Json]
type Obj = dict[str, Json]
type TargetOS = Literal["linux", "windows"]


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
