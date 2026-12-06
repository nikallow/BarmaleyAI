from dataclasses import dataclass
from typing import Literal

type TargetOS = Literal["linux", "windows"]


@dataclass(frozen=True)
class Actor:
    owner_id: str


@dataclass(frozen=True)
class Scope:
    owner: str
    conversation: str
    task: str
    workspace: str
    target_os: TargetOS
    grants: frozenset[str]


@dataclass(frozen=True)
class EffectAuthorization:
    policy_version: str
    workspace_version: str
    grants: frozenset[str]
