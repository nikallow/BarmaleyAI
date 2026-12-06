from dataclasses import dataclass
from typing import Literal
from uuid import UUID

type Grant = Literal["file.write", "shell.execute", "reminder.write"]
type Channel = Literal["cli", "telegram"]


@dataclass(frozen=True, slots=True)
class Authorization:
    workspace_id: str
    grants: frozenset[Grant]
    policy_version: str
    workspace_version: str


@dataclass(frozen=True, slots=True)
class Scope:
    owner_id: str
    conversation_id: UUID
    task_id: int
    authorization: Authorization


@dataclass(frozen=True, slots=True)
class RequestKey:
    owner_id: str
    channel: Channel
    key: str
