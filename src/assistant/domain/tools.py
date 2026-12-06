import asyncio
from dataclasses import dataclass
from typing import Literal
from uuid import UUID

from assistant.domain.json import Object, encode_json
from assistant.domain.messages import ToolMessage

type ToolStatus = Literal["ok", "denied", "invalid_args", "failed", "limit", "proposed"]
type EffectStatus = Literal["pending", "succeeded", "failed", "uncertain"]
type KnownEffectStatus = Literal["succeeded", "failed", "uncertain"]
type OperationStatus = Literal["ok", "failed", "limit", "unavailable"]
type CleanupStatus = Literal["not_started", "confirmed", "unconfirmed"]
type WorkspaceOperation = Literal["file_tree", "file_read", "file_replace", "shell_run"]


@dataclass(frozen=True, slots=True)
class ToolResult:
    call_id: str
    status: ToolStatus
    content: Object
    truncated: bool = False
    proposal_id: UUID | None = None

    def __post_init__(self) -> None:
        if (self.status == "proposed") != (self.proposal_id is not None):
            msg = "Only proposed results carry a trusted proposal ID"
            raise ValueError(msg)

    def to_message(self) -> ToolMessage:
        return ToolMessage(
            self.call_id, encode_json({"status": self.status, "content": self.content, "truncated": self.truncated})
        )


@dataclass(frozen=True, slots=True)
class EffectObservation:
    status: KnownEffectStatus
    result: Object


@dataclass(frozen=True, slots=True)
class OperationResult:
    status: OperationStatus
    content: Object
    effect: EffectObservation | None = None
    cleanup: CleanupStatus = "not_started"
    truncated: bool = False


@dataclass(frozen=True, slots=True)
class EffectIntent:
    id: UUID
    created: bool
    status: EffectStatus
    result: Object | None = None


@dataclass(frozen=True, slots=True)
class WorkspaceRequest:
    operation: WorkspaceOperation
    arguments: Object


@dataclass(frozen=True, slots=True)
class ApprovedResult:
    content: Object
    effect: EffectObservation
    cleanup: CleanupStatus


class OperationCancelledError(asyncio.CancelledError):
    """Cancellation carrying the observed operation and cleanup result established before exit."""

    def __init__(self, result: OperationResult) -> None:
        super().__init__()
        self.result = result
