from dataclasses import dataclass

from .json import Obj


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
class TurnOutput:
    messages: tuple[Obj, ...]
