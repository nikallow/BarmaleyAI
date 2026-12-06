from dataclasses import dataclass
from typing import Literal

from assistant.domain.json import Json, Object, encode_json, text_value


@dataclass(frozen=True, slots=True)
class ToolCall:
    id: str
    name: str
    arguments: str

    def to_json(self) -> Object:
        return {"id": self.id, "type": "function", "function": {"name": self.name, "arguments": self.arguments}}


@dataclass(frozen=True, slots=True)
class TextMessage:
    role: Literal["system", "user"]
    content: str

    def to_json(self) -> Object:
        return {"role": self.role, "content": text_value(self.content)}


@dataclass(frozen=True, slots=True)
class AssistantMessage:
    content: str | None
    calls: tuple[ToolCall, ...] = ()

    def to_json(self) -> Object:
        data: Object = {"role": "assistant", "content": self.content}
        if self.calls:
            data["tool_calls"] = [call.to_json() for call in self.calls]
        return data


@dataclass(frozen=True, slots=True)
class ToolMessage:
    call_id: str
    content: str

    def to_json(self) -> Object:
        return {"role": "tool", "tool_call_id": self.call_id, "content": self.content}


type Message = TextMessage | AssistantMessage | ToolMessage


@dataclass(frozen=True, slots=True)
class Usage:
    input_tokens: int | None
    output_tokens: int | None


@dataclass(frozen=True, slots=True)
class ModelResponse:
    message: AssistantMessage
    finish_reason: str
    usage: Usage


@dataclass(frozen=True, slots=True)
class Transcript:
    messages: tuple[Message, ...]

    def __post_init__(self) -> None:
        if len(self.messages) < 2:
            msg = "Transcript must contain a user request and final answer"
            raise ValueError(msg)

        first, last = self.messages[0], self.messages[-1]
        if not isinstance(first, TextMessage) or first.role != "user" or not first.content.strip():
            msg = "Transcript must start with a user message"
            raise ValueError(msg)
        if not isinstance(last, AssistantMessage) or last.calls or last.content is None or not last.content.strip():
            msg = "Transcript must end with a nonempty final answer"
            raise ValueError(msg)

        self._validate_tool_sequence(last)

    def _validate_tool_sequence(self, final: AssistantMessage) -> None:
        pending: list[str] = []
        seen: set[str] = set()

        for message in self.messages[1:]:
            if isinstance(message, AssistantMessage):
                if pending:
                    msg = "Unpaired tool calls"
                    raise ValueError(msg)
                if not message.calls and message is not final:
                    msg = "Unexpected intermediate final answer"
                    raise ValueError(msg)
                for call in message.calls:
                    if not call.id or call.id in seen:
                        msg = "Duplicate or empty tool call ID"
                        raise ValueError(msg)
                    seen.add(call.id)
                    pending.append(call.id)
            elif isinstance(message, ToolMessage):
                if not pending or pending.pop(0) != message.call_id:
                    msg = "Unexpected tool response"
                    raise ValueError(msg)
            else:
                msg = "Unexpected message in transcript"
                raise TypeError(msg)

        if pending:
            msg = "Unpaired tool calls"
            raise ValueError(msg)

    @property
    def final_text(self) -> str:
        last = self.messages[-1]
        if not isinstance(last, AssistantMessage) or last.content is None:
            msg = "Invalid final message"
            raise ValueError(msg)

        return last.content

    def to_json(self) -> list[Json]:
        return [message.to_json() for message in self.messages]

    def serialized(self) -> str:
        return encode_json(self.to_json())
