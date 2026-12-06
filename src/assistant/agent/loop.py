from uuid import UUID

from assistant.agent.ports import ContextProvider, Dispatcher, ModelGateway
from assistant.domain.errors import AssistantError, ProtocolError
from assistant.domain.identity import Scope
from assistant.domain.messages import Message, ModelResponse, TextMessage, Transcript
from assistant.domain.tasks import TurnResult
from assistant.domain.time import Deadline
from assistant.domain.tools import ToolResult


class AgentLoop:
    def __init__(
        self, gateway: ModelGateway, context: ContextProvider, dispatcher: Dispatcher, *, max_output: int
    ) -> None:
        if max_output <= 0:
            msg = "Output limit must be positive"
            raise ValueError(msg)

        self._gateway = gateway
        self._context = context
        self._dispatcher = dispatcher
        self._max_output = max_output

    async def run(self, scope: Scope, text: str, *, deadline: Deadline) -> TurnResult:
        session = await self._context.begin(scope, text, deadline=deadline)
        transcript: list[Message] = [TextMessage("user", text)]
        seen: set[str] = set()
        proposal_ids: list[UUID] = []
        remaining_tools = 12

        for step in range(8):
            deadline.require()
            tools = self._dispatcher.schemas(scope, session.extensions) if remaining_tools and step < 7 else ()
            messages = await session.prepare(transcript, tools, deadline=deadline)

            response = await self._gateway.complete(
                messages=messages,
                tools=tools,
                model="assistant-chat",
                max_output=self._max_output,
                deadline=deadline.limit(90),
            )

            message = response.message
            _validate_completion(response, tools_enabled=bool(tools), seen=seen)

            transcript.append(message)
            if not message.calls:
                return TurnResult(Transcript(tuple(transcript)), tuple(proposal_ids))
            if len(message.calls) > remaining_tools:
                remaining_tools = 0
                transcript.extend(
                    ToolResult(
                        call.id,
                        "limit",
                        {"code": "tool_budget_exceeded", "message": "The complete call group exceeds the budget"},
                    ).to_message()
                    for call in message.calls
                )
                continue

            remaining_tools -= len(message.calls)
            for call in message.calls:
                deadline.require()
                result = await self._dispatcher.invoke(scope, call, session.extensions, deadline=deadline)
                if result.call_id != call.id:
                    msg = "invalid_tool_result"
                    raise ProtocolError(msg, "Tool result ID differs from call ID")
                if result.proposal_id is not None:
                    proposal_ids.append(result.proposal_id)
                transcript.append(result.to_message())

        msg = "model_budget_exceeded"
        raise AssistantError(msg, "No final answer within the model budget")


def _validate_completion(response: ModelResponse, *, tools_enabled: bool, seen: set[str]) -> None:
    message = response.message
    if response.finish_reason not in {"stop", "tool_calls"}:
        raise ProtocolError(code="invalid_model_response", message="Unexpected model finish reason")
    if not message.calls:
        if response.finish_reason != "stop" or message.content is None or not message.content.strip():
            raise ProtocolError(code="invalid_model_response", message="Expected a nonempty final answer")
        return
    if not tools_enabled or response.finish_reason != "tool_calls":
        raise ProtocolError(code="invalid_model_response", message="Tool calls are not permitted in this response")

    ids = {call.id for call in message.calls}
    if len(ids) != len(message.calls) or "" in ids or not ids.isdisjoint(seen):
        raise ProtocolError(code="invalid_model_response", message="Duplicate or empty tool call IDs")

    seen.update(ids)
