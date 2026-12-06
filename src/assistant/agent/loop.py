import asyncio
from dataclasses import dataclass, field
from uuid import UUID

from opentelemetry.trace import Tracer, get_current_span

from assistant.agent.ports import ContextProvider, ContextSession, Dispatcher, ModelGateway
from assistant.domain.errors import AssistantError, ProtocolError
from assistant.domain.identity import Scope
from assistant.domain.json import Object
from assistant.domain.messages import Message, ModelResponse, TextMessage, Transcript
from assistant.domain.tasks import TurnResult
from assistant.domain.time import Deadline
from assistant.domain.tools import ToolResult
from assistant.tracing import get_tracer, mark_span_error, safe_span, sanitize_code, set_span_attributes

_LOOP_ERROR_CODES = frozenset(
    {
        "budget_exceeded",
        "context_too_large",
        "deadline_exceeded",
        "gateway_forbidden",
        "gateway_rate_limit",
        "gateway_rejected",
        "gateway_unauthorized",
        "gateway_unavailable",
        "invalid_model_response",
        "invalid_tool_result",
        "token_counter_unavailable",
    }
)


def _tracer() -> Tracer:
    return get_tracer("assistant.agent.loop")


@dataclass(slots=True)
class _LoopState:
    transcript: list[Message]
    seen: set[str] = field(default_factory=set)
    proposal_ids: list[UUID] = field(default_factory=list)
    remaining_tools: int = 12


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
        state = _LoopState([TextMessage("user", text)])

        for step in range(8):
            deadline.require()
            tools = self._dispatcher.schemas(scope, session.extensions) if state.remaining_tools and step < 7 else ()
            with safe_span(
                _tracer(),
                "agent.step",
                attributes={"assistant.agent.step": step + 1, "assistant.tool.available_count": len(tools)},
            ) as step_span:
                try:
                    outcome = await self._run_step(
                        scope,
                        session,
                        state,
                        tools,
                        deadline=deadline,
                    )
                except AssistantError as exc:
                    mark_span_error(
                        step_span,
                        error_code=sanitize_code(exc.failure.code, _LOOP_ERROR_CODES, fallback="agent_error"),
                    )
                    raise
                except asyncio.CancelledError:
                    mark_span_error(step_span, error_code="cancelled")
                    raise

                if outcome is not None:
                    return outcome

        msg = "model_budget_exceeded"
        raise AssistantError(msg, "No final answer within the model budget")

    async def _run_step(
        self,
        scope: Scope,
        session: ContextSession,
        state: _LoopState,
        tools: tuple[Object, ...],
        *,
        deadline: Deadline,
    ) -> TurnResult | None:
        step_span = get_current_span()
        messages = await session.prepare(state.transcript, tools, deadline=deadline)

        response = await self._gateway.complete(
            messages=messages,
            tools=tools,
            model="assistant-chat",
            max_output=self._max_output,
            deadline=deadline.limit(90),
        )

        message = response.message
        _validate_completion(response, tools_enabled=bool(tools), seen=state.seen)
        set_span_attributes(step_span, {"assistant.tool.call_count": len(message.calls)})

        state.transcript.append(message)
        if not message.calls:
            return TurnResult(Transcript(tuple(state.transcript)), tuple(state.proposal_ids))
        if len(message.calls) > state.remaining_tools:
            state.remaining_tools = 0
            state.transcript.extend(
                ToolResult(
                    call.id,
                    "limit",
                    {"code": "tool_budget_exceeded", "message": "The complete call group exceeds the budget"},
                ).to_message()
                for call in message.calls
            )
            return None

        state.remaining_tools -= len(message.calls)
        for call in message.calls:
            deadline.require()
            result = await self._dispatcher.invoke(scope, call, session.extensions, deadline=deadline)
            if result.call_id != call.id:
                msg = "invalid_tool_result"
                raise ProtocolError(msg, "Tool result ID differs from call ID")
            if result.proposal_id is not None:
                state.proposal_ids.append(result.proposal_id)
            state.transcript.append(result.to_message())

        return None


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
