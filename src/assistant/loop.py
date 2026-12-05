"""Agent turn executor for the Worker boundary."""

import asyncio
import json

from .context import ContextError, ContextSummaryError, ContextTooLarge, ContextUpdateConflict
from .gateway import GatewayBadRequest, GatewayBadResponse, GatewayBudget, GatewayUnavailable
from .ports import ChatGateway, ContextProvider, Dispatcher
from .types import AssistantTurn, Obj, Scope, ToolCall, ToolResult, TurnError, TurnOutput


class AgentLoop:
    def __init__(
        self,
        gateway: ChatGateway,
        dispatcher: Dispatcher,
        context: ContextProvider,
        *,
        model_alias: str = "assistant-chat",
        max_steps: int = 6,
        max_output: int = 1200,
    ) -> None:
        if not model_alias.strip():
            raise ValueError("model_alias must not be empty")
        if max_steps <= 0:
            raise ValueError("max_steps must be positive")
        if max_output <= 0:
            raise ValueError("max_output must be positive")

        self._gateway = gateway
        self._dispatcher = dispatcher
        self._context = context
        self._model_alias = model_alias
        self._max_steps = max_steps
        self._max_output = max_output

    async def __call__(self, scope: Scope, text: str, *, deadline: float) -> TurnOutput:
        remaining = deadline - asyncio.get_running_loop().time()
        if remaining <= 0:
            raise TurnError("deadline_exceeded")

        try:
            async with asyncio.timeout(remaining):
                return await self._run_turn(scope, text, deadline)
        except TimeoutError as exc:
            raise TurnError("deadline_exceeded") from exc
        except GatewayBudget as exc:
            raise TurnError("gateway_budget") from exc
        except GatewayBadRequest as exc:
            raise TurnError("gateway_bad_request") from exc
        except GatewayBadResponse as exc:
            raise TurnError("gateway_bad_response") from exc
        except GatewayUnavailable as exc:
            raise TurnError("gateway_unavailable") from exc
        except ContextTooLarge as exc:
            raise TurnError("context_too_large") from exc
        except ContextUpdateConflict as exc:
            raise TurnError("context_conflict") from exc
        except ContextSummaryError as exc:
            raise TurnError("context_summary_failed") from exc
        except ContextError as exc:
            raise TurnError("context_failed") from exc

    async def _run_turn(self, scope: Scope, text: str, deadline: float) -> TurnOutput:
        prompt_messages = list(await self._context.prepare(scope, text, deadline=deadline))
        if not prompt_messages or prompt_messages[-1] != {"role": "user", "content": text}:
            raise TurnError("invalid_context")

        turn_messages: list[Obj] = [{"role": "user", "content": text}]
        for _ in range(self._max_steps):
            turn = await self._gateway.complete(
                messages=prompt_messages,
                tools=self._dispatcher.schemas(scope),
                model=self._model_alias,
                max_output=self._max_output,
            )
            if turn.finish_reason in {"length", "content_filter"}:
                raise TurnError(f"model_{turn.finish_reason}")

            if turn.calls and not _valid_call_group(turn.calls):
                raise TurnError("invalid_tool_call_group")

            assistant_message = _assistant_message(turn)
            prompt_messages.append(assistant_message)
            turn_messages.append(assistant_message)

            if not turn.calls:
                if turn.text is None:
                    raise TurnError("empty_model_response")
                return TurnOutput(tuple(turn_messages))

            for call in turn.calls:
                result = await self._dispatcher.invoke(scope, call, deadline=deadline)
                if result.call_id != call.id:
                    raise TurnError("dispatcher_call_id_mismatch")
                tool_message = _tool_result_message(result)
                prompt_messages.append(tool_message)
                turn_messages.append(tool_message)

        raise TurnError("step_limit")


def _assistant_message(turn: AssistantTurn) -> Obj:
    message: Obj = {"role": "assistant", "content": turn.text}
    if turn.calls:
        calls: list[Obj] = []
        for call in turn.calls:
            calls.append(
                {
                    "id": call.id,
                    "type": "function",
                    "function": {"name": call.name, "arguments": call.arguments},
                }
            )
        message["tool_calls"] = calls
    return message


def _tool_result_message(result: ToolResult) -> Obj:
    content = json.dumps(
        {
            "status": result.status,
            "content": result.content,
            "truncated": result.truncated,
        },
        ensure_ascii=False,
        separators=(",", ":"),
        allow_nan=False,
    )
    return {"role": "tool", "tool_call_id": result.call_id, "content": content}


def _valid_call_group(calls: tuple[ToolCall, ...]) -> bool:
    ids = [call.id for call in calls]
    return all(ids) and len(ids) == len(set(ids))
