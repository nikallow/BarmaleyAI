"""Production agent executor composition."""

import asyncio
import logging
import os
from collections.abc import Awaitable, Callable
from dataclasses import dataclass

from assistant.application.ports import RunEffect, RunTurn
from assistant.config import RuntimeSettings
from assistant.domain import Obj
from assistant.extensions.mcp import MCPAdapter
from assistant.infrastructure.docker.mcp import (
    DEFAULT_ALLOWED_TOOLS,
    DEFAULT_SERVER_ID,
    DockerMCPRuntime,
    MCPRuntimeError,
    load_mcp_image,
)
from assistant.infrastructure.docker.workspace import load_sandbox_config
from assistant.infrastructure.litellm.gateway import Gateway
from assistant.infrastructure.postgres.store import PostgresStore
from assistant.tools.dispatcher import ToolDispatcher

from .context import ContextBuilder, GatewaySummaryGenerator
from .loop import AgentLoop

_log = logging.getLogger("assistant.executors")
_CHAT_ALIAS = "assistant-chat"


class ExecutorConfigurationError(ValueError):
    """Trusted agent executor configuration is missing or invalid."""


@dataclass(frozen=True)
class ExecutorBundle:
    run_turn: RunTurn
    run_effect: RunEffect | None
    aclose: Callable[[], Awaitable[None]]


@dataclass(frozen=True)
class _ContextBudget:
    max_input_tokens: int
    max_output_tokens: int
    max_summary_tokens: int


def _required(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        msg = f"Set {name}."
        raise ExecutorConfigurationError(msg)
    return value


def _positive_int(name: str, *, default: int | None = None) -> int:
    raw = os.environ.get(name, "")
    if not raw.strip():
        if default is None:
            msg = f"Set {name}."
            raise ExecutorConfigurationError(msg)
        return default
    try:
        value = int(raw)
    except ValueError:
        msg = f"{name} must be a positive integer."
        raise ExecutorConfigurationError(msg) from None
    if value <= 0:
        msg = f"{name} must be a positive integer."
        raise ExecutorConfigurationError(msg)
    return value


def _context_budget() -> _ContextBudget:
    context_window = _positive_int("ASSISTANT_CONTEXT_WINDOW")
    max_output = _positive_int("ASSISTANT_MAX_OUTPUT_TOKENS", default=1200)
    reserve = _positive_int("ASSISTANT_CONTEXT_RESERVE", default=1024)
    summary_tokens = _positive_int("ASSISTANT_SUMMARY_MAX_TOKENS", default=1000)
    max_input = context_window - max_output - reserve
    if max_input <= summary_tokens:
        msg = "ASSISTANT_CONTEXT_WINDOW must exceed the output limit, reserve, and summary limit."
        raise ExecutorConfigurationError(msg)
    return _ContextBudget(max_input, max_output, summary_tokens)


async def build_production_executors(
    store: PostgresStore,
    _settings: RuntimeSettings,
    workspace_id: str,
) -> ExecutorBundle:
    try:
        sandbox_config = load_sandbox_config(workspace_id=workspace_id)
    except ValueError as exc:
        raise ExecutorConfigurationError(str(exc)) from None

    budget = _context_budget()
    dispatcher = ToolDispatcher(sandbox_config.build_runner())
    gateway = Gateway(_required("LITELLM_BASE_URL"), _required("LITELLM_API_KEY"))
    try:
        return await _assemble_executor_bundle(store, dispatcher, gateway, budget)
    except BaseException:
        await gateway.aclose()
        raise


async def _assemble_executor_bundle(
    store: PostgresStore,
    dispatcher: ToolDispatcher,
    gateway: Gateway,
    budget: _ContextBudget,
) -> ExecutorBundle:
    runtime = DockerMCPRuntime()
    adapter = MCPAdapter(runtime)
    deadline = asyncio.get_running_loop().time() + 15
    try:
        mcp_image = load_mcp_image()
    except ValueError as exc:
        raise ExecutorConfigurationError(str(exc)) from None
    try:
        profile = await runtime.verify_ready(
            image=mcp_image,
            server_id=DEFAULT_SERVER_ID,
            allowed_tools=DEFAULT_ALLOWED_TOOLS,
            deadline=deadline,
        )
    except MCPRuntimeError as exc:
        if runtime.is_blocked:
            raise
        _log.warning("mcp_startup_unavailable", extra={"reason": str(exc)})
    else:
        await dispatcher.register_mcp_server(adapter, profile, deadline=deadline)

    async def token_counter(
        messages: tuple[Obj, ...],
        tools: tuple[Obj, ...],
        deadline: float,
    ) -> int:
        return await gateway.count_tokens(
            messages=list(messages),
            tools=list(tools),
            model=_CHAT_ALIAS,
            deadline=deadline,
        )

    context = ContextBuilder(
        store,
        GatewaySummaryGenerator(gateway, _CHAT_ALIAS),
        token_counter=token_counter,
        max_input_tokens=budget.max_input_tokens,
        max_summary_tokens=budget.max_summary_tokens,
        max_compactions=2,
    )
    turn = AgentLoop(
        gateway,
        dispatcher,
        context,
        model_alias=_CHAT_ALIAS,
        max_steps=8,
        max_tool_calls=12,
        max_output=budget.max_output_tokens,
    )
    return ExecutorBundle(turn, None, gateway.aclose)
