import logging
from typing import Literal

from ..agent.ports import Dispatcher
from ..domain import (
    Json,
    Obj,
    RunResult,
    RunSpec,
    Scope,
    ToolCall,
    ToolResult,
)
from ..extensions.mcp import MCPAdapter, MCPProtocolError, MCPTimeoutError, RemoteTool
from ..infrastructure.docker.mcp import MCPCleanupError, MCPRuntimeError, MCPUnavailableError, ServerProfile
from .policy import PolicyDecision, ToolPolicy, ToolSpec
from .ports import SandboxRunner
from .validation import parse_json_object

_MAX_TEXT_LENGTH = 4096
_MAX_PATH_LENGTH = 1024
_MAX_TREE_DEPTH = 8
_READ_GRANT = "workspace.read"
_log = logging.getLogger(__name__)


def _parameters(properties: Obj, required: tuple[str, ...]) -> Obj:
    required_values: list[Json] = [name for name in required]
    return {
        "type": "object",
        "properties": properties,
        "required": required_values,
        "additionalProperties": False,
    }


_TOOL_SPECS = {
    "echo": ToolSpec(
        name="echo",
        description="Return the provided text without accessing external resources.",
        parameters=_parameters(
            {"text": {"type": "string", "maxLength": _MAX_TEXT_LENGTH}},
            ("text",),
        ),
        effect="none",
    ),
    "file_tree": ToolSpec(
        name="file_tree",
        description="List a shallow tree inside the assigned workspace.",
        parameters=_parameters(
            {
                "path": {"type": "string"},
                "depth": {"type": "integer", "minimum": 0, "maximum": _MAX_TREE_DEPTH},
            },
            ("path", "depth"),
        ),
        effect="read",
        required_grant=_READ_GRANT,
    ),
    "file_read": ToolSpec(
        name="file_read",
        description="Read a file inside the assigned workspace.",
        parameters=_parameters(
            {
                "path": {"type": "string"},
                "offset": {"type": "integer", "minimum": 0},
                "limit": {"type": "integer", "minimum": 1},
            },
            ("path",),
        ),
        effect="read",
        required_grant=_READ_GRANT,
    ),
    "file_replace": ToolSpec(
        name="file_replace",
        description="Disabled in the read-only first milestone.",
        parameters=_parameters({}, ()),
        effect="write",
        enabled=False,
    ),
    "shell_run": ToolSpec(
        name="shell_run",
        description="Disabled in the read-only first milestone.",
        parameters=_parameters({}, ()),
        effect="shell",
        enabled=False,
    ),
}


class ToolDispatcher(Dispatcher):
    def __init__(self, runner: SandboxRunner, policy: ToolPolicy | None = None) -> None:
        self._runner = runner
        self._policy = policy or ToolPolicy()
        self._mcp_tools: dict[str, tuple[MCPAdapter, RemoteTool]] = {}

    async def register_mcp_server(
        self,
        adapter: MCPAdapter,
        profile: ServerProfile,
        *,
        deadline: float,
    ) -> list[RemoteTool]:
        try:
            discovered = await adapter.discover(profile, deadline=deadline)
        except MCPCleanupError:
            raise
        except MCPRuntimeError as exc:
            _log.warning("MCP discovery failed for profile %s; MCP tools are disabled: %s", profile.id, exc)
            return []
        if not all(isinstance(tool, RemoteTool) for tool in discovered):
            raise MCPUnavailableError("MCP adapter returned an invalid tool specification.")
        remote_tools = [tool for tool in discovered if isinstance(tool, RemoteTool)]
        names = [tool.name for tool in remote_tools]
        if any(name in _TOOL_SPECS or name in self._mcp_tools for name in names):
            raise ValueError("MCP tool name conflicts with an existing tool.")
        if len(names) != len(set(names)):
            raise ValueError("MCP server returned duplicate public tool names.")
        self._mcp_tools.update({tool.name: (adapter, tool) for tool in remote_tools})
        return remote_tools

    def schemas(self, scope: Scope) -> list[Obj]:
        schemas: list[Obj] = []
        specs = [*_TOOL_SPECS.values(), *(tool for _, tool in self._mcp_tools.values())]
        for spec in specs:
            if not self._policy.decide(scope, spec, {}).allowed:
                continue
            function: Obj = {
                "name": spec.name,
                "description": spec.description,
                "parameters": spec.parameters,
            }
            schemas.append({"type": "function", "function": function})
        return schemas

    async def invoke(self, scope: Scope, call: ToolCall, *, deadline: float) -> ToolResult:
        remote = self._mcp_tools.get(call.name)
        if remote is not None:
            adapter, remote_spec = remote
            decision = self._policy.decide(scope, remote_spec, {})
            if not decision.allowed:
                return _decision_result(call.id, decision)
            try:
                args = _parse_arguments(call.arguments)
            except ValueError as exc:
                return _mcp_error(call.id, "invalid_args", str(exc), status="invalid_args")
            decision = self._policy.decide(scope, remote_spec, args)
            if not decision.allowed:
                return _decision_result(call.id, decision)
            try:
                payload = await adapter.call(remote_spec, args, deadline=deadline)
            except ValueError as exc:
                return _mcp_error(call.id, "invalid_args", str(exc), status="invalid_args")
            except MCPTimeoutError as exc:
                return _mcp_error(call.id, "timeout", str(exc), status="limit")
            except MCPProtocolError as exc:
                return _mcp_error(call.id, "mcp_protocol_error", str(exc), status="failed")
            except MCPCleanupError as exc:
                return _mcp_error(call.id, "mcp_cleanup_error", str(exc), status="failed")
            except MCPUnavailableError as exc:
                return _mcp_error(call.id, "mcp_unavailable", str(exc), status="failed")

            content: Obj = {"content": payload.content}
            if payload.structured_content is not None:
                content["structured_content"] = payload.structured_content
            if payload.is_error:
                content = {
                    "code": "mcp_tool_error",
                    "message": "The MCP tool reported an error.",
                    "content": payload.content,
                }
                if payload.structured_content is not None:
                    content["structured_content"] = payload.structured_content
            return ToolResult(
                call_id=call.id,
                status="failed" if payload.is_error else "ok",
                content=content,
            )

        spec = _TOOL_SPECS.get(call.name)
        if spec is None:
            return _tool_error(call.id, "unknown_tool", "The requested tool is not registered.")

        decision = self._policy.decide(scope, spec, {})
        if not decision.allowed:
            return _decision_result(call.id, decision)

        try:
            args = _parse_arguments(call.arguments)
            operation = _operation_for(spec, args)
        except ValueError as exc:
            return _tool_error(call.id, "invalid_args", str(exc), status="invalid_args")

        decision = self._policy.decide(scope, spec, args)
        if not decision.allowed:
            return _decision_result(call.id, decision)

        if spec.name == "echo":
            return ToolResult(call_id=call.id, status="ok", content={"text": args["text"]})

        if operation is None:
            return _tool_error(call.id, "tool_disabled", "The tool has no enabled handler.")

        result = await self._runner.execute(scope, operation, deadline=deadline)
        return _result_from_runner(scope, call.id, result)


def _parse_arguments(raw: str) -> Obj:
    return parse_json_object(raw)


def _operation_for(spec: ToolSpec, args: Obj) -> RunSpec | None:
    if spec.name == "echo":
        _check_keys(args, {"text"}, {"text"})
        text = _string_arg(args, "text")
        if len(text) > _MAX_TEXT_LENGTH:
            raise ValueError("text exceeds the character limit")
        return None

    if spec.name == "file_read":
        _check_keys(args, {"path", "offset", "limit"}, {"path"})
        path = _relative_path(_string_arg(args, "path"))
        offset = _integer_arg(args, "offset", minimum=0, default=0)
        limit = _integer_arg(args, "limit", minimum=1) if "limit" in args else None
        return RunSpec(
            operation="file_read",
            payload={"path": path, "offset": offset, "limit": limit},
        )

    if spec.name == "file_tree":
        _check_keys(args, {"path", "depth"}, {"path", "depth"})
        path = _relative_path(_string_arg(args, "path"), allow_root=True)
        depth = _integer_arg(args, "depth", minimum=0)
        if depth > _MAX_TREE_DEPTH:
            raise ValueError(f"depth must not exceed {_MAX_TREE_DEPTH}")
        return RunSpec(
            operation="file_tree",
            payload={"path": path, "depth": depth},
        )

    return None


def _check_keys(args: Obj, allowed: set[str], required: set[str]) -> None:
    unexpected = args.keys() - allowed
    if unexpected:
        raise ValueError(f"unexpected argument: {sorted(unexpected)[0]}")
    missing = required - args.keys()
    if missing:
        raise ValueError(f"missing required argument: {sorted(missing)[0]}")


def _string_arg(args: Obj, name: str) -> str:
    value = args.get(name)
    if not isinstance(value, str):
        raise ValueError(f"{name} must be a string")
    return value


def _integer_arg(
    args: Obj,
    name: str,
    *,
    minimum: int,
    default: int | None = None,
) -> int:
    value = args.get(name, default)
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"{name} must be an integer")
    if value < minimum:
        raise ValueError(f"{name} must be at least {minimum}")
    return value


def _relative_path(value: str, *, allow_root: bool = False) -> str:
    if not value or len(value) > _MAX_PATH_LENGTH:
        raise ValueError("path must be non-empty and within the length limit")
    if "\x00" in value or "\\" in value or ":" in value or value.startswith("/"):
        raise ValueError("path must be a relative workspace path using '/' separators")
    if value == "." and allow_root:
        return value
    parts = value.split("/")
    if any(part in {"", ".", ".."} for part in parts):
        raise ValueError("path must not contain empty, '.' or '..' segments")
    return value


def _decision_result(call_id: str, decision: PolicyDecision) -> ToolResult:
    return _tool_error(
        call_id,
        decision.code or "denied",
        decision.message or "The tool call is not allowed.",
        status="denied",
    )


def _tool_error(
    call_id: str,
    error_code: str,
    message: str,
    *,
    status: Literal["denied", "invalid_args", "failed"] = "denied",
) -> ToolResult:
    return ToolResult(
        call_id=call_id,
        status=status,
        content={"error_code": error_code, "message": message},
    )


def _mcp_error(
    call_id: str,
    code: str,
    message: str,
    *,
    status: Literal["invalid_args", "failed", "limit"] = "failed",
) -> ToolResult:
    return ToolResult(call_id=call_id, status=status, content={"code": code, "message": message})


def _result_from_runner(scope: Scope, call_id: str, result: RunResult) -> ToolResult:
    if result.target_os != scope.target_os:
        return _tool_error(call_id, "runner_target_mismatch", "Runner returned a different target OS.", status="failed")

    content: Obj = {
        "stdout": result.stdout,
        "stderr": result.stderr,
        "truncated": result.truncated,
    }

    if result.outcome == "exited":
        if result.exit_code is None:
            return _tool_error(call_id, "runner_protocol_error", "Runner omitted the exit code.", status="failed")
        content["exit_code"] = result.exit_code
        status: Literal["ok", "failed", "limit"] = "ok" if result.exit_code == 0 else "failed"
        return ToolResult(call_id=call_id, status=status, content=content, truncated=result.truncated)

    if result.outcome in {"timeout", "limit"}:
        return ToolResult(
            call_id=call_id,
            status="limit",
            content={
                "error_code": result.outcome,
                "message": f"Runner ended with outcome: {result.outcome}",
            },
            truncated=result.truncated,
        )

    error_code = "runner_unavailable" if result.outcome == "unavailable" else "runner_error"
    return _tool_error(call_id, error_code, f"Runner ended with outcome: {result.outcome}", status="failed")
