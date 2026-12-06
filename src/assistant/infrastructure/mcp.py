import asyncio
import hashlib
import io
import json
import re
import tempfile
from collections.abc import AsyncGenerator, Callable, Generator, Sequence
from contextlib import AsyncExitStack, asynccontextmanager, contextmanager
from dataclasses import dataclass
from typing import TextIO, override

from mcp import Client, StdioServerParameters
from mcp.client.stdio import stdio_client
from mcp.shared.exceptions import MCPError
from mcp.types import CallToolResult, TextContent, Tool
from pydantic import ValidationError

from assistant.domain.errors import UnavailableError
from assistant.domain.identity import Scope
from assistant.domain.json import Json, Object
from assistant.domain.time import Deadline
from assistant.domain.tools import OperationResult
from assistant.extensions.agents import WorkspaceExtensions
from assistant.infrastructure.docker.mcp import MCPLaunchSpec, MCPRuntime, ServerProfile
from assistant.tools.catalog import ToolDefinition
from assistant.tools.ports import WorkspaceBackend
from assistant.tools.validation import (
    MAX_TOOL_ARGUMENT_BYTES,
    normalize_object_schema,
    parse_json_object,
    validate_json_value,
    validate_tool_arguments,
)

MCP_PROTOCOL_VERSION = "2025-03-26"
_MAX_PAGES = 8
_MAX_TOOLS = 128
_MAX_RESULT_BYTES = 64 * 1024
_MAX_DESCRIPTION_LENGTH = 2048
_MAX_PUBLIC_NAME_LENGTH = 64
_MAX_OPERATION_SECONDS = 15.0
_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$")
_IMAGE_DIGEST_RE = re.compile(r"^sha256:[0-9a-f]{64}$")
_MCP_UNAVAILABLE = "mcp_unavailable"


class MCPProtocolError(UnavailableError):
    def __init__(self, code: int) -> None:
        self.code = code
        super().__init__("mcp_protocol_error", f"MCP server returned JSON-RPC error {code}.")


class MCPTimeoutError(UnavailableError):
    def __init__(self, message: str) -> None:
        super().__init__("mcp_timeout", message)


@dataclass(frozen=True, slots=True)
class RemoteTool:
    definition: ToolDefinition
    server: ServerProfile
    remote_name: str
    schema_fingerprint: str


@dataclass(frozen=True, slots=True)
class ToolPayload:
    content: list[Json]
    structured_content: Object | None
    is_error: bool


@dataclass(frozen=True, slots=True)
class _PinnedTools:
    allowed_tools: frozenset[str]
    fingerprints: dict[str, str]


class MCPAdapter:
    def __init__(self, runtime: MCPRuntime) -> None:
        self._runtime = runtime
        self._pinned: dict[tuple[str, str], _PinnedTools] = {}

    async def discover(self, server: ServerProfile, *, deadline: Deadline) -> tuple[RemoteTool, ...]:
        async with self._client(server, deadline=deadline) as client:
            remote_tools = await _list_allowed_tools(client, server)

        fingerprints = {tool.remote_name: tool.schema_fingerprint for tool in remote_tools}
        key = (server.id, server.image)
        pinned = self._pinned.get(key)
        if pinned is not None:
            if pinned.allowed_tools != server.allowed_tools or pinned.fingerprints != fingerprints:
                msg = "MCP profile tools or schemas changed after discovery."
                raise _unavailable(msg)
        else:
            self._pinned[key] = _PinnedTools(server.allowed_tools, fingerprints)

        return tuple(remote_tools)

    async def call(self, remote: RemoteTool, args: Object, *, deadline: Deadline) -> ToolPayload:
        schema, pinned = self._validated_schema(remote)

        async with self._client(remote.server, deadline=deadline) as client:
            current = await _list_allowed_tools(client, remote.server)
            current_fingerprints = {tool.remote_name: tool.schema_fingerprint for tool in current}
            if current_fingerprints != pinned.fingerprints:
                msg = "MCP profile tools or schemas changed after discovery."
                raise _unavailable(msg)
            validate_tool_arguments(schema, args)
            result = await client.session.call_tool(
                remote.remote_name,
                arguments=args,
                allow_input_required=True,
                allow_claimed=True,
            )

        return _tool_payload(result)

    def _validated_schema(self, remote: RemoteTool) -> tuple[Object, _PinnedTools]:
        schema = remote.definition.argument_schema
        if (
            schema is None
            or remote.definition.name != _public_name(remote.server.id, remote.remote_name)
            or _fingerprint(schema) != remote.schema_fingerprint
        ):
            msg = "MCP tool metadata changed after discovery."
            raise _unavailable(msg)

        key = (remote.server.id, remote.server.image)
        pinned = self._pinned.get(key)
        if (
            pinned is None
            or pinned.allowed_tools != remote.server.allowed_tools
            or pinned.fingerprints.get(remote.remote_name) != remote.schema_fingerprint
        ):
            msg = "MCP tool is not part of a discovered, pinned profile."
            raise _unavailable(msg)

        return schema, pinned

    @asynccontextmanager
    async def _client(self, server: ServerProfile, *, deadline: Deadline) -> AsyncGenerator[Client]:
        effective = deadline.limit(_MAX_OPERATION_SECONDS)
        remaining = effective.remaining()
        if remaining <= 0:
            msg = "MCP operation deadline already expired."
            raise MCPTimeoutError(msg)

        try:
            async with AsyncExitStack() as stack:
                await stack.enter_async_context(asyncio.timeout(remaining))
                launch = await stack.enter_async_context(self._runtime.prepare(server, deadline=effective))
                yield await stack.enter_async_context(_connected_client(launch))
        except TimeoutError as exc:
            msg = "MCP operation exceeded its deadline."
            raise MCPTimeoutError(msg) from exc
        except MCPError as exc:
            raise MCPProtocolError(exc.code) from exc
        except ValidationError as exc:
            msg = "MCP server returned an invalid protocol response."
            raise _unavailable(msg, code="mcp_protocol_error") from exc


@asynccontextmanager
async def _connected_client(launch: MCPLaunchSpec) -> AsyncGenerator[Client]:
    params = StdioServerParameters(
        command=launch.argv[0],
        args=list(launch.argv[1:]),
        env=launch.env,
    )
    async with AsyncExitStack() as stack:
        errlog = stack.enter_context(_temporary_errlog())
        client = await stack.enter_async_context(Client(stdio_client(params, errlog=errlog), raise_exceptions=True))
        if client.protocol_version != MCP_PROTOCOL_VERSION:
            msg = "MCP server negotiated an unsupported protocol revision."
            raise _unavailable(msg, code="mcp_protocol_error")
        yield client


@contextmanager
def _temporary_errlog() -> Generator[TextIO]:
    with io.TextIOWrapper(tempfile.TemporaryFile(mode="w+b"), encoding="utf-8") as errlog:
        yield errlog


async def _list_allowed_tools(client: Client, server: ServerProfile) -> list[RemoteTool]:
    _validate_server(server)
    found: dict[str, RemoteTool] = {}
    seen_names: set[str] = set()
    seen_cursors: set[str] = set()
    cursor: str | None = None
    tool_count = 0

    for _ in range(_MAX_PAGES):
        page = await client.list_tools(cursor=cursor, cache_mode="bypass")
        tool_count = _register_tools(page.tools, server, found, seen_names, tool_count)
        cursor = _next_cursor(page.next_cursor, seen_cursors)
        if cursor is None:
            break
    else:
        msg = "MCP tool discovery exceeded the page limit."
        raise _unavailable(msg)

    _validate_allowed_tools(found, server)
    return list(found.values())


def _validate_server(server: ServerProfile) -> None:
    if not _NAME_RE.fullmatch(server.id) or not _IMAGE_DIGEST_RE.fullmatch(server.image):
        msg = "MCP profile must use a supported server ID and image digest."
        raise _unavailable(msg)


def _register_tools(
    tools: list[Tool],
    server: ServerProfile,
    found: dict[str, RemoteTool],
    seen_names: set[str],
    tool_count: int,
) -> int:
    for tool in tools:
        tool_count += 1
        if tool_count > _MAX_TOOLS:
            msg = "MCP server returned too many tools."
            raise _unavailable(msg)

        name = tool.name
        if not isinstance(name, str) or not _NAME_RE.fullmatch(name):
            msg = "MCP server returned an invalid tool name."
            raise _unavailable(msg)
        if name in seen_names:
            msg = "MCP server returned duplicate tool names."
            raise _unavailable(msg)
        seen_names.add(name)
        if name in server.allowed_tools:
            found[name] = _remote_tool(tool, server, name)

    return tool_count


def _remote_tool(tool: Tool, server: ServerProfile, name: str) -> RemoteTool:
    schema = _input_schema(tool.input_schema)
    definition = ToolDefinition(
        name=_public_name(server.id, name),
        description=(tool.description if isinstance(tool.description, str) else "")[:_MAX_DESCRIPTION_LENGTH],
        parameters=(),
        max_argument_bytes=MAX_TOOL_ARGUMENT_BYTES,
        argument_schema=schema,
        argument_validator=_argument_validator(schema),
    )
    return RemoteTool(definition, server, name, _fingerprint(schema))


def _next_cursor(value: str | None, seen: set[str]) -> str | None:
    if value is None:
        return None
    if not value or value in seen:
        msg = "MCP server returned an invalid pagination cursor."
        raise _unavailable(msg)
    seen.add(value)
    return value


def _validate_allowed_tools(found: dict[str, RemoteTool], server: ServerProfile) -> None:
    if found.keys() != server.allowed_tools:
        missing = sorted(server.allowed_tools - found.keys())
        msg = f"MCP profile tools are unavailable: {', '.join(missing)}."
        raise _unavailable(msg)

    names = [tool.definition.name for tool in found.values()]
    if len(names) != len(set(names)):
        msg = "MCP tools map to duplicate public names."
        raise _unavailable(msg)


def _tool_payload(result: object) -> ToolPayload:
    if not isinstance(result, CallToolResult):
        msg = "MCP server returned an unsupported interactive or claimed result."
        raise _unavailable(msg)

    content = _text_content(result.content)
    structured = _structured_content(result.structured_content)
    payload: Object = {"content": content}
    if structured is not None:
        payload["structuredContent"] = structured
    validated_payload = _json_value(payload)
    if not isinstance(validated_payload, dict):
        msg = "MCP server returned invalid JSON content."
        raise _unavailable(msg)

    encoded = json.dumps(validated_payload, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode("utf-8")
    if len(encoded) > _MAX_RESULT_BYTES:
        msg = "MCP tool result exceeds the size limit."
        raise _unavailable(msg)
    return ToolPayload(content, structured, result.is_error)


def _text_content(items: Sequence[object]) -> list[Json]:
    content: list[Json] = []
    for item in items:
        if not isinstance(item, TextContent):
            msg = "MCP server returned unsupported non-text content."
            raise _unavailable(msg)
        content.append({"type": "text", "text": item.text})
    return content


def _structured_content(value: object | None) -> Object | None:
    if value is None:
        return None
    structured = _json_value(value)
    if not isinstance(structured, dict):
        msg = "MCP server returned non-object structured content."
        raise _unavailable(msg)
    return structured


def _unavailable(message: str, *, code: str = _MCP_UNAVAILABLE) -> UnavailableError:
    return UnavailableError(code, message)


class MCPEnabledExtensions(WorkspaceExtensions):
    def __init__(
        self,
        workspace: WorkspaceBackend,
        adapter: MCPAdapter,
        tools: tuple[RemoteTool, ...],
    ) -> None:
        super().__init__(workspace)
        self._adapter = adapter
        self._tools = {tool.definition.name: tool for tool in tools}
        if len(self._tools) != len(tools):
            msg = "MCP server returned duplicate public tool names."
            raise ValueError(msg)

    @override
    def mcp_definitions(self) -> tuple[ToolDefinition, ...]:
        return tuple(tool.definition for tool in self._tools.values())

    @override
    async def invoke_mcp(self, scope: Scope, name: str, args: Object, *, deadline: Deadline) -> OperationResult:
        del scope
        remote = self._tools.get(name)
        if remote is None:
            msg = "MCP tool is not registered."
            raise _unavailable(msg)

        payload = await self._adapter.call(remote, args, deadline=deadline)
        content: Object = {"content": payload.content}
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

        return OperationResult("failed" if payload.is_error else "ok", content)


def _argument_validator(schema: Object) -> Callable[[str], Object]:
    def validate(raw: str) -> Object:
        args = parse_json_object(raw)
        validate_tool_arguments(schema, args)
        return args

    return validate


def _input_schema(value: object) -> Object:
    try:
        return normalize_object_schema(value)
    except ValueError as exc:
        msg = "MCP tool input schema is unsupported or malformed."
        raise _unavailable(msg) from exc


def _json_value(value: object) -> Json:
    try:
        return validate_json_value(value)
    except ValueError as exc:
        msg = "MCP server returned invalid JSON content."
        raise _unavailable(msg) from exc


def _fingerprint(schema: Object) -> str:
    encoded = json.dumps(schema, sort_keys=True, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


def _public_name(server_id: str, remote_name: str) -> str:
    name = "mcp_" + re.sub(r"[^A-Za-z0-9_]", "_", server_id) + "_" + re.sub(r"[^A-Za-z0-9_]", "_", remote_name)
    if len(name) > _MAX_PUBLIC_NAME_LENGTH:
        msg = "MCP public tool name exceeds the size limit."
        raise _unavailable(msg)
    return name
