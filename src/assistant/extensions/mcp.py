import asyncio
import hashlib
import json
import re
import tempfile
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from math import isfinite
from typing import TextIO, cast

from mcp import Client, StdioServerParameters
from mcp.client.stdio import stdio_client
from mcp.shared.exceptions import MCPError
from mcp.types import CallToolResult, TextContent
from pydantic import ValidationError

from ..domain import Json, Obj
from ..infrastructure.docker.mcp import MCPRuntime, MCPRuntimeError, MCPUnavailableError, ServerProfile
from ..tools.policy import ToolSpec
from ..tools.validation import normalize_object_schema, validate_json_value, validate_tool_arguments

MCP_PROTOCOL_VERSION = "2025-03-26"
_MAX_PAGES = 8
_MAX_TOOLS = 128
_MAX_RESULT_BYTES = 64 * 1024
_MAX_DESCRIPTION_LENGTH = 2048
_MAX_PUBLIC_NAME_LENGTH = 64
_MAX_OPERATION_SECONDS = 15.0
_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$")
_IMAGE_DIGEST_RE = re.compile(r"^sha256:[0-9a-f]{64}$")


class MCPProtocolError(MCPRuntimeError):
    def __init__(self, code: int) -> None:
        self.code = code
        super().__init__(f"MCP server returned JSON-RPC error {code}.")


class MCPTimeoutError(MCPRuntimeError):
    pass


@dataclass(frozen=True, kw_only=True)
class RemoteTool(ToolSpec):
    server: ServerProfile
    remote_name: str
    schema_fingerprint: str


@dataclass(frozen=True)
class ToolPayload:
    content: list[Json]
    structured_content: Json | None
    is_error: bool


@dataclass(frozen=True)
class _PinnedTools:
    allowed_tools: frozenset[str]
    fingerprints: dict[str, str]


class MCPAdapter:
    def __init__(self, runtime: MCPRuntime) -> None:
        self._runtime = runtime
        self._pinned: dict[tuple[str, str], _PinnedTools] = {}

    async def discover(
        self,
        server: ServerProfile,
        *,
        deadline: float | None = None,
    ) -> list[ToolSpec]:
        async with self._client(server, deadline=deadline) as client:
            remote_tools = await self._list_allowed_tools(client, server)
        fingerprints = {tool.remote_name: tool.schema_fingerprint for tool in remote_tools}
        key = (server.id, server.image)
        pinned = self._pinned.get(key)
        if pinned is not None:
            if pinned.allowed_tools != server.allowed_tools or pinned.fingerprints != fingerprints:
                raise MCPUnavailableError("MCP profile tools or schemas changed after discovery.")
        else:
            self._pinned[key] = _PinnedTools(server.allowed_tools, fingerprints)
        published_tools: list[ToolSpec] = [tool for tool in remote_tools]
        return published_tools

    async def call(
        self,
        remote: RemoteTool,
        args: Obj,
        *,
        deadline: float | None = None,
    ) -> ToolPayload:
        if (
            remote.name != _public_name(remote.server.id, remote.remote_name)
            or remote.effect != "none"
            or not remote.enabled
        ):
            raise MCPUnavailableError("MCP tool metadata changed after discovery.")
        if _fingerprint(_input_schema(remote.parameters)) != remote.schema_fingerprint:
            raise MCPUnavailableError("MCP tool schema changed after discovery.")
        key = (remote.server.id, remote.server.image)
        pinned = self._pinned.get(key)
        if (
            pinned is None
            or pinned.allowed_tools != remote.server.allowed_tools
            or pinned.fingerprints.get(remote.remote_name) != remote.schema_fingerprint
        ):
            raise MCPUnavailableError("MCP tool is not part of a discovered, pinned profile.")

        async with self._client(remote.server, deadline=deadline) as client:
            current = await self._list_allowed_tools(client, remote.server)
            current_fingerprints = {tool.remote_name: tool.schema_fingerprint for tool in current}
            if current_fingerprints != pinned.fingerprints:
                raise MCPUnavailableError("MCP profile tools or schemas changed after discovery.")
            validate_tool_arguments(remote.parameters, args)
            result = await client.session.call_tool(
                remote.remote_name,
                arguments=args,
                allow_input_required=True,
                allow_claimed=True,
            )

        if not isinstance(result, CallToolResult):
            raise MCPUnavailableError("MCP server returned an unsupported interactive or claimed result.")
        content: list[Json] = []
        for item in result.content:
            if not isinstance(item, TextContent):
                raise MCPUnavailableError("MCP server returned unsupported non-text content.")
            content.append({"type": "text", "text": item.text})
        structured_content = None
        if result.structured_content is not None:
            structured_content = _json_value(result.structured_content)
            if not isinstance(structured_content, dict):
                raise MCPUnavailableError("MCP server returned non-object structured content.")
        payload: Obj = {"content": content}
        if structured_content is not None:
            payload["structuredContent"] = structured_content
        validated_payload = _json_value(payload)
        if not isinstance(validated_payload, dict):
            raise MCPUnavailableError("MCP server returned invalid JSON content.")
        encoded = json.dumps(
            validated_payload,
            ensure_ascii=False,
            separators=(",", ":"),
            allow_nan=False,
        ).encode("utf-8")
        if len(encoded) > _MAX_RESULT_BYTES:
            raise MCPUnavailableError("MCP tool result exceeds the size limit.")
        return ToolPayload(content, structured_content, result.is_error)

    async def _list_allowed_tools(
        self,
        client: Client,
        server: ServerProfile,
    ) -> list[RemoteTool]:
        if not _NAME_RE.fullmatch(server.id) or not _IMAGE_DIGEST_RE.fullmatch(server.image):
            raise MCPUnavailableError("MCP profile must use a supported server ID and image digest.")

        found: dict[str, RemoteTool] = {}
        seen_names: set[str] = set()
        tool_count = 0
        cursor: str | None = None
        seen_cursors: set[str] = set()
        for _ in range(_MAX_PAGES):
            page = await client.list_tools(cursor=cursor, cache_mode="bypass")
            for tool in page.tools:
                tool_count += 1
                if tool_count > _MAX_TOOLS:
                    raise MCPUnavailableError("MCP server returned too many tools.")
                name = tool.name
                if not isinstance(name, str) or not _NAME_RE.fullmatch(name):
                    raise MCPUnavailableError("MCP server returned an invalid tool name.")
                if name in seen_names:
                    raise MCPUnavailableError("MCP server returned duplicate tool names.")
                seen_names.add(name)
                if name not in server.allowed_tools:
                    continue
                schema = _input_schema(tool.input_schema)
                fingerprint = _fingerprint(schema)
                description = tool.description if isinstance(tool.description, str) else ""
                public_name = _public_name(server.id, name)
                found[name] = RemoteTool(
                    name=public_name,
                    description=description[:_MAX_DESCRIPTION_LENGTH],
                    parameters=schema,
                    effect="none",
                    server=server,
                    remote_name=name,
                    schema_fingerprint=fingerprint,
                )

            next_cursor = page.next_cursor
            if next_cursor is None:
                break
            if not isinstance(next_cursor, str) or not next_cursor or next_cursor in seen_cursors:
                raise MCPUnavailableError("MCP server returned an invalid pagination cursor.")
            seen_cursors.add(next_cursor)
            cursor = next_cursor
        else:
            if cursor is not None:
                raise MCPUnavailableError("MCP tool discovery exceeded the page limit.")

        if found.keys() != server.allowed_tools:
            missing = sorted(server.allowed_tools - found.keys())
            raise MCPUnavailableError(f"MCP profile tools are unavailable: {', '.join(missing)}.")

        public_names = [tool.name for tool in found.values()]
        if len(public_names) != len(set(public_names)):
            raise MCPUnavailableError("MCP tools map to duplicate public names.")
        return list(found.values())

    @asynccontextmanager
    async def _client(
        self,
        server: ServerProfile,
        *,
        deadline: float | None,
    ) -> AsyncIterator[Client]:
        loop = asyncio.get_running_loop()
        if deadline is not None and not isfinite(deadline):
            raise MCPUnavailableError("MCP operation deadline is invalid.")
        effective_deadline = (
            loop.time() + _MAX_OPERATION_SECONDS
            if deadline is None
            else min(deadline, loop.time() + _MAX_OPERATION_SECONDS)
        )
        remaining = effective_deadline - loop.time()
        if remaining <= 0:
            raise MCPTimeoutError("MCP operation deadline already expired.")

        try:
            async with asyncio.timeout(remaining):
                async with self._runtime.prepare(server, deadline=effective_deadline) as launch:
                    params = StdioServerParameters(
                        command=launch.argv[0],
                        args=list(launch.argv[1:]),
                        env=launch.env,
                    )
                    with tempfile.TemporaryFile(mode="w+", encoding="utf-8") as errlog:
                        async with Client(
                            stdio_client(params, errlog=cast(TextIO, errlog)),
                            raise_exceptions=True,
                        ) as client:
                            if client.protocol_version != MCP_PROTOCOL_VERSION:
                                raise MCPUnavailableError("MCP server negotiated an unsupported protocol revision.")
                            yield client
        except TimeoutError:
            raise MCPTimeoutError("MCP operation exceeded its deadline.") from None
        except MCPError as exc:
            raise MCPProtocolError(exc.code) from exc
        except ValidationError as exc:
            raise MCPUnavailableError("MCP server returned an invalid protocol response.") from exc


def _input_schema(value: object) -> Obj:
    try:
        return normalize_object_schema(value)
    except ValueError as exc:
        raise MCPUnavailableError("MCP tool input schema is unsupported or malformed.") from exc


def _json_value(value: object) -> Json:
    try:
        return validate_json_value(value)
    except ValueError as exc:
        raise MCPUnavailableError("MCP server returned invalid JSON content.") from exc


def _fingerprint(schema: Obj) -> str:
    encoded = json.dumps(schema, sort_keys=True, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


def _public_name(server_id: str, remote_name: str) -> str:
    name = "mcp_" + re.sub(r"[^A-Za-z0-9_]", "_", server_id) + "_" + re.sub(r"[^A-Za-z0-9_]", "_", remote_name)
    if len(name) > _MAX_PUBLIC_NAME_LENGTH:
        raise MCPUnavailableError("MCP public tool name exceeds the size limit.")
    return name
