import asyncio
import hashlib
from contextlib import AbstractAsyncContextManager
from typing import override
from uuid import uuid4

import pytest

from assistant.domain.extensions import ExtensionState
from assistant.domain.identity import Authorization, Scope
from assistant.domain.time import Deadline
from assistant.domain.tools import OperationResult, WorkspaceRequest
from assistant.extensions.agents import WorkspaceExtensions
from assistant.infrastructure.docker.mcp import MCPLaunchSpec, MCPRuntime, ServerProfile
from assistant.infrastructure.mcp import MCPAdapter, MCPEnabledExtensions
from assistant.tools.ports import EffectObserver, WorkspaceBackend


class _Workspace(WorkspaceBackend):
    def __init__(self) -> None:
        self.files = {"AGENTS.md": "Runtime workspace guidance"}

    @property
    @override
    def available(self) -> bool:
        return True

    @override
    async def execute(
        self,
        scope: Scope,
        request: WorkspaceRequest,
        *,
        deadline: Deadline,
        observe: EffectObserver | None = None,
    ) -> OperationResult:
        del scope, deadline, observe
        path = request.arguments["path"]
        if request.operation == "file_read" and isinstance(path, str) and path in self.files:
            text = self.files[path]
            return OperationResult(
                "ok",
                {
                    "path": path,
                    "content": text,
                    "version": "sha256:" + hashlib.sha256(text.encode()).hexdigest(),
                    "truncated": False,
                },
                cleanup="confirmed",
            )
        return OperationResult("failed", {"code": "not_found"}, cleanup="confirmed")


class _UnusedRuntime(MCPRuntime):
    def __init__(self) -> None:
        self.used = False

    @override
    def prepare(self, profile: ServerProfile, *, deadline: Deadline) -> AbstractAsyncContextManager[MCPLaunchSpec]:
        del profile, deadline
        self.used = True
        message = "MCP runtime should not be used by this test"
        raise AssertionError(message)


@pytest.mark.parametrize("mcp_enabled", [False, True])
def test_workspace_guidance_survives_mcp_enabled_and_fallback_providers(mcp_enabled: bool) -> None:
    workspace = _Workspace()
    runtime = _UnusedRuntime()
    provider = (
        MCPEnabledExtensions(workspace, MCPAdapter(runtime), ()) if mcp_enabled else WorkspaceExtensions(workspace)
    )
    scope = Scope("owner", uuid4(), 1, Authorization("workspace", frozenset(), "1", "1"))

    state: ExtensionState = asyncio.run(provider.begin(scope, deadline=Deadline.after(5)))

    assert provider.skills_available
    assert not runtime.used
    assert state.instructions["AGENTS.md"].text == "Runtime workspace guidance"
    if mcp_enabled:
        assert isinstance(provider, MCPEnabledExtensions)
    else:
        assert type(provider) is WorkspaceExtensions
