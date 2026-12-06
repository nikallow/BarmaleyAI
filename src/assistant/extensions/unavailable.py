from typing import override

from assistant.domain.errors import UnavailableError
from assistant.domain.extensions import ExtensionState
from assistant.domain.identity import Scope
from assistant.domain.json import Object
from assistant.domain.time import Deadline
from assistant.domain.tools import OperationResult
from assistant.tools.catalog import ToolDefinition
from assistant.tools.ports import Extensions


class UnavailableExtensions(Extensions):
    @property
    @override
    def skills_available(self) -> bool:
        return False

    @override
    def mcp_definitions(self) -> tuple[ToolDefinition, ...]:
        return ()

    @staticmethod
    async def begin(scope: Scope, *, deadline: Deadline) -> ExtensionState:
        del scope, deadline
        return ExtensionState()

    @override
    async def ensure_instructions(
        self, scope: Scope, path: str, state: ExtensionState, *, is_directory: bool, deadline: Deadline
    ) -> bool:
        del scope, path, state, is_directory, deadline
        return False

    @override
    async def load_skill(self, scope: Scope, name: str, state: ExtensionState, *, deadline: Deadline) -> Object:
        msg = "skills_unavailable"
        raise UnavailableError(msg, "Skills are not integrated")

    @override
    async def invoke_mcp(self, scope: Scope, name: str, args: Object, *, deadline: Deadline) -> OperationResult:
        msg = "mcp_unavailable"
        raise UnavailableError(msg, "MCP is not integrated")
