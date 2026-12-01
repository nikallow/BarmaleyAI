from typing import Protocol

from .types import RunResult, RunSpec, Scope, TurnOutput


class RunTurn(Protocol):
    async def __call__(self, scope: Scope, text: str, *, deadline: float) -> TurnOutput: ...


class SandboxRunner(Protocol):
    async def execute(self, scope: Scope, request: RunSpec, *, deadline: float) -> RunResult: ...
