from dataclasses import dataclass
from typing import Literal

from ..domain import Obj, Scope

type ToolEffect = Literal["none", "read", "write", "shell"]


@dataclass(frozen=True)
class ToolSpec:
    name: str
    description: str
    parameters: Obj
    effect: ToolEffect
    required_grant: str | None = None
    enabled: bool = True


@dataclass(frozen=True)
class PolicyDecision:
    allowed: bool
    code: str | None = None
    message: str | None = None


class ToolPolicy:
    def decide(self, scope: Scope, spec: ToolSpec, args: Obj) -> PolicyDecision:
        if not spec.enabled or spec.effect in {"write", "shell"}:
            return PolicyDecision(False, "tool_disabled", f"{spec.name} is disabled in this milestone")
        if spec.effect == "read" and not scope.workspace:
            return PolicyDecision(False, "workspace_unavailable", "No workspace is assigned to this task")
        if spec.required_grant is not None and spec.required_grant not in scope.grants:
            return PolicyDecision(False, "grant_required", f"Missing required grant: {spec.required_grant}")
        return PolicyDecision(True)
