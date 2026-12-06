from collections.abc import Mapping
from dataclasses import dataclass
from math import isfinite
from types import MappingProxyType

from .domain import Actor, EffectAuthorization, TargetOS


class AuthorizationError(ValueError):
    """Current authorization could not be established for the requested scope."""


@dataclass(frozen=True)
class WorkspaceBinding:
    target_os: TargetOS
    workspace_version: str
    allowed_grants: frozenset[str]


@dataclass(frozen=True)
class RuntimeSettings:
    owner: Actor
    workspaces: Mapping[str, WorkspaceBinding]
    policy_version: str
    task_timeout: float = 120.0
    poll_interval: float = 0.5
    guard_timeout: float = 3.0
    shutdown_grace: float = 10.0

    def __post_init__(self) -> None:
        if not self.owner.owner_id.strip() or "\0" in self.owner.owner_id or not self.policy_version.strip():
            raise ValueError("A trusted owner and policy version are required")

        workspaces = dict(self.workspaces)
        for workspace_id, binding in workspaces.items():
            if not workspace_id.strip() or "\0" in workspace_id:
                raise ValueError("Workspace IDs must be nonempty text")

            if binding.target_os not in ("linux", "windows") or not binding.workspace_version.strip():
                raise ValueError("A workspace requires a supported target OS and a version")

            if any(not grant.strip() or "\0" in grant for grant in binding.allowed_grants):
                raise ValueError("Allowed grants must be nonempty text")

        for seconds in (self.task_timeout, self.poll_interval, self.guard_timeout, self.shutdown_grace):
            if not isfinite(seconds) or seconds <= 0:
                raise ValueError("Runtime timeouts and intervals must be finite and positive")

        object.__setattr__(self, "workspaces", MappingProxyType(workspaces))

    def require_owner(self, actor: Actor) -> None:
        if actor != self.owner:
            raise AuthorizationError("Actor is not authorized")

    def authorize(self, actor: Actor, workspace_id: str, target_os: TargetOS) -> EffectAuthorization:
        self.require_owner(actor)
        binding = self.workspaces.get(workspace_id)
        if binding is None or binding.target_os != target_os:
            raise AuthorizationError("Workspace binding is not authorized")

        return EffectAuthorization(self.policy_version, binding.workspace_version, binding.allowed_grants)
