import asyncio
import json
import logging
import os
import re
from collections.abc import AsyncIterator, Mapping
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from dataclasses import dataclass
from math import isfinite
from typing import Protocol
from uuid import uuid4

from .sandbox import (
    CLEANUP_BUDGET_SECONDS,
    CPU_LIMIT,
    MEMORY_LIMIT,
    OPERATION_TIMEOUT_SECONDS,
    PIDS_LIMIT,
    PROXY_ENV_VARS,
    SANDBOX_LABEL,
    SHM_SIZE_LIMIT,
    TMPFS_SPEC,
    cleanup_docker_container,
    run_bounded_docker_command,
    sanitized_docker_env,
    validate_local_docker_env,
)

_log = logging.getLogger(__name__)

DEFAULT_MCP_IMAGE = "mcp/everything:latest"
DEFAULT_SERVER_ID = "everything"
DEFAULT_ALLOWED_TOOLS = frozenset({"echo"})
MCP_CONTAINER_NAME_PREFIX = "barmaley-mcp-"
MCP_CONTAINER_USER = "1000:1000"

_IMAGE_ID_RE = re.compile(r"^sha256:[0-9a-f]{64}$")
_NUMERIC_USER_RE = re.compile(r"^([0-9]+):([0-9]+)$")


class MCPRuntimeError(RuntimeError):
    pass


class MCPUnavailableError(MCPRuntimeError):
    pass


class MCPCleanupError(MCPRuntimeError):
    pass


@dataclass(frozen=True)
class ServerProfile:
    id: str
    image: str
    allowed_tools: frozenset[str]


@dataclass(frozen=True)
class MCPLaunchSpec:
    argv: tuple[str, ...]
    env: dict[str, str]


class MCPRuntime(Protocol):
    def prepare(self, profile: ServerProfile, *, deadline: float) -> AbstractAsyncContextManager[MCPLaunchSpec]: ...


def _validate_token(raw: str, *, label: str, reject_leading_dash: bool = False) -> str:
    value = raw.strip()
    if (
        not value
        or "\0" in value
        or any(ch.isspace() for ch in value)
        or (reject_leading_dash and value.startswith("-"))
    ):
        raise ValueError(f"{label} must be a non-empty value without whitespace.")
    return value


def load_mcp_image(environ: Mapping[str, str] | None = None) -> str:
    source = os.environ if environ is None else environ
    return _validate_token(
        source.get("ASSISTANT_MCP_IMAGE", DEFAULT_MCP_IMAGE),
        label="ASSISTANT_MCP_IMAGE",
        reject_leading_dash=True,
    )


def _pinned_docker_env(docker_host: str) -> dict[str, str]:
    env = sanitized_docker_env()
    env.pop("DOCKER_CONTEXT", None)
    env["DOCKER_HOST"] = docker_host
    return env


class DockerMCPRuntime:
    """Create isolated single-use Docker containers and bounded cleanup for MCP stdio sessions."""

    def __init__(
        self,
        *,
        docker_bin: str = "docker",
        operation_timeout: float = OPERATION_TIMEOUT_SECONDS,
        cleanup_budget: float = CLEANUP_BUDGET_SECONDS,
        container_user: str = MCP_CONTAINER_USER,
    ) -> None:
        if not docker_bin.strip() or "\0" in docker_bin:
            raise ValueError("Docker binary path must be non-empty.")
        if not isfinite(operation_timeout) or operation_timeout <= 0:
            raise ValueError("operation_timeout must be finite and positive.")
        if not isfinite(cleanup_budget) or cleanup_budget <= 0:
            raise ValueError("cleanup_budget must be finite and positive.")

        match = _NUMERIC_USER_RE.fullmatch(container_user.strip())
        if match is None or int(match.group(1)) == 0 or int(match.group(2)) == 0:
            raise ValueError("container_user must be a non-root numeric 'uid:gid' pair.")

        self._docker_bin = docker_bin
        self._operation_timeout = operation_timeout
        self._cleanup_budget = cleanup_budget
        self._container_user = container_user.strip()
        self._approved_profile: ServerProfile | None = None
        self._docker_host: str | None = None
        self._blocked = False
        self._blocked_reason: str | None = None

    @property
    def is_blocked(self) -> bool:
        return self._blocked

    @property
    def blocked_reason(self) -> str | None:
        return self._blocked_reason

    @property
    def approved_profile(self) -> ServerProfile | None:
        return self._approved_profile

    async def verify_ready(
        self,
        image: str = DEFAULT_MCP_IMAGE,
        *,
        server_id: str = DEFAULT_SERVER_ID,
        allowed_tools: frozenset[str] = DEFAULT_ALLOWED_TOOLS,
        deadline: float | None = None,
    ) -> ServerProfile:
        """Pin local Unix Docker endpoint, validate local image without volumes, and reject leftover containers."""
        if self._blocked:
            raise MCPUnavailableError(self._blocked_reason or "MCP runtime is blocked pending operator cleanup.")

        try:
            clean_id = _validate_token(server_id, label="MCP server_id")
            image_ref = _validate_token(image, label="MCP image", reject_leading_dash=True)
        except ValueError as exc:
            raise MCPUnavailableError(str(exc)) from None

        if deadline is not None and not isfinite(deadline):
            raise ValueError("deadline must be finite.")

        loop = asyncio.get_running_loop()
        effective_deadline = (
            loop.time() + self._operation_timeout
            if deadline is None
            else min(deadline, loop.time() + self._operation_timeout)
        )
        if loop.time() >= effective_deadline:
            raise MCPUnavailableError("MCP readiness check deadline already expired.")

        env_ok, env_err, _ = validate_local_docker_env()
        if not env_ok:
            raise MCPUnavailableError(env_err or "Docker client environment is invalid.")

        docker_env = sanitized_docker_env()
        docker_host = docker_env.get("DOCKER_HOST", "").strip()
        if not docker_host:
            ctx_rc, ctx_out, ctx_err, ctx_to = await run_bounded_docker_command(
                [self._docker_bin, "context", "inspect", "--format", "{{.Endpoints.docker.Host}}"],
                deadline=effective_deadline,
                env=docker_env,
            )
            docker_host = ctx_out.strip()
            if (
                ctx_to
                or ctx_rc != 0
                or not docker_host.startswith("unix://")
                or "\0" in docker_host
                or any(ch.isspace() for ch in docker_host)
            ):
                raise MCPUnavailableError(
                    ctx_err.strip() or f"Only local unix:// Docker daemon is permitted (got {docker_host!r})."
                )

        pinned_env = _pinned_docker_env(docker_host)
        img_rc, img_out, img_err, img_to = await run_bounded_docker_command(
            [
                self._docker_bin,
                f"--host={docker_host}",
                "image",
                "inspect",
                "--format",
                "{{.Id}}\n{{json .Config}}",
                image_ref,
            ],
            deadline=effective_deadline,
            env=pinned_env,
        )
        if img_to or img_rc != 0:
            raise MCPUnavailableError(
                img_err.strip() or f"Local MCP image {image_ref!r} is missing or daemon is unavailable."
            )

        lines = img_out.splitlines()
        image_id = lines[0].strip() if lines else ""
        if _IMAGE_ID_RE.fullmatch(image_id) is None or len(lines) < 2:
            raise MCPUnavailableError(f"Malformed Docker image metadata for {image_ref!r}.")
        try:
            image_config = json.loads("\n".join(lines[1:]))
        except ValueError:
            raise MCPUnavailableError(f"Malformed Docker image config for {image_ref!r}.") from None
        if not isinstance(image_config, dict):
            raise MCPUnavailableError(f"Malformed Docker image config for {image_ref!r}.")
        if image_config.get("Volumes"):
            raise MCPUnavailableError(f"MCP image {image_ref!r} declares Docker volumes and cannot run mount-free.")

        ps_rc, ps_out, ps_err, ps_to = await run_bounded_docker_command(
            [
                self._docker_bin,
                f"--host={docker_host}",
                "ps",
                "--all",
                "--filter",
                f"label={SANDBOX_LABEL}",
                "--format",
                "{{.Names}}",
            ],
            deadline=effective_deadline,
            env=pinned_env,
        )
        if ps_to or ps_rc != 0:
            raise MCPUnavailableError(ps_err.strip() or "Failed to inspect existing MCP containers.")

        leftovers = [name.strip() for name in ps_out.splitlines() if name.strip().startswith(MCP_CONTAINER_NAME_PREFIX)]
        if leftovers:
            reason = f"Refusing to start with leftover MCP containers: {', '.join(leftovers)}"
            self._blocked = True
            self._blocked_reason = reason
            _log.error("mcp_leftover_containers", extra={"reason": reason})
            raise MCPUnavailableError(reason)

        profile = ServerProfile(id=clean_id, image=image_id, allowed_tools=allowed_tools)
        self._approved_profile = profile
        self._docker_host = docker_host
        return profile

    @asynccontextmanager
    async def prepare(self, profile: ServerProfile, *, deadline: float) -> AsyncIterator[MCPLaunchSpec]:
        if self._blocked:
            raise MCPUnavailableError(self._blocked_reason or "MCP runtime is blocked pending operator cleanup.")
        if self._approved_profile is None or self._docker_host is None:
            raise MCPUnavailableError("MCP runtime is not initialized; call verify_ready() first.")
        if profile.id != self._approved_profile.id or profile.image != self._approved_profile.image:
            raise MCPUnavailableError("ServerProfile does not match the startup-approved MCP image and server ID.")

        if not isfinite(deadline):
            raise ValueError("deadline must be finite.")

        loop = asyncio.get_running_loop()
        if loop.time() >= deadline:
            raise TimeoutError("MCP operation deadline already expired.")

        effective_deadline = min(deadline, loop.time() + self._operation_timeout)
        docker_host = self._docker_host
        pinned_env = _pinned_docker_env(docker_host)
        container_name = f"{MCP_CONTAINER_NAME_PREFIX}{uuid4().hex}"
        create_cmd = self._build_create_argv(docker_host, container_name, self._approved_profile.image)

        needs_cleanup = True
        create_interrupted = True
        body_exc: BaseException | None = None
        try:
            create_rc, _, create_err, create_timed_out = await run_bounded_docker_command(
                create_cmd, deadline=effective_deadline, env=pinned_env
            )
            if create_timed_out:
                raise TimeoutError("Timed out creating MCP container.")
            if create_rc is None:
                needs_cleanup = False
                raise MCPUnavailableError(create_err or f"Docker CLI not found: {self._docker_bin}")
            if create_rc != 0:
                create_interrupted = not (
                    create_rc > 0 and create_err.lstrip().startswith("Error response from daemon:")
                )
                raise MCPUnavailableError(create_err.strip() or f"docker create failed with exit code {create_rc}.")

            create_interrupted = False
            if loop.time() >= effective_deadline:
                raise TimeoutError("MCP operation deadline already expired.")

            launch_spec = MCPLaunchSpec(
                argv=(
                    self._docker_bin,
                    f"--host={docker_host}",
                    "start",
                    "--attach",
                    "--interactive",
                    container_name,
                ),
                env=dict(pinned_env),
            )
            async with asyncio.timeout_at(effective_deadline):
                yield launch_spec
        except BaseException as exc:
            body_exc = exc
            raise
        finally:
            if needs_cleanup:
                await self._cleanup_after_session(
                    container_name, pinned_env, body_exc, interrupted_create=create_interrupted
                )

    def _build_create_argv(self, docker_host: str, container_name: str, image_id: str) -> list[str]:
        proxy_args = [item for var in PROXY_ENV_VARS for item in ("-e", f"{var}=")]
        return [
            self._docker_bin,
            f"--host={docker_host}",
            "create",
            "--interactive",
            "--init",
            f"--name={container_name}",
            "--network=none",
            "--read-only",
            "--cap-drop=ALL",
            "--security-opt=no-new-privileges:true",
            f"--user={self._container_user}",
            f"--cpus={CPU_LIMIT}",
            f"--memory={MEMORY_LIMIT}",
            f"--memory-swap={MEMORY_LIMIT}",
            f"--pids-limit={PIDS_LIMIT}",
            f"--tmpfs={TMPFS_SPEC}",
            f"--shm-size={SHM_SIZE_LIMIT}",
            "--log-driver=none",
            "--pull=never",
            "--no-healthcheck",
            f"--label={SANDBOX_LABEL}",
            "-e",
            "HOME=/tmp",
            "-e",
            "TMPDIR=/tmp",
            *proxy_args,
            image_id,
        ]

    async def _cleanup_after_session(
        self,
        container_name: str,
        docker_env: Mapping[str, str],
        body_exc: BaseException | None,
        *,
        interrupted_create: bool,
    ) -> None:
        cleanup_task = asyncio.create_task(
            cleanup_docker_container(
                self._docker_bin,
                container_name,
                budget=self._cleanup_budget,
                env=docker_env,
                interrupted_create=interrupted_create,
            )
        )
        cancelled_during_cleanup = False
        while not cleanup_task.done():
            try:
                await asyncio.shield(cleanup_task)
            except asyncio.CancelledError:
                cancelled_during_cleanup = True

        cleanup_result = cleanup_task.result()
        if not cleanup_result.confirmed:
            reason = f"Cleanup unconfirmed for MCP container {container_name}: {cleanup_result.reason}"
            self._blocked = True
            self._blocked_reason = reason
            _log.error("mcp_cleanup_unconfirmed", extra={"reason": reason})
            if isinstance(body_exc, asyncio.CancelledError):
                return
            if cancelled_during_cleanup:
                raise asyncio.CancelledError
            raise MCPCleanupError(reason) from body_exc

        if cancelled_during_cleanup and not isinstance(body_exc, asyncio.CancelledError):
            raise asyncio.CancelledError
