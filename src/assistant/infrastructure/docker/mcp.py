import asyncio
import logging
import os
import re
from collections.abc import AsyncGenerator, Mapping
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from dataclasses import dataclass
from typing import Protocol
from uuid import uuid4

from opentelemetry.trace import Span, Tracer

from assistant.domain.errors import AssistantError, FatalExecutionError, UnavailableError
from assistant.domain.time import Deadline
from assistant.infrastructure.docker.runtime import (
    DEFAULT_CONTAINER_USER,
    MCP_CONTAINER_PREFIX,
    PROXY_ENV_VARS,
    SANDBOX_LABEL,
    ContainerLimits,
    DockerCommandResult,
    cleanup_docker_container,
    create_cleanup_requirements,
    inspect_local_image,
    pinned_docker_env,
    resolve_local_docker_host,
    run_bounded_docker_command,
)
from assistant.tracing import get_tracer, mark_span_error, safe_span, set_span_attributes

_log = logging.getLogger(__name__)


def _tracer() -> Tracer:
    return get_tracer("assistant.infrastructure.docker.mcp")


DEFAULT_MCP_IMAGE = "mcp/everything:latest"
DEFAULT_SERVER_ID = "everything"
DEFAULT_ALLOWED_TOOLS = frozenset({"echo"})

_NUMERIC_USER_RE = re.compile(r"^([0-9]+):([0-9]+)$")


@dataclass(frozen=True, slots=True)
class ServerProfile:
    id: str
    image: str
    allowed_tools: frozenset[str]


@dataclass(frozen=True, slots=True)
class MCPLaunchSpec:
    argv: tuple[str, ...]
    env: dict[str, str]


class MCPRuntime(Protocol):
    def prepare(self, profile: ServerProfile, *, deadline: Deadline) -> AbstractAsyncContextManager[MCPLaunchSpec]: ...


def _validate_token(raw: str, *, label: str, reject_leading_dash: bool = False) -> str:
    value = raw.strip()
    if (
        not value
        or "\0" in value
        or any(ch.isspace() for ch in value)
        or (reject_leading_dash and value.startswith("-"))
    ):
        msg = f"{label} must be a non-empty value without whitespace."
        raise ValueError(msg)

    return value


def load_mcp_image(environ: Mapping[str, str] | None = None) -> str:
    source = os.environ if environ is None else environ
    return _validate_token(
        source.get("ASSISTANT_MCP_IMAGE", DEFAULT_MCP_IMAGE),
        label="ASSISTANT_MCP_IMAGE",
        reject_leading_dash=True,
    )


class DockerMCPRuntime:
    """Create isolated single-use Docker containers and bounded cleanup for MCP stdio sessions."""

    def __init__(
        self,
        *,
        docker_bin: str = "docker",
        limits: ContainerLimits | None = None,
        container_user: str = DEFAULT_CONTAINER_USER,
    ) -> None:
        if not docker_bin.strip() or "\0" in docker_bin:
            msg = "Docker binary path must be non-empty."
            raise ValueError(msg)

        match = _NUMERIC_USER_RE.fullmatch(container_user.strip())
        if match is None or int(match.group(1)) == 0 or int(match.group(2)) == 0:
            msg = "container_user must be a non-root numeric 'uid:gid' pair."
            raise ValueError(msg)

        self._docker_bin = docker_bin
        self._limits = limits or ContainerLimits()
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
        deadline: Deadline | None = None,
    ) -> ServerProfile:
        if self._blocked:
            msg = "mcp_blocked"
            raise UnavailableError(msg, self._blocked_reason or "MCP runtime is blocked pending cleanup.")

        try:
            clean_id = _validate_token(server_id, label="MCP server_id")
            image_ref = _validate_token(image, label="MCP image", reject_leading_dash=True)
        except ValueError as exc:
            msg = "mcp_unavailable"
            raise UnavailableError(msg, str(exc)) from None

        effective = (
            Deadline.after(self._limits.operation_timeout)
            if deadline is None
            else deadline.limit(self._limits.operation_timeout)
        )
        if effective.remaining() <= 0:
            msg = "mcp_unavailable"
            raise UnavailableError(msg, "MCP readiness check deadline already expired.")

        docker_host = await resolve_local_docker_host(self._docker_bin, deadline=effective)

        image_id = await inspect_local_image(
            self._docker_bin,
            docker_host,
            image_ref,
            deadline=effective,
            reject_volumes=True,
        )

        pinned_env = pinned_docker_env(docker_host)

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
            deadline=effective,
            env=pinned_env,
        )

        if ps_to or ps_rc != 0:
            msg = "mcp_unavailable"
            raise UnavailableError(msg, ps_err.strip() or "Failed to inspect existing MCP containers.")

        leftovers = [name.strip() for name in ps_out.splitlines() if name.strip().startswith(MCP_CONTAINER_PREFIX)]

        if leftovers:
            reason = f"Refusing to start with leftover MCP containers: {', '.join(leftovers)}"
            self._blocked = True
            self._blocked_reason = reason
            _log.error(
                "mcp_leftover_containers",
                extra={"error_code": "mcp_leftover_containers", "leftover_count": len(leftovers)},
            )
            msg = "mcp_leftover_containers"
            raise UnavailableError(msg, reason)

        profile = ServerProfile(id=clean_id, image=image_id, allowed_tools=allowed_tools)
        self._approved_profile = profile
        self._docker_host = docker_host

        return profile

    async def _create_container(
        self, create_cmd: list[str], effective: Deadline, pinned_env: Mapping[str, str]
    ) -> DockerCommandResult:
        with safe_span(_tracer(), "docker.create", attributes={"assistant.docker.profile": "mcp"}) as create_span:
            try:
                create_result = await run_bounded_docker_command(create_cmd, deadline=effective, env=pinned_env)
                self._check_create_result(create_result, effective)
            except TimeoutError:
                set_span_attributes(create_span, {"assistant.docker.created": False})
                mark_span_error(create_span, error_code="timeout")
                raise
            except AssistantError as exc:
                set_span_attributes(create_span, {"assistant.docker.created": False})
                mark_span_error(create_span, error_code=exc.failure.code)
                raise
            except asyncio.CancelledError:
                set_span_attributes(create_span, {"assistant.docker.created": False})
                mark_span_error(create_span, error_code="cancelled")
                raise

            set_span_attributes(create_span, {"assistant.docker.created": True})
            return create_result

    def _require_ready_profile(self, profile: ServerProfile, *, deadline: Deadline) -> tuple[str, ServerProfile]:
        if self._blocked:
            msg = "mcp_blocked"
            raise UnavailableError(msg, self._blocked_reason or "MCP runtime is blocked pending cleanup.")
        if self._approved_profile is None or self._docker_host is None:
            msg = "mcp_unavailable"
            raise UnavailableError(msg, "MCP runtime is not initialized; call verify_ready() first.")
        if profile != self._approved_profile:
            msg = "mcp_unavailable"
            raise UnavailableError(
                msg, "ServerProfile does not match the startup-approved MCP server ID, image, and allowlist."
            )
        if deadline.remaining() <= 0:
            msg = "MCP operation deadline already expired."
            raise TimeoutError(msg)

        return self._docker_host, self._approved_profile

    @staticmethod
    def _record_session_error(session_span: Span, exc: BaseException) -> None:
        if isinstance(exc, TimeoutError):
            mark_span_error(session_span, error_code="timeout")
        elif isinstance(exc, AssistantError):
            mark_span_error(session_span, error_code=exc.failure.code)
        elif isinstance(exc, asyncio.CancelledError):
            set_span_attributes(session_span, {"assistant.docker.cancelled": True})
            mark_span_error(session_span, error_code="cancelled")
        else:
            mark_span_error(session_span, error_code="mcp_session_error")

    @asynccontextmanager
    async def prepare(self, profile: ServerProfile, *, deadline: Deadline) -> AsyncGenerator[MCPLaunchSpec]:
        docker_host, approved_profile = self._require_ready_profile(profile, deadline=deadline)
        effective = deadline.limit(self._limits.operation_timeout)
        pinned_env = pinned_docker_env(docker_host)
        container_name = f"{MCP_CONTAINER_PREFIX}{uuid4().hex}"
        create_cmd = self._build_create_argv(docker_host, container_name, approved_profile.image)
        launch_spec = MCPLaunchSpec(
            argv=(self._docker_bin, f"--host={docker_host}", "start", "--attach", "--interactive", container_name),
            env=dict(pinned_env),
        )

        create_result: DockerCommandResult | None = None
        created = False
        body_exc: BaseException | None = None

        with safe_span(
            _tracer(),
            "mcp.session",
            attributes={"assistant.docker.profile": "mcp", "assistant.mcp.server_id": profile.id},
        ) as session_span:
            try:
                create_result = await self._create_container(create_cmd, effective, pinned_env)
                created = True
                async with asyncio.timeout(effective.remaining()):
                    yield launch_spec
            except BaseException as exc:
                body_exc = exc
                self._record_session_error(session_span, exc)
                raise
            finally:
                needs_cleanup, create_interrupted = create_cleanup_requirements(create_result, created=created)
                if needs_cleanup:
                    await self._cleanup_after_session(
                        docker_host, container_name, pinned_env, body_exc, interrupted_create=create_interrupted
                    )

    def _check_create_result(self, result: DockerCommandResult, effective: Deadline) -> None:
        create_rc, _, create_err, create_timed_out = result

        if create_timed_out:
            msg = "Timed out creating MCP container."
            raise TimeoutError(msg)
        if create_rc is None:
            msg = "mcp_unavailable"
            raise UnavailableError(msg, create_err or f"Docker CLI not found: {self._docker_bin}")
        if create_rc != 0:
            msg = "mcp_unavailable"
            raise UnavailableError(
                msg,
                create_err.strip() or f"docker create failed with exit code {create_rc}.",
            )

        if effective.remaining() <= 0:
            msg = "MCP operation deadline already expired."
            raise TimeoutError(msg)

    def _build_create_argv(self, docker_host: str, container_name: str, image_id: str) -> list[str]:
        limits = self._limits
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
            f"--cpus={limits.cpus:g}",
            f"--memory={limits.memory_mib}m",
            f"--memory-swap={limits.memory_mib}m",
            f"--pids-limit={limits.pids}",
            f"--tmpfs=/tmp:rw,noexec,nosuid,nodev,size={limits.tmp_mib}m",
            f"--shm-size={limits.shm_mib}m",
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
        docker_host: str,
        container_name: str,
        docker_env: Mapping[str, str],
        body_exc: BaseException | None,
        *,
        interrupted_create: bool,
    ) -> None:
        with safe_span(_tracer(), "docker.cleanup", attributes={"assistant.docker.profile": "mcp"}) as span:
            cleanup_task = asyncio.create_task(
                cleanup_docker_container(
                    self._docker_bin,
                    container_name,
                    docker_host=docker_host,
                    budget=self._limits.cleanup_timeout,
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
                set_span_attributes(
                    span,
                    {
                        "assistant.cleanup.status": "unconfirmed",
                        "assistant.docker.cancelled": cancelled_during_cleanup,
                        "assistant.docker.blocked": True,
                    },
                )
                mark_span_error(span, error_code="cleanup_unconfirmed")
                _log.error(
                    "mcp_cleanup_unconfirmed",
                    extra={"cleanup": "unconfirmed", "error_code": "cleanup_unconfirmed"},
                )

                if isinstance(body_exc, asyncio.CancelledError):
                    return
                if cancelled_during_cleanup:
                    raise asyncio.CancelledError
                msg = "cleanup_unconfirmed"
                raise FatalExecutionError(msg, reason) from body_exc

            set_span_attributes(
                span,
                {
                    "assistant.cleanup.status": "confirmed",
                    "assistant.docker.cancelled": cancelled_during_cleanup,
                    "assistant.docker.blocked": self._blocked,
                },
            )
            if cancelled_during_cleanup and not isinstance(body_exc, asyncio.CancelledError):
                raise asyncio.CancelledError
