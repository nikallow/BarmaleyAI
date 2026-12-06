import asyncio
import json
import logging
import os
import re
from collections.abc import AsyncGenerator, Mapping
from contextlib import AbstractAsyncContextManager, asynccontextmanager, suppress
from dataclasses import dataclass
from math import isfinite
from pathlib import Path
from typing import Literal, Protocol
from uuid import uuid4

from opentelemetry.trace import Tracer

from assistant.domain.errors import AssistantError, FatalExecutionError, UnavailableError
from assistant.domain.json import Object, object_value, parse_json
from assistant.domain.time import Deadline
from assistant.tracing import get_tracer, mark_span_error, safe_span, set_span_attributes

_log = logging.getLogger(__name__)


def _tracer() -> Tracer:
    return get_tracer("assistant.infrastructure.docker.runtime")


SANDBOX_LABEL = "barmaley.sandbox=true"
WORKSPACE_CONTAINER_PREFIX = "barmaley-sbx-"
MCP_CONTAINER_PREFIX = "barmaley-mcp-"
DEFAULT_CONTAINER_USER = "1000:1000"
REAP_TIMEOUT_SECONDS = 2.0
DOCKER_DIAG_MAX_BYTES = 16 * 1024
PROXY_ENV_VARS = (
    "HTTP_PROXY",
    "HTTPS_PROXY",
    "ALL_PROXY",
    "NO_PROXY",
    "http_proxy",
    "https_proxy",
    "all_proxy",
    "no_proxy",
)
ALLOWED_DOCKER_HOST_ENV = (
    "PATH",
    "HOME",
    "USER",
    "LOGNAME",
    "TMPDIR",
    "XDG_RUNTIME_DIR",
    "DOCKER_HOST",
    "DOCKER_CONTEXT",
    "DOCKER_CONFIG",
    "LANG",
    "LC_ALL",
)

_IMAGE_ID_RE = re.compile(r"^sha256:[0-9a-f]{64}$")
_NUMERIC_USER_RE = re.compile(r"^([0-9]+):([0-9]+)$")
_MOUNTINFO_DEV_RE = re.compile(r"^[0-9]+:[0-9]+$")


def _blocked_error_code(reason: str) -> str:
    lowered = reason.lower()
    if "leftover" in lowered:
        return "docker_leftover_containers"
    if "cleanup" in lowered:
        return "cleanup_unconfirmed"

    return "docker_runtime_blocked"


@dataclass(frozen=True, slots=True)
class ContainerLimits:
    cpus: float = 1.0
    memory_mib: int = 256
    pids: int = 64
    tmp_mib: int = 64
    shm_mib: int = 16
    operation_timeout: float = 15.0
    cleanup_timeout: float = 4.0

    def __post_init__(self) -> None:
        if not isfinite(self.cpus) or self.cpus <= 0:
            msg = "Container CPU limit must be finite and positive"
            raise ValueError(msg)
        if min(self.memory_mib, self.pids, self.tmp_mib, self.shm_mib) <= 0:
            msg = "Container memory, pids, tmp, and shm limits must be positive"
            raise ValueError(msg)
        if not isfinite(self.operation_timeout) or self.operation_timeout <= 0:
            msg = "Container operation timeout must be finite and positive"
            raise ValueError(msg)
        if not isfinite(self.cleanup_timeout) or self.cleanup_timeout <= 0:
            msg = "Container cleanup timeout must be finite and positive"
            raise ValueError(msg)


@dataclass(frozen=True, slots=True)
class ContainerProfile:
    image_id: str
    mode: Literal["workspace_read", "workspace_write", "mcp"]
    argv: tuple[str, ...]
    user: str
    workspace: Path | None
    extra_env: tuple[tuple[str, str], ...] = ()

    def __post_init__(self) -> None:
        if _IMAGE_ID_RE.fullmatch(self.image_id) is None:
            msg = "Container profile must use a pinned image ID"
            raise ValueError(msg)
        if (self.workspace is None) != (self.mode == "mcp"):
            msg = "MCP must not receive a workspace mount"
            raise ValueError(msg)
        if not self.argv:
            msg = "A trusted entry point is required"
            raise ValueError(msg)

        match = _NUMERIC_USER_RE.fullmatch(self.user)
        if match is None or int(match.group(1)) <= 0 or int(match.group(2)) <= 0:
            msg = "A non-root numeric UID and GID are required"
            raise ValueError(msg)


@dataclass(frozen=True, slots=True)
class LaunchSpec:
    argv: tuple[str, ...]
    env: dict[str, str]
    container_name: str


@dataclass(frozen=True, slots=True)
class CleanupResult:
    confirmed: bool
    reason: str = ""


class ContainerRuntime(Protocol):
    async def verify_ready(self, *, deadline: Deadline) -> None: ...

    def prepare(self, profile: ContainerProfile, *, deadline: Deadline) -> AbstractAsyncContextManager[LaunchSpec]: ...

    @property
    def available(self) -> bool: ...


def sanitized_docker_env(environ: Mapping[str, str] | None = None) -> dict[str, str]:
    source = os.environ if environ is None else environ
    return {key: value for key in ALLOWED_DOCKER_HOST_ENV if (value := source.get(key)) is not None}


def pinned_docker_env(docker_host: str, environ: Mapping[str, str] | None = None) -> dict[str, str]:
    env = sanitized_docker_env(environ)
    env.pop("DOCKER_CONTEXT", None)
    env["DOCKER_HOST"] = docker_host

    return env


def validate_local_docker_env(environ: Mapping[str, str] | None = None) -> tuple[bool, str | None, str | None]:
    source = os.environ if environ is None else environ
    docker_host = source.get("DOCKER_HOST", "").strip()
    if docker_host:
        if "\0" in docker_host or any(ch.isspace() for ch in docker_host):
            return False, "DOCKER_HOST contains invalid whitespace or NUL characters.", None
        if not docker_host.startswith("unix://"):
            return False, f"Only local unix:// Docker daemon is permitted (got DOCKER_HOST={docker_host!r}).", None

    docker_context = source.get("DOCKER_CONTEXT", "").strip()
    if docker_context:
        if "\0" in docker_context or any(ch.isspace() for ch in docker_context):
            return False, "DOCKER_CONTEXT contains invalid whitespace or NUL characters.", None
        return True, None, None if docker_context == "default" else docker_context

    try:
        context = None if docker_host else _configured_docker_context(source)
    except OSError, ValueError:
        return False, "Failed to read Docker client configuration.", None

    return True, None, context


def _configured_docker_context(source: Mapping[str, str]) -> str | None:
    config_dir = source.get("DOCKER_CONFIG", "").strip()
    home_dir = source.get("HOME", "").strip()
    config_path = (
        Path(config_dir) / "config.json"
        if config_dir
        else (Path(home_dir) / ".docker" / "config.json" if home_dir else None)
    )

    if config_path is not None and config_path.is_file():
        raw_config: object = json.loads(config_path.read_text(encoding="utf-8"))
        if isinstance(raw_config, dict):
            context = raw_config.get("currentContext")
            if isinstance(context, str):
                context = context.strip()
                return context if context not in {"", "default"} else None

    return None


def _decode_mountinfo_path(raw: str) -> str:
    return re.sub(r"\\([0-7]{3})", lambda match: chr(int(match.group(1), 8)), raw)


def _parse_mountinfo_mountpoint(line: str) -> Path:
    fields = line.split(" ")

    try:
        separator = fields.index("-")
    except ValueError:
        msg = "Malformed mountinfo entry: missing '-' separator."
        raise ValueError(msg) from None

    if (
        separator < 6
        or len(fields) < separator + 4
        or not fields[0].isdigit()
        or not fields[1].isdigit()
        or _MOUNTINFO_DEV_RE.fullmatch(fields[2]) is None
    ):
        msg = "Malformed mountinfo entry."
        raise ValueError(msg)

    decoded = _decode_mountinfo_path(fields[4])
    if not decoded.startswith("/") or "\0" in decoded:
        msg = "Malformed mountinfo mount point."
        raise ValueError(msg)

    return Path(decoded)


def has_nested_mounts(workspace_path: Path, *, mountinfo_path: Path = Path("/proc/self/mountinfo")) -> bool:
    try:
        content = mountinfo_path.read_bytes().decode("utf-8")
    except UnicodeDecodeError as exc:
        msg = f"Failed to decode mountinfo {mountinfo_path}: {exc}"
        raise ValueError(msg) from exc

    lines = [line for line in content.splitlines() if line]
    if not lines:
        msg = f"Mountinfo file {mountinfo_path} is empty."
        raise ValueError(msg)

    resolved_workspace = workspace_path.resolve()
    for line in lines:
        mountpoint = _parse_mountinfo_mountpoint(line)
        if mountpoint != resolved_workspace and mountpoint.is_relative_to(resolved_workspace):
            return True

    return False


def validate_workspace_path(
    raw_path: str | Path,
    *,
    project_root: Path | None = None,
    check_owner: bool = True,
) -> Path:
    raw_text = os.fspath(raw_path)
    if not raw_text.strip() or "\0" in raw_text:
        msg = "ASSISTANT_WORKSPACE_PATH must be a non-empty path without NUL bytes."
        raise ValueError(msg)

    candidate = Path(raw_text)
    if not candidate.is_absolute():
        msg = "ASSISTANT_WORKSPACE_PATH must be an absolute path."
        raise ValueError(msg)
    if not candidate.exists():
        msg = f"Workspace path does not exist: {candidate}"
        raise ValueError(msg)
    if candidate.is_symlink():
        msg = f"Workspace path must not be a symlink: {candidate}"
        raise ValueError(msg)

    resolved = candidate.resolve()
    if not resolved.is_dir():
        msg = f"Workspace path must be a directory: {resolved}"
        raise ValueError(msg)

    _validate_workspace_location(resolved, project_root)

    if check_owner:
        uid = os.getuid()
        if uid != 0 and resolved.stat().st_uid != uid:
            msg = f"Workspace directory {resolved} must be owned by current user UID {uid}."
            raise ValueError(msg)

    return resolved


def _validate_workspace_location(resolved: Path, project_root: Path | None) -> None:
    if resolved == Path("/"):
        msg = "Workspace path must not be the filesystem root."
        raise ValueError(msg)

    home_env = os.environ.get("HOME", "").strip()
    if home_env:
        home_path = Path(home_env).resolve()
        if resolved == home_path or home_path.is_relative_to(resolved):
            msg = "Workspace path must not be the home root or an ancestor of HOME."
            raise ValueError(msg)

    if project_root is None:
        inferred = Path(__file__).resolve().parents[4]
        if (inferred / "pyproject.toml").is_file():
            project_root = inferred

    if project_root is not None:
        resolved_project = project_root.resolve()
        if (
            resolved == resolved_project
            or resolved_project.is_relative_to(resolved)
            or resolved.is_relative_to(resolved_project)
        ):
            msg = "Workspace path must be outside the application source checkout."
            raise ValueError(msg)

    try:
        nested = has_nested_mounts(resolved)
    except (OSError, ValueError) as exc:
        msg = f"Failed to verify workspace mount points: {exc}"
        raise ValueError(msg) from exc

    if nested:
        msg = "Workspace path must not contain nested mount points."
        raise ValueError(msg)


def csv_quote_mount_field(key: str, value: str) -> str:
    field = f"{key}={value}"
    if "," in field or '"' in field:
        return '"' + field.replace('"', '""') + '"'

    return field


async def kill_and_reap(proc: asyncio.subprocess.Process, *, reap_seconds: float = REAP_TIMEOUT_SECONDS) -> None:
    if proc.returncode is None:
        with suppress(ProcessLookupError):
            proc.kill()

        if reap_seconds > 0:
            with suppress(TimeoutError, ProcessLookupError):
                async with asyncio.timeout(reap_seconds):
                    await proc.wait()


type DockerCommandResult = tuple[int | None, str, str, bool]


def create_cleanup_requirements(result: DockerCommandResult | None, *, created: bool) -> tuple[bool, bool]:
    """Return whether cleanup is necessary and whether Docker create may still be in flight."""
    if created:
        return True, False
    if result is None:
        return True, True

    returncode, _, stderr, timed_out = result
    if returncode is None:
        return timed_out, True
    return True, not (returncode > 0 and stderr.lstrip().startswith("Error response from daemon:"))


async def run_bounded_docker_command(
    argv: list[str],
    *,
    deadline: Deadline,
    env: Mapping[str, str],
    max_bytes: int = DOCKER_DIAG_MAX_BYTES,
) -> DockerCommandResult:
    remaining = deadline.remaining()
    if remaining <= 0:
        return None, "", "Operation deadline already expired.", True

    try:
        async with asyncio.timeout(remaining):
            proc = await asyncio.create_subprocess_exec(
                *argv,
                stdin=asyncio.subprocess.DEVNULL,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                env=env,
            )
    except TimeoutError:
        return None, "", "Timed out starting Docker CLI.", True
    except FileNotFoundError:
        return None, "", f"Docker CLI not found: {argv[0]}", False
    except OSError as exc:
        return None, "", f"Failed to execute Docker CLI: {exc}", False

    return await _collect_docker_output(proc, deadline=deadline, max_bytes=max_bytes)


async def _collect_docker_output(
    proc: asyncio.subprocess.Process, *, deadline: Deadline, max_bytes: int
) -> DockerCommandResult:
    stdout = proc.stdout
    stderr = proc.stderr
    if stdout is None or stderr is None:
        await kill_and_reap(proc, reap_seconds=min(REAP_TIMEOUT_SECONDS, deadline.remaining()))
        return None, "", "Docker CLI streams are unavailable.", False

    stdout_buf = bytearray()
    stderr_buf = bytearray()

    async def _drain(stream: asyncio.StreamReader, buf: bytearray) -> None:
        while True:
            chunk = await stream.read(4096)
            if not chunk:
                return
            space = max_bytes - len(buf)
            if space > 0:
                buf.extend(chunk[:space])

    async def _wait_all() -> int:
        await asyncio.gather(_drain(stdout, stdout_buf), _drain(stderr, stderr_buf))
        return await proc.wait()

    remaining = deadline.remaining()
    timed_out = remaining <= 0
    returncode: int | None = None

    try:
        if not timed_out:
            async with asyncio.timeout(remaining):
                returncode = await _wait_all()
    except TimeoutError:
        timed_out = True
    finally:
        if proc.returncode is None:
            reap_budget = min(REAP_TIMEOUT_SECONDS, deadline.remaining())
            await kill_and_reap(proc, reap_seconds=reap_budget)

    stdout_text = stdout_buf.decode("utf-8", errors="replace").replace("\r\n", "\n")
    stderr_text = stderr_buf.decode("utf-8", errors="replace").replace("\r\n", "\n")
    return returncode, stdout_text, stderr_text, timed_out


async def _remove_container_once(
    docker_bin: str,
    docker_host: str | None,
    container_name: str,
    cleanup_deadline: Deadline,
    env: Mapping[str, str],
) -> tuple[bool, str]:
    argv = [docker_bin]
    if docker_host is not None:
        argv.append(f"--host={docker_host}")
    argv.extend(["rm", "--force", "--volumes", container_name])

    rc, stdout_text, stderr_text, timed_out = await run_bounded_docker_command(argv, deadline=cleanup_deadline, env=env)

    if timed_out:
        return False, "Timed out removing container."
    if rc == 0 and bool(stdout_text.strip()):
        return True, ""

    return False, stderr_text.strip() or f"docker rm exited with {rc}"


async def _container_is_absent(
    docker_bin: str,
    docker_host: str | None,
    container_name: str,
    cleanup_deadline: Deadline,
    env: Mapping[str, str],
) -> bool:
    argv = [docker_bin]
    if docker_host is not None:
        argv.append(f"--host={docker_host}")
    argv.extend(["inspect", "--type=container", "--format", "{{.Id}}", container_name])

    rc, _, stderr_text, timed_out = await run_bounded_docker_command(argv, deadline=cleanup_deadline, env=env)

    message = stderr_text.strip().removeprefix("Error response from daemon: ").removeprefix("Error: ")
    return not timed_out and rc == 1 and message == f"No such container: {container_name}"


async def cleanup_docker_container(
    docker_bin: str,
    container_name: str,
    proc: asyncio.subprocess.Process | None = None,
    *,
    docker_host: str | None = None,
    budget: float = 4.0,
    env: Mapping[str, str] | None = None,
    interrupted_create: bool = False,
) -> CleanupResult:
    cleanup_deadline = Deadline.after(budget)
    safe_env = sanitized_docker_env() if env is None else env

    if proc is not None and proc.returncode is None:
        reap_budget = min(REAP_TIMEOUT_SECONDS, cleanup_deadline.remaining())
        await kill_and_reap(proc, reap_seconds=reap_budget)

    rm_reason = "Cleanup deadline expired."
    delays = (0.0, 0.1, 0.25, 0.5)
    attempt = 0

    while True:
        remaining = cleanup_deadline.remaining()
        if remaining <= 0:
            break

        delay = delays[min(attempt, len(delays) - 1)]
        attempt += 1
        if delay:
            await asyncio.sleep(min(delay, remaining))
            if cleanup_deadline.remaining() <= 0:
                break

        removed, rm_reason = await _remove_container_once(
            docker_bin, docker_host, container_name, cleanup_deadline, safe_env
        )

        if removed:
            return CleanupResult(confirmed=True)

        if not interrupted_create and await _container_is_absent(
            docker_bin, docker_host, container_name, cleanup_deadline, safe_env
        ):
            return CleanupResult(confirmed=True)

    if interrupted_create:
        rm_reason = f"Docker create did not confirm completion. {rm_reason}"

    return CleanupResult(confirmed=False, reason=rm_reason)


def parse_container_state(raw_json: str) -> int | Literal["oom", "never_started"] | None:
    try:
        state: Object = object_value(parse_json(raw_json, max_bytes=DOCKER_DIAG_MAX_BYTES))
    except TypeError, ValueError:
        return None

    if state.get("OOMKilled") is True:
        return "oom"

    status = state.get("Status")
    started_at = state.get("StartedAt")
    if state.get("Running") is not False or not isinstance(started_at, str) or not started_at:
        return None

    if started_at.startswith("0001-01-01"):
        return "never_started" if status == "created" else None

    error_text = state.get("Error")
    if status != "exited" or (isinstance(error_text, str) and error_text.strip()):
        return None

    exit_code = state.get("ExitCode")
    return exit_code if isinstance(exit_code, int) and not isinstance(exit_code, bool) else None


async def resolve_local_docker_host(
    docker_bin: str,
    *,
    deadline: Deadline,
    environ: Mapping[str, str] | None = None,
) -> str:
    env_ok, env_err, _ = validate_local_docker_env(environ)
    if not env_ok:
        msg = "docker_unavailable"
        raise UnavailableError(msg, env_err or "Docker client environment is invalid.")

    docker_env = sanitized_docker_env(environ)
    docker_host = docker_env.get("DOCKER_HOST", "").strip()
    if docker_host:
        return docker_host

    ctx_rc, ctx_out, ctx_err, ctx_to = await run_bounded_docker_command(
        [docker_bin, "context", "inspect", "--format", "{{.Endpoints.docker.Host}}"],
        deadline=deadline,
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
        msg = "docker_unavailable"
        raise UnavailableError(
            msg,
            ctx_err.strip() or f"Only local unix:// Docker daemon is permitted (got {docker_host!r}).",
        )

    return docker_host


async def inspect_local_image(
    docker_bin: str,
    docker_host: str,
    image_ref: str,
    *,
    deadline: Deadline,
    reject_volumes: bool = False,
) -> str:
    clean_ref = image_ref.strip()
    if not clean_ref or "\0" in clean_ref or any(ch.isspace() for ch in clean_ref) or clean_ref.startswith("-"):
        msg = "docker_unavailable"
        raise UnavailableError(msg, f"Invalid image reference: {image_ref!r}")

    pinned_env = pinned_docker_env(docker_host)

    rc, out, err, timed_out = await run_bounded_docker_command(
        [docker_bin, f"--host={docker_host}", "image", "inspect", "--format", "{{.Id}}\n{{json .Config}}", clean_ref],
        deadline=deadline,
        env=pinned_env,
    )

    if timed_out or rc != 0:
        msg = "docker_unavailable"
        raise UnavailableError(
            msg,
            err.strip() or f"Local Docker image {clean_ref!r} is missing or daemon is unavailable.",
        )

    lines = out.splitlines()
    image_id = lines[0].strip() if lines else ""
    if _IMAGE_ID_RE.fullmatch(image_id) is None or len(lines) < 2:
        msg = "docker_unavailable"
        raise UnavailableError(msg, f"Malformed Docker image metadata for {clean_ref!r}.")

    if reject_volumes:
        try:
            image_config = object_value(parse_json("\n".join(lines[1:]), max_bytes=DOCKER_DIAG_MAX_BYTES))
        except ValueError:
            msg = "docker_unavailable"
            raise UnavailableError(msg, f"Malformed Docker image config for {clean_ref!r}.") from None
        volumes = image_config.get("Volumes")
        if volumes is not None and bool(volumes):
            msg = "docker_unavailable"
            raise UnavailableError(
                msg,
                f"Docker image {clean_ref!r} declares volumes and cannot run mount-free.",
            )

    return image_id


class DockerContainerRuntime:
    """Shared hardened single-use Docker container lifecycle for workspace and MCP sessions."""

    def __init__(
        self,
        *,
        docker_bin: str = "docker",
        limits: ContainerLimits | None = None,
        container_prefix: str = WORKSPACE_CONTAINER_PREFIX,
    ) -> None:
        if not docker_bin.strip() or "\0" in docker_bin:
            msg = "Docker binary path must be non-empty."
            raise ValueError(msg)

        self._docker_bin = docker_bin
        self._limits = limits or ContainerLimits()
        self._container_prefix = container_prefix
        self._docker_host: str | None = None
        self._blocked = False
        self._blocked_reason: str | None = None

    @property
    def docker_bin(self) -> str:
        return self._docker_bin

    @property
    def docker_host(self) -> str | None:
        return self._docker_host

    @property
    def limits(self) -> ContainerLimits:
        return self._limits

    @property
    def is_blocked(self) -> bool:
        return self._blocked

    @property
    def blocked_reason(self) -> str | None:
        return self._blocked_reason

    @property
    def available(self) -> bool:
        return not self._blocked and self._docker_host is not None

    def mark_blocked(self, reason: str, *, error_code: str | None = None, leftover_count: int | None = None) -> None:
        self._blocked = True
        self._blocked_reason = reason

        code = error_code or _blocked_error_code(reason)
        extra: dict[str, object] = {"error_code": code}
        if leftover_count is not None:
            extra["leftover_count"] = leftover_count

        _log.error("docker_runtime_blocked", extra=extra)

    async def verify_ready(self, *, deadline: Deadline) -> None:
        if self._blocked:
            msg = "docker_blocked"
            raise UnavailableError(msg, self._blocked_reason or "Docker runtime is blocked.")

        effective = deadline.limit(self._limits.operation_timeout)
        docker_host = await resolve_local_docker_host(self._docker_bin, deadline=effective)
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
            msg = "docker_unavailable"
            raise UnavailableError(
                msg,
                ps_err.strip() or "Failed to inspect existing sandbox containers.",
            )

        leftovers = [name.strip() for name in ps_out.splitlines() if name.strip().startswith(self._container_prefix)]
        if leftovers:
            reason = f"Refusing to start with leftover containers: {', '.join(leftovers)}"
            self.mark_blocked(reason, error_code="docker_leftover_containers", leftover_count=len(leftovers))
            msg = "docker_leftover_containers"
            raise UnavailableError(msg, reason)

        self._docker_host = docker_host

    def build_create_argv(self, docker_host: str, container_name: str, profile: ContainerProfile) -> list[str]:
        limits = self._limits
        cmd = [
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
            f"--user={profile.user}",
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
        ]

        if profile.workspace is not None:
            src_field = csv_quote_mount_field("src", str(profile.workspace))
            mount_spec = f"type=bind,{src_field},dst=/workspace"
            if profile.mode == "workspace_read":
                mount_spec += ",readonly,bind-propagation=rprivate,bind-recursive=readonly"
            cmd.extend([f"--mount={mount_spec}", "--workdir", "/workspace"])

        cmd.extend(["-e", "HOME=/tmp", "-e", "TMPDIR=/tmp"])
        for proxy_var in PROXY_ENV_VARS:
            cmd.extend(["-e", f"{proxy_var}="])
        for key, value in profile.extra_env:
            cmd.extend(["-e", f"{key}={value}"])

        cmd.append(profile.image_id)
        cmd.extend(profile.argv)

        return cmd

    @asynccontextmanager
    async def prepare(self, profile: ContainerProfile, *, deadline: Deadline) -> AsyncGenerator[LaunchSpec]:
        if self._blocked:
            msg = "docker_blocked"
            raise UnavailableError(msg, self._blocked_reason or "Docker runtime is blocked.")
        if self._docker_host is None:
            msg = "docker_unavailable"
            raise UnavailableError(msg, "Docker runtime is not initialized; call verify_ready() first.")

        effective = deadline.limit(self._limits.operation_timeout)
        effective.require()

        docker_host = self._docker_host
        pinned_env = pinned_docker_env(docker_host)
        prefix = MCP_CONTAINER_PREFIX if profile.mode == "mcp" else self._container_prefix
        container_name = f"{prefix}{uuid4().hex}"
        create_argv = self.build_create_argv(docker_host, container_name, profile)

        spec = LaunchSpec(
            argv=(
                self._docker_bin,
                f"--host={docker_host}",
                "start",
                "--attach",
                "--interactive",
                container_name,
            ),
            env=dict(pinned_env),
            container_name=container_name,
        )

        create_result: DockerCommandResult | None = None
        created = False
        body_exc: BaseException | None = None

        try:
            create_result = await self._create_prepared_container(create_argv, effective, pinned_env, profile.mode)
            created = True

            async with asyncio.timeout(effective.require()):
                yield spec
        except BaseException as exc:
            body_exc = exc
            raise
        finally:
            needs_cleanup, create_interrupted = create_cleanup_requirements(create_result, created=created)
            if needs_cleanup:
                await self._cleanup_after_prepare(
                    docker_host,
                    container_name,
                    pinned_env,
                    body_exc,
                    interrupted_create=create_interrupted,
                    profile_mode=profile.mode,
                )

    async def _create_prepared_container(
        self,
        create_argv: list[str],
        effective: Deadline,
        pinned_env: Mapping[str, str],
        profile_mode: Literal["workspace_read", "workspace_write", "mcp"],
    ) -> DockerCommandResult:
        with safe_span(_tracer(), "docker.create", attributes={"assistant.docker.profile": profile_mode}) as span:
            try:
                create_result = await run_bounded_docker_command(create_argv, deadline=effective, env=pinned_env)
                self._check_create_result(create_result, effective)
            except TimeoutError:
                set_span_attributes(span, {"assistant.docker.created": False})
                mark_span_error(span, error_code="timeout")
                raise
            except AssistantError as exc:
                set_span_attributes(span, {"assistant.docker.created": False})
                mark_span_error(span, error_code=exc.failure.code)
                raise
            except asyncio.CancelledError:
                set_span_attributes(span, {"assistant.docker.created": False})
                mark_span_error(span, error_code="cancelled")
                raise
            set_span_attributes(span, {"assistant.docker.created": True})
            return create_result

    def _check_create_result(self, result: DockerCommandResult, effective: Deadline) -> None:
        create_rc, _, create_err, create_timed_out = result

        if create_timed_out:
            msg = "Timed out creating container."
            raise TimeoutError(msg)
        if create_rc is None:
            msg = "docker_unavailable"
            raise UnavailableError(msg, create_err or f"Docker CLI not found: {self._docker_bin}")
        if create_rc != 0:
            msg = "docker_unavailable"
            raise UnavailableError(
                msg,
                create_err.strip() or f"docker create failed with exit code {create_rc}.",
            )

        effective.require()

    async def _cleanup_after_prepare(
        self,
        docker_host: str,
        container_name: str,
        docker_env: Mapping[str, str],
        body_exc: BaseException | None,
        *,
        interrupted_create: bool,
        profile_mode: Literal["workspace_read", "workspace_write", "mcp"] = "workspace_read",
    ) -> None:
        with safe_span(_tracer(), "docker.cleanup", attributes={"assistant.docker.profile": profile_mode}) as span:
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
                reason = f"Cleanup unconfirmed for container {container_name}: {cleanup_result.reason}"
                self.mark_blocked(reason, error_code="cleanup_unconfirmed")
                set_span_attributes(
                    span,
                    {
                        "assistant.cleanup.status": "unconfirmed",
                        "assistant.docker.cancelled": cancelled_during_cleanup,
                        "assistant.docker.blocked": True,
                    },
                )
                mark_span_error(span, error_code="cleanup_unconfirmed")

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
