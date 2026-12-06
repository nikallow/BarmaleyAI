import asyncio
import logging
import os
import re
from collections.abc import Mapping
from contextlib import suppress
from dataclasses import dataclass
from pathlib import Path
from typing import Literal, assert_never, override
from uuid import uuid4

from opentelemetry.trace import Span, Tracer

from assistant.domain.errors import AssistantError, PersistenceError, UnavailableError
from assistant.domain.identity import Scope
from assistant.domain.json import Object, encode_json, object_value, parse_json
from assistant.domain.time import Deadline
from assistant.domain.tools import (
    CleanupStatus,
    EffectObservation,
    OperationCancelledError,
    OperationResult,
    OperationStatus,
    WorkspaceOperation,
    WorkspaceRequest,
)
from assistant.infrastructure.docker.runtime import (
    DEFAULT_CONTAINER_USER,
    WORKSPACE_CONTAINER_PREFIX,
    ContainerLimits,
    ContainerProfile,
    DockerContainerRuntime,
    cleanup_docker_container,
    has_nested_mounts,
    inspect_local_image,
    parse_container_state,
    pinned_docker_env,
    run_bounded_docker_command,
    validate_workspace_path,
)
from assistant.tools.ports import EffectObserver, WorkspaceBackend
from assistant.tracing import get_tracer, mark_span_error, safe_span, sanitize_code, set_span_attributes

_log = logging.getLogger(__name__)
_DOCKER_ERROR_CODES = frozenset(
    {
        "cleanup_cancelled",
        "cleanup_error",
        "cleanup_unconfirmed",
        "docker_blocked",
        "docker_leftover_containers",
        "docker_unavailable",
        "store_unavailable",
        "workspace_unavailable",
    }
)


def _tracer() -> Tracer:
    return get_tracer("assistant.infrastructure.docker.workspace")


FS_HELPER_PATH = "/opt/sandbox/fs_helper.py"
SHELL_HELPER_PATH = "/opt/sandbox/shell_helper.py"
MAX_REQUEST_BYTES = 8 * 1024 * 1024
INSPECT_TIMEOUT_SECONDS = 3.0
_VERSION_RE = re.compile(r"^sha256:[0-9a-f]{64}$")
_DRIVE_PREFIX_RE = re.compile(r"^[A-Za-z]:")
_KNOWN_PRE_RENAME_ERRORS = frozenset(
    {
        "invalid_request",
        "request_too_large",
        "invalid_argument",
        "forbidden_path",
        "not_found",
        "file_too_large",
        "invalid_utf8",
        "version_mismatch",
        "text_not_found",
        "ambiguous_match",
        "line_too_large",
        "output_limit",
    }
)


class UnavailableWorkspace(WorkspaceBackend):
    @property
    @override
    def available(self) -> bool:
        return False

    @override
    async def execute(
        self,
        scope: Scope,
        request: WorkspaceRequest,
        *,
        deadline: Deadline,
        observe: EffectObserver | None = None,
    ) -> OperationResult:
        msg = "workspace_unavailable"
        raise UnavailableError(msg, "Docker workspace adapter is not available")


def _unlink_workspace_temp(workspace_path: Path, rel_file_path: object, temp_name: str) -> None:
    if (
        not temp_name.startswith(".barmaley_tmp_")
        or "/" in temp_name
        or "\\" in temp_name
        or "\0" in temp_name
        or temp_name in {".", ".."}
    ):
        return
    if not isinstance(rel_file_path, str) or "\0" in rel_file_path or "\\" in rel_file_path:
        return
    if rel_file_path.startswith(("/", "~")) or _DRIVE_PREFIX_RE.match(rel_file_path):
        return

    parts = [part for part in rel_file_path.split("/") if part not in {"", "."}]
    if not parts or any(part == ".." for part in parts):
        return

    try:
        cur_fd = os.open(workspace_path, os.O_RDONLY | os.O_DIRECTORY)
    except OSError:
        return

    try:
        for part in parts[:-1]:
            try:
                next_fd = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=cur_fd)
            except OSError:
                return
            os.close(cur_fd)
            cur_fd = next_fd

        with suppress(OSError):
            os.unlink(temp_name, dir_fd=cur_fd)
    finally:
        os.close(cur_fd)


def _valid_tree_entry(entry: object) -> bool:
    if not isinstance(entry, dict):
        return False

    path = entry.get("path")
    if not isinstance(path, str) or not path:
        return False

    match entry.get("type"):
        case "dir":
            return entry.keys() == {"path", "type"}
        case "file":
            size = entry.get("size")
            return (
                entry.keys() == {"path", "type", "size"}
                and isinstance(size, int)
                and not isinstance(size, bool)
                and size >= 0
            )
        case _:
            return False


def _valid_tree(data: Object) -> bool:
    if data.keys() != {"root", "entries", "truncated"}:
        return False

    root, entries = data["root"], data["entries"]
    return (
        isinstance(root, str)
        and bool(root)
        and isinstance(data["truncated"], bool)
        and isinstance(entries, list)
        and all(_valid_tree_entry(entry) for entry in entries)
    )


def _valid_version(value: object) -> bool:
    return isinstance(value, str) and _VERSION_RE.fullmatch(value) is not None


def _valid_read(data: Object) -> bool:
    if data.keys() != {"path", "version", "content", "total_lines", "start_line", "end_line", "truncated"}:
        return False

    path = data["path"]
    if not isinstance(path, str) or not path or not _valid_version(data["version"]):
        return False
    if not isinstance(data["content"], str) or not isinstance(data["truncated"], bool):
        return False

    for key, minimum in (("total_lines", 0), ("start_line", 1), ("end_line", 0)):
        value = data[key]
        if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
            return False

    return True


def _valid_replacement(data: Object) -> bool:
    if data.keys() != {"path", "previous_version", "version", "replacements"}:
        return False

    path = data["path"]
    if not isinstance(path, str) or not path:
        return False
    if not _valid_version(data["previous_version"]) or not _valid_version(data["version"]):
        return False

    count = data["replacements"]
    return not isinstance(count, bool) and isinstance(count, int) and count >= 1


def _validate_helper_ok(operation: WorkspaceOperation, data: Object) -> Object | None:
    match operation:
        case "file_tree":
            valid = _valid_tree(data)
        case "file_read":
            valid = _valid_read(data)
        case "file_replace":
            valid = _valid_replacement(data)
        case _:
            valid = False

    return data if valid else None


def _parse_helper_error(stderr: str) -> tuple[str, str] | None:
    try:
        parsed = object_value(parse_json(stderr, max_bytes=16 * 1024))
    except TypeError, ValueError:
        return None

    if not set(parsed).issubset({"code", "error", "message"}):
        return None

    raw_code = parsed.get("code") if "code" in parsed else parsed.get("error")
    message = parsed.get("message")
    if not isinstance(raw_code, str) or not (1 <= len(raw_code) <= 128):
        return None
    if not isinstance(message, str) or not (1 <= len(message) <= 2048):
        return None

    return raw_code, message


type _ExecutionStatus = Literal["exited", "timeout", "limit", "unavailable", "runner_error"]
type _InterpretedResult = tuple[OperationStatus, Object, EffectObservation | None, bool]


@dataclass(frozen=True, slots=True)
class _ExecutionReport:
    outcome: _ExecutionStatus
    exit_code: int | None
    stdout: str
    stderr: str
    truncated: bool


def _interpret_shell(report: _ExecutionReport) -> _InterpretedResult:
    base: Object = {
        "target_os": "linux",
        "exit_code": report.exit_code,
        "stdout": report.stdout,
        "stderr": report.stderr,
    }

    if report.outcome == "exited":
        if report.exit_code == 0:
            return "ok", base, None, report.truncated
        content: Object = {**base, "code": "nonzero_exit", "message": f"Command exited with {report.exit_code}."}
        return "failed", content, None, report.truncated
    if report.outcome == "limit":
        code = "output_limit" if report.truncated else "resource_limit"
        message = "Command exceeded output limit." if report.truncated else "Command exceeded resource limit."
        return "limit", {**base, "code": code, "message": message}, None, report.truncated

    status: OperationStatus = "unavailable" if report.outcome == "unavailable" else "failed"
    message = "Command timed out." if report.outcome == "timeout" else (report.stderr or f"Sandbox {report.outcome}.")
    return status, {**base, "code": report.outcome, "message": message[:2048]}, None, report.truncated


def _interpret_helper_exit(operation: WorkspaceOperation, report: _ExecutionReport) -> _InterpretedResult:
    is_write = operation == "file_replace"

    if report.exit_code == 0:
        try:
            parsed = object_value(parse_json(report.stdout, max_bytes=262144))
        except TypeError, ValueError:
            parsed = None

        validated = _validate_helper_ok(operation, parsed) if parsed is not None else None
        if validated is None:
            content: Object = {"code": "invalid_helper_result", "message": "Sandbox helper returned invalid output."}
            effect = EffectObservation("uncertain", content) if is_write else None
            return "failed", content, effect, False

        effect = EffectObservation("succeeded", validated) if is_write else None
        return "ok", validated, effect, bool(validated.get("truncated", False))

    if report.exit_code == 2 and (helper_error := _parse_helper_error(report.stderr)) is not None:
        code, message = helper_error
        content = {"code": code, "message": message}
        status: Literal["failed", "uncertain"] = "failed" if code in _KNOWN_PRE_RENAME_ERRORS else "uncertain"
        effect = EffectObservation(status, content) if is_write else None
        return "failed", content, effect, False

    content = {
        "code": "invalid_helper_result",
        "message": f"Sandbox helper exited unexpectedly with {report.exit_code}.",
    }
    effect = EffectObservation("uncertain", content) if is_write else None
    return "failed", content, effect, False


def _interpret_execution(operation: WorkspaceOperation, report: _ExecutionReport) -> _InterpretedResult:
    if operation == "shell_run":
        return _interpret_shell(report)
    if report.outcome == "exited" and not report.truncated:
        return _interpret_helper_exit(operation, report)

    code: str = report.outcome
    status: OperationStatus = "failed"
    truncated = report.truncated
    effect_status: Literal["failed", "uncertain"] = "uncertain"

    match report.outcome:
        case "unavailable":
            status, effect_status, truncated = "unavailable", "failed", False
            message = report.stderr or "Sandbox is unavailable."
        case "timeout":
            message = report.stderr or "Sandbox operation timed out."
        case "limit":
            status = "limit"
            code = "output_limit" if report.truncated else "resource_limit"
            message = report.stderr or "Sandbox operation exceeded a limit."
        case "runner_error":
            message = report.stderr or "Sandbox execution failed."
        case "exited":
            status, code = "limit", "output_limit"
            message = "Sandbox helper output was truncated."
        case _ as unreachable:
            assert_never(unreachable)

    content: Object = {"code": code, "message": message[:2048]}
    effect = EffectObservation(effect_status, content) if operation == "file_replace" else None
    return status, content, effect, truncated


class _WorkspaceContainer:
    """Track one Docker operation through creation, attach, inspection and cleanup."""

    def __init__(
        self,
        runtime: DockerContainerRuntime,
        host: str,
        *,
        profile_mode: Literal["workspace_read", "workspace_write"],
        deadline: Deadline,
        max_output_bytes: int,
    ) -> None:
        self._runtime = runtime
        self._host = host
        self._profile_mode = profile_mode
        self._deadline = deadline
        self._max_output_bytes = max_output_bytes
        self._name = f"{WORKSPACE_CONTAINER_PREFIX}{uuid4().hex}"
        self._env = pinned_docker_env(host)

        self._process: asyncio.subprocess.Process | None = None
        self._needs_cleanup = True
        self._interrupted_create = True
        self._stdout = bytearray()
        self._stderr = bytearray()
        self._output_limit = asyncio.Event()
        self._outcome: _ExecutionStatus = "runner_error"
        self.exit_code: int | None = None
        self._diagnostic = ""

    async def run(self, profile: ContainerProfile, stdin_bytes: bytes) -> None:
        argv = self._runtime.build_create_argv(self._host, self._name, profile)

        try:
            if await self._create(argv):
                await self._attach(stdin_bytes)

                if not self._output_limit.is_set():
                    await self._inspect()
        except TimeoutError:
            self._outcome = "timeout"
            self._diagnostic = "Container execution timed out."
        except FileNotFoundError:
            self._needs_cleanup = False
            self._outcome = "unavailable"
            self._diagnostic = f"Docker CLI not found: {self._runtime.docker_bin}"
        except OSError as exc:
            self._outcome = "runner_error"
            self._diagnostic = f"Failed to execute container: {exc}"

    async def _create(self, argv: list[str]) -> bool:
        with safe_span(_tracer(), "docker.create", attributes={"assistant.docker.profile": self._profile_mode}) as span:
            try:
                rc, _, err, timed_out = await run_bounded_docker_command(argv, deadline=self._deadline, env=self._env)
            except asyncio.CancelledError:
                set_span_attributes(span, {"assistant.docker.created": False})
                mark_span_error(span, error_code="cancelled")
                raise

            if timed_out:
                self._outcome = "timeout"
                self._diagnostic = "Container execution timed out."
                set_span_attributes(span, {"assistant.docker.created": False})
                mark_span_error(span, error_code="timeout")
                return False
            if rc is None:
                self._needs_cleanup = False
                self._outcome = "unavailable"
                self._diagnostic = err
                set_span_attributes(span, {"assistant.docker.created": False})
                mark_span_error(span, error_code="docker_unavailable")
                return False
            if rc != 0:
                self._interrupted_create = not (rc > 0 and err.lstrip().startswith("Error response from daemon:"))
                self._outcome = "unavailable"
                self._diagnostic = err.strip() or f"docker create failed with exit code {rc}."
                set_span_attributes(span, {"assistant.docker.created": False})
                mark_span_error(span, error_code="docker_unavailable")
                return False

            self._interrupted_create = False
            if self._deadline.remaining() <= 0:
                self._outcome = "timeout"
                self._diagnostic = "Container execution timed out."
                set_span_attributes(span, {"assistant.docker.created": True})
                mark_span_error(span, error_code="timeout")
                return False

            set_span_attributes(span, {"assistant.docker.created": True})
            return True

    async def _attach(self, stdin_bytes: bytes) -> None:
        with safe_span(_tracer(), "docker.start", attributes={"assistant.docker.profile": self._profile_mode}) as span:
            try:
                await self._attach_process(stdin_bytes, span)
            except TimeoutError:
                set_span_attributes(span, {"assistant.docker.truncated": self._output_limit.is_set()})
                mark_span_error(span, error_code="timeout")
                raise
            except asyncio.CancelledError:
                set_span_attributes(span, {"assistant.docker.truncated": self._output_limit.is_set()})
                mark_span_error(span, error_code="cancelled")
                raise
            except OSError:
                mark_span_error(span, error_code="runner_error")
                raise

            set_span_attributes(span, {"assistant.docker.truncated": self._output_limit.is_set()})

    async def _attach_process(self, stdin_bytes: bytes, span: object) -> None:
        async with asyncio.timeout(self._deadline.remaining()):
            process = await asyncio.create_subprocess_exec(
                self._runtime.docker_bin,
                f"--host={self._host}",
                "start",
                "--attach",
                "--interactive",
                self._name,
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                env=self._env,
            )

            self._process = process
            stdin, stdout, stderr = process.stdin, process.stdout, process.stderr
            if stdin is None or stdout is None or stderr is None:
                self._diagnostic = "Container stdio streams are unavailable."
                if isinstance(span, Span):
                    mark_span_error(span, error_code="runner_error")
                return

            pending = (
                asyncio.create_task(self._write_stdin(stdin, stdin_bytes)),
                asyncio.create_task(self._read_stream(stdout, self._stdout, self._stderr)),
                asyncio.create_task(self._read_stream(stderr, self._stderr, self._stdout)),
                asyncio.create_task(process.wait()),
            )
            io_done = asyncio.gather(*pending)
            limit_task = asyncio.create_task(self._output_limit.wait())

            try:
                await asyncio.wait((io_done, limit_task), return_when=asyncio.FIRST_COMPLETED)
                if not self._output_limit.is_set():
                    await io_done
            finally:
                for task in (*pending, limit_task):
                    task.cancel()
                await asyncio.gather(io_done, *pending, limit_task, return_exceptions=True)

    async def _inspect(self) -> None:
        rc, out, err, timed_out = await run_bounded_docker_command(
            [
                self._runtime.docker_bin,
                f"--host={self._host}",
                "inspect",
                "--type=container",
                "--format",
                "{{json .State}}",
                self._name,
            ],
            deadline=self._deadline.limit(INSPECT_TIMEOUT_SECONDS),
            env=self._env,
        )

        if timed_out and self._deadline.remaining() <= 0:
            self._outcome = "timeout"
            self._diagnostic = "Container execution timed out."
        elif rc != 0 or timed_out:
            self._diagnostic = err.strip() or "Failed to inspect container state."
        else:
            match parse_container_state(out):
                case "oom":
                    self._outcome = "limit"
                    self._diagnostic = "Container exceeded memory limit (OOMKilled)."
                case "never_started":
                    self._outcome = "unavailable"
                    self._diagnostic = "Container failed to start."
                case None:
                    self._diagnostic = "Malformed or unconfirmed container state from docker inspect."
                case exit_code:
                    self._outcome = "exited"
                    self.exit_code = exit_code

    def interpret(self, operation: WorkspaceOperation) -> _InterpretedResult:
        truncated = self._output_limit.is_set()
        report = _ExecutionReport(
            outcome="limit" if truncated else self._outcome,
            exit_code=self.exit_code,
            stdout=self._stdout.decode("utf-8", errors="replace").replace("\r\n", "\n"),
            stderr=self._stderr.decode("utf-8", errors="replace").replace("\r\n", "\n") or self._diagnostic,
            truncated=truncated,
        )

        return _interpret_execution(operation, report)

    async def cleanup(self) -> tuple[CleanupStatus, bool]:
        if not self._needs_cleanup:
            return "not_started", False

        with safe_span(
            _tracer(),
            "docker.cleanup",
            attributes={"assistant.docker.profile": self._profile_mode},
        ) as span:
            task = asyncio.create_task(
                cleanup_docker_container(
                    self._runtime.docker_bin,
                    self._name,
                    self._process,
                    docker_host=self._host,
                    budget=self._runtime.limits.cleanup_timeout,
                    env=self._env,
                    interrupted_create=self._interrupted_create,
                )
            )
            cancelled = False

            while not task.done():
                try:
                    await asyncio.wait((task,))
                except asyncio.CancelledError:
                    cancelled = True

            if task.cancelled():
                reason = "Cleanup task was cancelled before confirmation."
                self._runtime.mark_blocked(
                    f"Cleanup unconfirmed for container {self._name}: {reason}",
                    error_code="cleanup_cancelled",
                )
                set_span_attributes(
                    span,
                    {
                        "assistant.cleanup.status": "unconfirmed",
                        "assistant.docker.cancelled": cancelled,
                        "assistant.docker.blocked": True,
                    },
                )
                mark_span_error(span, error_code="cleanup_cancelled")
                _log.error(
                    "container_cleanup_failed",
                    extra={"cleanup": "unconfirmed", "error_code": "cleanup_cancelled"},
                )
                return "unconfirmed", cancelled

            exc = task.exception()
            if exc is not None:
                if not isinstance(exc, Exception):
                    self._runtime.mark_blocked(
                        f"Cleanup interrupted for container {self._name}: {type(exc).__name__}",
                        error_code="cleanup_cancelled",
                    )
                    set_span_attributes(
                        span,
                        {
                            "assistant.cleanup.status": "unconfirmed",
                            "assistant.docker.cancelled": cancelled,
                            "assistant.docker.blocked": True,
                        },
                    )
                    mark_span_error(span, error_code="cleanup_cancelled")
                    raise exc
                reason = f"{type(exc).__name__}: {exc}"
                self._runtime.mark_blocked(
                    f"Cleanup unconfirmed for container {self._name}: {reason}",
                    error_code="cleanup_error",
                )
                set_span_attributes(
                    span,
                    {
                        "assistant.cleanup.status": "unconfirmed",
                        "assistant.docker.cancelled": cancelled,
                        "assistant.docker.blocked": True,
                    },
                )
                mark_span_error(span, error_code="cleanup_error")
                _log.error(
                    "container_cleanup_failed",
                    extra={"cleanup": "unconfirmed", "error_code": "cleanup_error"},
                )
                return "unconfirmed", cancelled

            result = task.result()
            if result.confirmed:
                set_span_attributes(
                    span,
                    {
                        "assistant.cleanup.status": "confirmed",
                        "assistant.docker.cancelled": cancelled,
                        "assistant.docker.blocked": self._runtime.is_blocked,
                    },
                )
                return "confirmed", cancelled

            self._runtime.mark_blocked(
                f"Cleanup unconfirmed for container {self._name}: {result.reason}",
                error_code="cleanup_unconfirmed",
            )
            set_span_attributes(
                span,
                {
                    "assistant.cleanup.status": "unconfirmed",
                    "assistant.docker.cancelled": cancelled,
                    "assistant.docker.blocked": True,
                },
            )
            mark_span_error(span, error_code="cleanup_unconfirmed")
            _log.error(
                "container_cleanup_failed",
                extra={"cleanup": "unconfirmed", "error_code": "cleanup_unconfirmed"},
            )
            return "unconfirmed", cancelled

    @staticmethod
    async def _write_stdin(stdin: asyncio.StreamWriter, data: bytes) -> None:
        try:
            stdin.write(data)
            await stdin.drain()
        except BrokenPipeError, ConnectionResetError:
            pass
        finally:
            stdin.close()

        with suppress(OSError):
            await stdin.wait_closed()

    async def _read_stream(self, stream: asyncio.StreamReader, buf: bytearray, other_buf: bytearray) -> None:
        while True:
            chunk = await stream.read(8192)
            if not chunk or self._output_limit.is_set():
                return

            remaining = self._max_output_bytes - (len(buf) + len(other_buf))
            if len(chunk) > remaining:
                if remaining > 0:
                    buf.extend(chunk[:remaining])
                self._output_limit.set()
                return
            buf.extend(chunk)


async def _observe_effect(observe: EffectObserver, effect: EffectObservation) -> bool:
    async def record() -> None:
        await observe(effect.status, effect.result)

    task = asyncio.create_task(record())
    cancelled = False

    while not task.done():
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            cancelled = True

    if task.cancelled():
        msg = "store_unavailable"
        raise PersistenceError(msg, "Effect observation task was cancelled before confirmation")

    task.result()
    return cancelled


class DockerWorkspaceBackend:
    """Execute workspace file and shell operations in single-use hardened Docker containers."""

    def __init__(
        self,
        workspaces: Mapping[str, str | Path],
        *,
        image: str = "barmaley-sandbox:latest",
        shell: Literal["bash", "pwsh"] = "bash",
        max_output_bytes: int = 262144,
        runtime: DockerContainerRuntime | None = None,
        docker_bin: str = "docker",
        limits: ContainerLimits | None = None,
        validate_paths: bool = False,
        project_root: Path | None = None,
    ) -> None:
        if not image.strip() or "\0" in image or any(ch.isspace() for ch in image):
            msg = "Sandbox image must be a non-empty reference without whitespace."
            raise ValueError(msg)
        if max_output_bytes <= 0:
            msg = "max_output_bytes must be positive."
            raise ValueError(msg)

        resolved: dict[str, Path] = {}
        for workspace_id, raw_path in workspaces.items():
            if not workspace_id.strip() or "\0" in workspace_id:
                msg = "Workspace IDs must be non-empty text."
                raise ValueError(msg)
            if validate_paths:
                resolved[workspace_id] = validate_workspace_path(raw_path, project_root=project_root)
            else:
                resolved[workspace_id] = Path(raw_path).resolve()

        self._workspaces = resolved
        self._image_ref = image
        self._image_id: str | None = None
        self._shell: Literal["bash", "pwsh"] = shell
        self._max_output_bytes = max_output_bytes
        self._runtime = runtime or DockerContainerRuntime(
            docker_bin=docker_bin,
            limits=limits,
            container_prefix=WORKSPACE_CONTAINER_PREFIX,
        )

    @property
    def runtime(self) -> DockerContainerRuntime:
        return self._runtime

    @property
    def shell(self) -> Literal["bash", "pwsh"]:
        return self._shell

    @property
    def image_id(self) -> str | None:
        return self._image_id

    @property
    def available(self) -> bool:
        return self._runtime.available and self._image_id is not None

    async def verify_ready(self, *, deadline: Deadline) -> str:
        await self._runtime.verify_ready(deadline=deadline)
        docker_host = self._runtime.docker_host
        if docker_host is None:
            msg = "docker_unavailable"
            raise UnavailableError(msg, "Docker host was not resolved.")

        image_id = await inspect_local_image(
            self._runtime.docker_bin,
            docker_host,
            self._image_ref,
            deadline=deadline.limit(self._runtime.limits.operation_timeout),
        )

        self._image_id = image_id
        return image_id

    def _resolve_workspace_for_execution(self, scope: Scope) -> tuple[Path, str, str] | str:
        if self._runtime.is_blocked:
            return self._runtime.blocked_reason or "Sandbox runtime is blocked pending operator cleanup."

        docker_host = self._runtime.docker_host
        image_id = self._image_id
        if docker_host is None or image_id is None:
            return "Docker workspace runtime is not initialized; call verify_ready() first."

        workspace_path = self._workspaces.get(scope.authorization.workspace_id)
        if workspace_path is None or not workspace_path.is_dir():
            return f"Workspace {scope.authorization.workspace_id!r} is not configured or does not exist."

        try:
            nested = has_nested_mounts(workspace_path)
        except (OSError, ValueError) as exc:
            return f"Failed to verify workspace mount points: {exc}"
        if nested:
            return "Workspace directory contains nested mount points."

        return workspace_path, docker_host, image_id

    async def execute(
        self,
        scope: Scope,
        request: WorkspaceRequest,
        *,
        deadline: Deadline,
        observe: EffectObserver | None = None,
    ) -> OperationResult:
        is_write = request.operation == "file_replace"
        profile_mode: Literal["workspace_read", "workspace_write"] = "workspace_write" if is_write else "workspace_read"
        span_attrs: dict[str, str] = {
            "assistant.docker.operation": request.operation,
            "assistant.docker.profile": profile_mode,
        }
        if request.operation == "shell_run":
            span_attrs["assistant.docker.shell"] = self._shell

        with safe_span(_tracer(), "docker.workspace", attributes=span_attrs) as span:
            resolved = self._resolve_workspace_for_execution(scope)
            if isinstance(resolved, str):
                content: Object = {"code": "unavailable", "message": resolved}
                effect = EffectObservation("failed", content) if is_write else None
                set_span_attributes(
                    span,
                    {
                        "assistant.docker.status": "unavailable",
                        "assistant.cleanup.status": "not_started",
                        "assistant.docker.blocked": self._runtime.is_blocked,
                    },
                )
                mark_span_error(span, error_code="docker_blocked" if self._runtime.is_blocked else "docker_unavailable")
                return OperationResult("unavailable", content, effect=effect, cleanup="not_started")

            workspace_path, docker_host, image_id = resolved

            if deadline.remaining() <= 0:
                content = {"code": "timeout", "message": "Execution deadline already expired."}
                effect = EffectObservation("failed", content) if is_write else None
                set_span_attributes(
                    span,
                    {
                        "assistant.docker.status": "failed",
                        "assistant.cleanup.status": "not_started",
                        "assistant.docker.blocked": self._runtime.is_blocked,
                    },
                )
                mark_span_error(span, error_code="timeout")
                return OperationResult("failed", content, effect=effect, cleanup="not_started")

            temp_name = f".barmaley_tmp_{uuid4().hex}" if is_write else None
            stdin_or_err = self._prepare_stdin(request, temp_name=temp_name)
            if isinstance(stdin_or_err, OperationResult):
                set_span_attributes(
                    span,
                    {
                        "assistant.docker.status": stdin_or_err.status,
                        "assistant.cleanup.status": stdin_or_err.cleanup,
                    },
                )
                mark_span_error(span, error_code="invalid_args" if stdin_or_err.status == "failed" else "input_limit")
                return stdin_or_err

            container = _WorkspaceContainer(
                self._runtime,
                docker_host,
                profile_mode=profile_mode,
                deadline=deadline.limit(self._runtime.limits.operation_timeout),
                max_output_bytes=self._max_output_bytes,
            )
            profile = self._profile(request.operation, workspace_path, image_id)

            try:
                op_result = await self._run_container(
                    container,
                    profile,
                    stdin_or_err,
                    request=request,
                    workspace_path=workspace_path,
                    temp_name=temp_name,
                    observe=observe,
                )
            except OperationCancelledError as exc:
                set_span_attributes(
                    span,
                    {
                        "assistant.docker.status": exc.result.status,
                        "assistant.cleanup.status": exc.result.cleanup,
                        "assistant.docker.cancelled": True,
                        "assistant.docker.blocked": self._runtime.is_blocked,
                    },
                )
                err_code = "cleanup_unconfirmed" if exc.result.cleanup == "unconfirmed" else "cancelled"
                mark_span_error(span, error_code=err_code)
                raise
            except (PersistenceError, AssistantError) as exc:
                set_span_attributes(span, {"assistant.docker.blocked": self._runtime.is_blocked})
                mark_span_error(
                    span,
                    error_code=sanitize_code(exc.failure.code, _DOCKER_ERROR_CODES, fallback="docker_error"),
                )
                raise
            except asyncio.CancelledError:
                set_span_attributes(
                    span,
                    {"assistant.docker.cancelled": True, "assistant.docker.blocked": self._runtime.is_blocked},
                )
                mark_span_error(span, error_code="cancelled")
                raise

            set_span_attributes(
                span,
                {
                    "assistant.docker.status": op_result.status,
                    "assistant.cleanup.status": op_result.cleanup,
                    "assistant.docker.blocked": self._runtime.is_blocked,
                },
            )
            if op_result.cleanup == "unconfirmed":
                mark_span_error(span, error_code="cleanup_unconfirmed")
            elif op_result.status != "ok":
                mark_span_error(span, error_code=f"docker_{op_result.status}")

            return op_result

    @staticmethod
    async def _run_container(
        container: _WorkspaceContainer,
        profile: ContainerProfile,
        stdin_bytes: bytes,
        *,
        request: WorkspaceRequest,
        workspace_path: Path,
        temp_name: str | None,
        observe: EffectObserver | None,
    ) -> OperationResult:
        result_box: list[OperationResult] = []
        cancelled_box: list[bool] = [False]

        try:
            await DockerWorkspaceBackend._run_and_cleanup(
                container,
                profile,
                stdin_bytes,
                request=request,
                workspace_path=workspace_path,
                temp_name=temp_name,
                observe=observe,
                result_box=result_box,
                cancelled_box=cancelled_box,
            )
        except asyncio.CancelledError:
            if result_box:
                raise OperationCancelledError(result_box[0]) from None
            raise

        result = result_box[0]
        if cancelled_box[0]:
            raise OperationCancelledError(result)

        return result

    @staticmethod
    async def _run_and_cleanup(
        container: _WorkspaceContainer,
        profile: ContainerProfile,
        stdin_bytes: bytes,
        *,
        request: WorkspaceRequest,
        workspace_path: Path,
        temp_name: str | None,
        observe: EffectObserver | None,
        result_box: list[OperationResult],
        cancelled_box: list[bool],
    ) -> None:
        observe_cancelled = False
        cleanup: CleanupStatus = "not_started"
        cleanup_cancelled = False

        try:
            await container.run(profile, stdin_bytes)
        finally:
            try:
                status, content, effect, truncated = container.interpret(request.operation)
                # Record the observed effect before cleanup so an unconfirmed cleanup cannot erase it.
                if observe is not None and effect is not None:
                    observe_cancelled = await _observe_effect(observe, effect)
            finally:
                cleanup, cleanup_cancelled = await container.cleanup()
                if cleanup == "confirmed" and temp_name is not None and container.exit_code != 0:
                    _unlink_workspace_temp(workspace_path, request.arguments.get("path"), temp_name)

            cancelled_box[0] = observe_cancelled or cleanup_cancelled
            result_box.append(OperationResult(status, content, effect=effect, cleanup=cleanup, truncated=truncated))

    @staticmethod
    def _prepare_stdin(request: WorkspaceRequest, *, temp_name: str | None) -> bytes | OperationResult:
        is_write = request.operation == "file_replace"
        if request.operation == "shell_run":
            script = request.arguments.get("script")
            if not isinstance(script, str) or not script.strip() or "\0" in script:
                return OperationResult("failed", {"code": "invalid_args", "message": "Invalid shell script."})
            raw = script.encode("utf-8")
            if len(raw) > 32768:
                return OperationResult("limit", {"code": "input_limit", "message": "Script exceeds 32768 bytes."})
            return raw

        envelope: Object = {"operation": request.operation, "payload": request.arguments}
        if temp_name is not None:
            envelope["temp_name"] = temp_name

        try:
            stdin_bytes = encode_json(envelope).encode("utf-8")
        except ValueError as exc:
            content: Object = {"code": "invalid_args", "message": f"Failed to serialize request payload: {exc}"}
            effect = EffectObservation("failed", content) if is_write else None
            return OperationResult("failed", content, effect=effect, cleanup="not_started")
        if len(stdin_bytes) > MAX_REQUEST_BYTES:
            content = {"code": "input_limit", "message": f"Request exceeds {MAX_REQUEST_BYTES} bytes."}
            effect = EffectObservation("failed", content) if is_write else None
            return OperationResult("limit", content, effect=effect, cleanup="not_started")

        return stdin_bytes

    def _profile(self, operation: WorkspaceOperation, workspace_path: Path, image_id: str) -> ContainerProfile:
        uid = os.getuid()
        gid = os.getgid()
        user_spec = f"{uid}:{gid}" if uid > 0 and gid > 0 else DEFAULT_CONTAINER_USER

        extra_env: list[tuple[str, str]] = [("PYTHONDONTWRITEBYTECODE", "1")]
        if operation == "shell_run" and self._shell == "pwsh":
            extra_env.extend([("POWERSHELL_TELEMETRY_OPTOUT", "1"), ("NO_COLOR", "1")])
        argv: tuple[str, ...] = (
            ("python3", "-I", SHELL_HELPER_PATH, self._shell)
            if operation == "shell_run"
            else ("python3", "-I", FS_HELPER_PATH)
        )
        mode: Literal["workspace_read", "workspace_write"] = (
            "workspace_write" if operation == "file_replace" else "workspace_read"
        )

        return ContainerProfile(
            image_id=image_id,
            mode=mode,
            argv=argv,
            user=user_spec,
            workspace=workspace_path,
            extra_env=tuple(extra_env),
        )
