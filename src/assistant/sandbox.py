import asyncio
import json
import os
from collections.abc import Mapping
from contextlib import suppress
from pathlib import Path
from uuid import uuid4

from .types import RunResult, RunSpec, Scope

DEFAULT_IMAGE = "barmaley-sandbox:latest"
CONTAINER_WORKSPACE = "/workspace"
HELPER_PATH = "/opt/sandbox/fs_helper.py"

CPU_LIMIT = "1.0"
MEMORY_LIMIT = "256m"
PIDS_LIMIT = "64"
TMPFS_SPEC = "/tmp:rw,noexec,nosuid,nodev,size=64m"
MAX_REQUEST_BYTES = 8 * 1024 * 1024
MAX_OUTPUT_BYTES = 256 * 1024
CLEANUP_BUDGET_SECONDS = 4.0
REAP_TIMEOUT_SECONDS = 1.0

_FILE_OPERATIONS = frozenset({"file_tree", "file_read", "file_replace"})
_DOCKER_RUN_ERROR_EXIT_CODE = 125


def _csv_quote_mount_field(key: str, value: str) -> str:
    field = f"{key}={value}"
    if "," in field or '"' in field:
        return '"' + field.replace('"', '""') + '"'
    return field


def _unlink_workspace_temp(workspace_path: Path, rel_file_path: object, temp_name: str) -> None:
    """Remove an invocation-specific temp file safely inside workspace_path without following symlinks."""
    if not isinstance(rel_file_path, str) or "\0" in rel_file_path or "\\" in rel_file_path:
        return
    if rel_file_path.startswith("/") or rel_file_path.startswith("~"):
        return

    parts = [part for part in rel_file_path.split("/") if part not in ("", ".")]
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


class DockerSandboxRunner:
    """Execute sandboxed file operations in temporary single-use Docker containers."""

    def __init__(
        self,
        workspaces: Mapping[str, str | Path],
        *,
        image: str = DEFAULT_IMAGE,
        docker_bin: str = "docker",
        max_output_bytes: int = MAX_OUTPUT_BYTES,
    ) -> None:
        if not image.strip():
            raise ValueError("Sandbox image must be non-empty.")
        if not docker_bin.strip():
            raise ValueError("Docker binary path must be non-empty.")
        if max_output_bytes <= 0:
            raise ValueError("max_output_bytes must be positive.")

        resolved: dict[str, Path] = {}
        for workspace_id, raw_path in workspaces.items():
            if not workspace_id.strip() or "\0" in workspace_id:
                raise ValueError("Workspace IDs must be non-empty text.")
            resolved[workspace_id] = Path(raw_path).resolve()

        self._workspaces = resolved
        self._image = image
        self._docker_bin = docker_bin
        self._max_output_bytes = max_output_bytes

    async def execute(self, scope: Scope, request: RunSpec, *, deadline: float) -> RunResult:
        if scope.target_os != "linux":
            return RunResult(
                target_os=scope.target_os,
                outcome="unavailable",
                exit_code=None,
                stdout="",
                stderr=f"Linux Docker sandbox does not support target OS {scope.target_os!r}.",
            )

        if request.operation not in _FILE_OPERATIONS:
            return RunResult(
                target_os=scope.target_os,
                outcome="runner_error",
                exit_code=None,
                stdout="",
                stderr=f"Unsupported sandbox operation: {request.operation}.",
            )

        workspace_path = self._workspaces.get(scope.workspace)
        if workspace_path is None or not workspace_path.is_dir():
            return RunResult(
                target_os=scope.target_os,
                outcome="unavailable",
                exit_code=None,
                stdout="",
                stderr=f"Workspace {scope.workspace!r} is not configured or does not exist.",
            )

        loop = asyncio.get_running_loop()
        if loop.time() >= deadline:
            return RunResult(
                target_os=scope.target_os,
                outcome="timeout",
                exit_code=None,
                stdout="",
                stderr="Execution deadline already expired.",
            )

        container_name = f"barmaley-sbx-{uuid4().hex}"
        writable = request.operation == "file_replace"
        temp_name = f".barmaley_tmp_{container_name}" if writable else None

        envelope: dict[str, object] = {"operation": request.operation, "payload": request.payload}
        if temp_name is not None:
            envelope["temp_name"] = temp_name

        try:
            stdin_bytes = json.dumps(envelope, ensure_ascii=False).encode("utf-8")
        except (TypeError, ValueError) as exc:
            return RunResult(
                target_os=scope.target_os,
                outcome="runner_error",
                exit_code=None,
                stdout="",
                stderr=f"Failed to serialize request payload: {exc}",
            )

        if len(stdin_bytes) > MAX_REQUEST_BYTES:
            return RunResult(
                target_os=scope.target_os,
                outcome="limit",
                exit_code=None,
                stdout="",
                stderr=f"Request payload exceeds maximum wire size of {MAX_REQUEST_BYTES} bytes.",
            )

        # Recheck deadline after serialization so a container is never spawned past the deadline.
        if loop.time() >= deadline:
            return RunResult(
                target_os=scope.target_os,
                outcome="timeout",
                exit_code=None,
                stdout="",
                stderr="Execution deadline already expired.",
            )

        cmd = self._build_docker_command(container_name, workspace_path, writable=writable)
        proc: asyncio.subprocess.Process | None = None
        spawn_attempted = False
        stdout_buf = bytearray()
        stderr_buf = bytearray()
        limit_event = asyncio.Event()
        timed_out = False
        limit_hit = False
        exit_code: int | None = None
        cleanup_temp = False

        try:
            spawn_attempted = True
            try:
                async with asyncio.timeout_at(deadline):
                    proc = await asyncio.create_subprocess_exec(
                        *cmd,
                        stdin=asyncio.subprocess.PIPE,
                        stdout=asyncio.subprocess.PIPE,
                        stderr=asyncio.subprocess.PIPE,
                    )
            except TimeoutError:
                cleanup_temp = True
                return RunResult(
                    target_os=scope.target_os,
                    outcome="timeout",
                    exit_code=None,
                    stdout="",
                    stderr="Timed out starting Docker CLI.",
                )
            except FileNotFoundError:
                spawn_attempted = False
                return RunResult(
                    target_os=scope.target_os,
                    outcome="unavailable",
                    exit_code=None,
                    stdout="",
                    stderr=f"Docker CLI not found: {self._docker_bin}",
                )
            except OSError as exc:
                spawn_attempted = False
                return RunResult(
                    target_os=scope.target_os,
                    outcome="runner_error",
                    exit_code=None,
                    stdout="",
                    stderr=f"Failed to start Docker CLI: {exc}",
                )

            assert proc.stdin is not None
            assert proc.stdout is not None
            assert proc.stderr is not None
            stdin = proc.stdin
            stdout = proc.stdout
            stderr = proc.stderr

            async def _run_all() -> int:
                await asyncio.gather(
                    self._write_stdin(stdin, stdin_bytes),
                    self._read_stream(stdout, stdout_buf, limit_event),
                    self._read_stream(stderr, stderr_buf, limit_event),
                )
                return await proc.wait()

            run_task: asyncio.Task[object] = asyncio.create_task(_run_all())
            limit_task: asyncio.Task[object] = asyncio.create_task(limit_event.wait())

            try:
                if loop.time() >= deadline:
                    timed_out = True
                else:
                    async with asyncio.timeout_at(deadline):
                        done, _ = await asyncio.wait({run_task, limit_task}, return_when=asyncio.FIRST_COMPLETED)
                        if limit_task in done and not run_task.done():
                            limit_hit = True
                        else:
                            result = await run_task
                            assert isinstance(result, int)
                            exit_code = result
            except TimeoutError:
                timed_out = True
            finally:
                for task in (limit_task, run_task):
                    if not task.done():
                        task.cancel()
                await asyncio.gather(limit_task, run_task, return_exceptions=True)

            if timed_out or limit_hit or limit_event.is_set():
                cleanup_temp = True
        except BaseException:
            cleanup_temp = True
            raise
        finally:
            if spawn_attempted:

                async def _finalize() -> None:
                    await self._cleanup(proc, container_name)
                    if cleanup_temp and temp_name is not None:
                        _unlink_workspace_temp(workspace_path, request.payload.get("path"), temp_name)

                cleanup_task = asyncio.create_task(_finalize())
                cancelled_during_cleanup = False
                while not cleanup_task.done():
                    try:
                        await asyncio.shield(cleanup_task)
                    except asyncio.CancelledError:
                        cancelled_during_cleanup = True
                if cancelled_during_cleanup:
                    raise asyncio.CancelledError

        stdout_text = stdout_buf.decode("utf-8", errors="replace")
        stderr_text = stderr_buf.decode("utf-8", errors="replace")

        if limit_hit or limit_event.is_set():
            return RunResult(
                target_os=scope.target_os,
                outcome="limit",
                exit_code=None,
                stdout=stdout_text,
                stderr=stderr_text or "Container output exceeded limit.",
                truncated=True,
            )

        if timed_out:
            return RunResult(
                target_os=scope.target_os,
                outcome="timeout",
                exit_code=None,
                stdout=stdout_text,
                stderr=stderr_text or "Container execution timed out.",
                truncated=False,
            )

        if exit_code == _DOCKER_RUN_ERROR_EXIT_CODE:
            return RunResult(
                target_os=scope.target_os,
                outcome="unavailable",
                exit_code=exit_code,
                stdout=stdout_text,
                stderr=stderr_text,
                truncated=False,
            )

        return RunResult(
            target_os=scope.target_os,
            outcome="exited",
            exit_code=exit_code,
            stdout=stdout_text,
            stderr=stderr_text,
            truncated=False,
        )

    def _build_docker_command(self, container_name: str, workspace_path: Path, *, writable: bool) -> list[str]:
        uid = os.getuid()
        gid = os.getgid()
        user_spec = f"{uid}:{gid}" if uid != 0 and gid != 0 else "1000:1000"

        src_field = _csv_quote_mount_field("src", str(workspace_path))
        mount_spec = f"type=bind,{src_field},dst={CONTAINER_WORKSPACE}"
        if not writable:
            mount_spec += ",readonly"

        return [
            self._docker_bin,
            "run",
            "--rm",
            "--interactive",
            "--init",
            f"--name={container_name}",
            "--network=none",
            f"--user={user_spec}",
            "--read-only",
            "--cap-drop=ALL",
            "--security-opt=no-new-privileges:true",
            f"--cpus={CPU_LIMIT}",
            f"--memory={MEMORY_LIMIT}",
            f"--memory-swap={MEMORY_LIMIT}",
            f"--pids-limit={PIDS_LIMIT}",
            f"--tmpfs={TMPFS_SPEC}",
            f"--mount={mount_spec}",
            "--workdir",
            CONTAINER_WORKSPACE,
            "-e",
            "HOME=/tmp",
            "-e",
            "TMPDIR=/tmp",
            "-e",
            "PYTHONDONTWRITEBYTECODE=1",
            self._image,
            "python3",
            "-I",
            HELPER_PATH,
        ]

    @staticmethod
    async def _write_stdin(stdin: asyncio.StreamWriter, data: bytes) -> None:
        try:
            stdin.write(data)
            await stdin.drain()
        except BrokenPipeError, ConnectionResetError:
            pass
        finally:
            stdin.close()
            with suppress(BrokenPipeError, ConnectionResetError, OSError):
                await stdin.wait_closed()

    async def _read_stream(
        self,
        stream: asyncio.StreamReader,
        buf: bytearray,
        limit_event: asyncio.Event,
    ) -> None:
        while True:
            chunk = await stream.read(8192)
            if not chunk:
                return
            remaining = self._max_output_bytes - len(buf)
            if len(chunk) > remaining:
                if remaining > 0:
                    buf.extend(chunk[:remaining])
                limit_event.set()
                return
            buf.extend(chunk)

    @staticmethod
    async def _kill_and_reap(proc: asyncio.subprocess.Process, *, timeout: float = REAP_TIMEOUT_SECONDS) -> None:
        if proc.returncode is None:
            with suppress(ProcessLookupError):
                proc.kill()
            if timeout > 0:
                with suppress(TimeoutError, ProcessLookupError):
                    async with asyncio.timeout(timeout):
                        await proc.wait()

    async def _cleanup(self, proc: asyncio.subprocess.Process | None, container_name: str) -> None:
        loop = asyncio.get_running_loop()
        cleanup_deadline = loop.time() + CLEANUP_BUDGET_SECONDS

        killed = proc is None or proc.returncode is None
        if proc is not None and proc.returncode is None:
            reap_budget = min(REAP_TIMEOUT_SECONDS, max(0.0, cleanup_deadline - loop.time()))
            await self._kill_and_reap(proc, timeout=reap_budget)

        removed = await self._remove_container(container_name, cleanup_deadline)
        if killed and not removed:
            # If docker run was interrupted while container creation was still in flight,
            # retry within the shared cleanup budget so a newly created container is not left behind.
            for delay in (0.1, 0.25, 0.5):
                remaining = cleanup_deadline - loop.time()
                if remaining <= 0:
                    break
                await asyncio.sleep(min(delay, remaining))
                if await self._remove_container(container_name, cleanup_deadline):
                    break

    async def _remove_container(self, container_name: str, cleanup_deadline: float) -> bool:
        loop = asyncio.get_running_loop()
        if loop.time() >= cleanup_deadline:
            return False

        try:
            async with asyncio.timeout_at(cleanup_deadline):
                rm_proc = await asyncio.create_subprocess_exec(
                    self._docker_bin,
                    "rm",
                    "--force",
                    container_name,
                    stdin=asyncio.subprocess.DEVNULL,
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.DEVNULL,
                )
        except TimeoutError, OSError:
            return False

        try:
            if loop.time() >= cleanup_deadline:
                raise TimeoutError
            async with asyncio.timeout_at(cleanup_deadline):
                stdout, _ = await rm_proc.communicate()
                return rm_proc.returncode == 0 and bool(stdout.strip())
        except TimeoutError:
            await self._kill_and_reap(rm_proc)
            return False
        except BaseException:
            await self._kill_and_reap(rm_proc)
            raise
