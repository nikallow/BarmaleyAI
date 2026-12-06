import asyncio
import shutil
from pathlib import Path
from typing import Literal
from uuid import uuid4

import pytest

from assistant.domain.identity import Authorization, Scope
from assistant.domain.json import Object
from assistant.domain.time import Deadline
from assistant.domain.tools import KnownEffectStatus, WorkspaceRequest
from assistant.infrastructure.docker.runtime import (
    SANDBOX_LABEL,
    WORKSPACE_CONTAINER_PREFIX,
    ContainerLimits,
    DockerContainerRuntime,
    run_bounded_docker_command,
    sanitized_docker_env,
)
from assistant.infrastructure.docker.workspace import DockerWorkspaceBackend


async def _list_sbx_containers(*, running_only: bool = False) -> list[str]:
    docker_bin = shutil.which("docker")
    assert docker_bin is not None

    cmd = [docker_bin, "ps"]
    if not running_only:
        cmd.append("--all")
    cmd.extend(["--filter", f"label={SANDBOX_LABEL}", "--format", "{{.Names}}"])

    rc, out, _, timed_out = await run_bounded_docker_command(
        cmd, deadline=Deadline.after(15), env=sanitized_docker_env()
    )

    assert not timed_out
    assert rc == 0

    return [line.strip() for line in out.splitlines() if line.strip().startswith(WORKSPACE_CONTAINER_PREFIX)]


def _scope(workspace_id: str) -> Scope:
    auth = Authorization(workspace_id, frozenset({"file.write", "shell.execute"}), "1", "1")
    return Scope("owner-1", uuid4(), 1, auth)


@pytest.mark.docker
def test_workspace_file_operations_and_observer(tmp_path: Path, sandbox_image: str) -> None:
    tmp_path.chmod(0o755)
    sample = tmp_path / "notes.txt"
    sample.write_text("alpha\nbeta\n", encoding="utf-8")
    scope = _scope("ws")

    observed: list[tuple[KnownEffectStatus, Object]] = []

    async def observe(status: KnownEffectStatus, result: Object) -> None:
        await asyncio.sleep(0)
        observed.append((status, result))

    async def _run() -> None:
        backend = DockerWorkspaceBackend({"ws": tmp_path}, image=sandbox_image)
        await backend.verify_ready(deadline=Deadline.after(15))

        assert backend.available is True

        tree_res = await backend.execute(
            scope,
            WorkspaceRequest("file_tree", {"path": ".", "max_depth": 4, "max_entries": 100}),
            deadline=Deadline.after(15),
        )

        assert tree_res.status == "ok"
        assert tree_res.cleanup == "confirmed"

        read_res = await backend.execute(
            scope,
            WorkspaceRequest("file_read", {"path": "notes.txt", "start_line": 1, "max_lines": 50, "max_bytes": 4096}),
            deadline=Deadline.after(15),
        )

        assert read_res.status == "ok"
        assert read_res.content["content"] == "alpha\nbeta\n"
        version = read_res.content["version"]
        assert isinstance(version, str)

        rep_res = await backend.execute(
            scope,
            WorkspaceRequest(
                "file_replace",
                {
                    "path": "notes.txt",
                    "expected_version": version,
                    "old_text": "beta",
                    "new_text": "gamma",
                    "replace_all": False,
                },
            ),
            deadline=Deadline.after(15),
            observe=observe,
        )

        assert rep_res.status == "ok"
        assert rep_res.cleanup == "confirmed"
        assert rep_res.effect is not None
        assert rep_res.effect.status == "succeeded"

    asyncio.run(_run())

    assert sample.read_text(encoding="utf-8") == "alpha\ngamma\n"
    assert len(observed) == 1
    assert observed[0][0] == "succeeded"


@pytest.mark.docker
def test_workspace_shell_bash_and_pwsh_readonly_isolation(tmp_path: Path, sandbox_image: str) -> None:
    tmp_path.chmod(0o755)
    (tmp_path / "data.txt").write_text("readonly-ok\n", encoding="utf-8")
    scope = _scope("ws")

    async def _run() -> None:
        profiles: tuple[tuple[Literal["bash", "pwsh"], str], ...] = (
            ("bash", "cat /workspace/data.txt && touch /workspace/should_fail 2>&1 || true"),
            ("pwsh", "Get-Content /workspace/data.txt; New-Item /workspace/should_fail -ErrorAction SilentlyContinue"),
        )

        for shell, script in profiles:
            backend = DockerWorkspaceBackend({"ws": tmp_path}, image=sandbox_image, shell=shell)
            await backend.verify_ready(deadline=Deadline.after(15))

            res = await backend.execute(
                scope, WorkspaceRequest("shell_run", {"script": script}), deadline=Deadline.after(20)
            )

            assert res.cleanup == "confirmed"
            stdout = res.content.get("stdout")
            assert isinstance(stdout, str)
            assert "readonly-ok" in stdout
            assert not (tmp_path / "should_fail").exists()

    asyncio.run(_run())


@pytest.mark.docker
def test_workspace_shell_timeout_and_output_limit(tmp_path: Path, sandbox_image: str) -> None:
    tmp_path.chmod(0o755)
    scope = _scope("ws")

    async def _run() -> None:
        runtime = DockerContainerRuntime(limits=ContainerLimits(operation_timeout=2.0, cleanup_timeout=4.0))
        backend = DockerWorkspaceBackend({"ws": tmp_path}, image=sandbox_image, max_output_bytes=1024, runtime=runtime)
        await backend.verify_ready(deadline=Deadline.after(15))

        timeout_res = await backend.execute(
            scope, WorkspaceRequest("shell_run", {"script": "sleep 10"}), deadline=Deadline.after(2.0)
        )

        assert timeout_res.status == "failed"
        assert timeout_res.content.get("code") == "timeout"
        assert timeout_res.cleanup == "confirmed"

        limit_res = await backend.execute(
            scope,
            WorkspaceRequest("shell_run", {"script": "python3 -c 'print(\"x\" * 10000)'"}),
            deadline=Deadline.after(10.0),
        )

        assert limit_res.status == "limit"
        assert limit_res.truncated is True
        assert limit_res.cleanup == "confirmed"

    asyncio.run(_run())


@pytest.mark.docker
def test_workspace_cancel_oom_immutable_image_and_cleanup_block(tmp_path: Path, sandbox_image: str) -> None:
    ws = tmp_path / "ws"
    ws.mkdir()
    ws.chmod(0o755)
    scope = _scope("ws")

    async def _run_oom_and_cancel() -> None:
        runtime = DockerContainerRuntime(limits=ContainerLimits(operation_timeout=10.0, cleanup_timeout=4.0))
        backend = DockerWorkspaceBackend({"ws": ws}, image=sandbox_image, runtime=runtime)
        image_id = await backend.verify_ready(deadline=Deadline.after(15))

        assert image_id.startswith("sha256:")
        assert backend.image_id == image_id

        # OOM limit enforcement
        oom_res = await backend.execute(
            scope,
            WorkspaceRequest("shell_run", {"script": "exec python3 -c 'bytearray(300 * 1024 * 1024)'"}),
            deadline=Deadline.after(15.0),
        )

        assert oom_res.status == "limit"
        assert oom_res.truncated is False
        assert oom_res.content.get("code") == "resource_limit"
        assert oom_res.cleanup == "confirmed"

        # Active cancellation stops and removes the real container
        task = asyncio.create_task(
            backend.execute(scope, WorkspaceRequest("shell_run", {"script": "sleep 10"}), deadline=Deadline.after(10.0))
        )
        for _ in range(250):
            if await _list_sbx_containers(running_only=True):
                break
            await asyncio.sleep(0.02)

        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        assert runtime.is_blocked is False
        assert await _list_sbx_containers() == []

    asyncio.run(_run_oom_and_cancel())

    # Real container with simulated unconfirmed cleanup blocks subsequent executions
    real_docker = shutil.which("docker")
    assert real_docker is not None

    wrapper = tmp_path / "docker_block_rm"
    recorded_name = tmp_path / "sbx_container_name"
    wrapper.write_text(
        f"""#!/usr/bin/env python3
import os, sys
from pathlib import Path
args = sys.argv[1:]
cmd_idx = 1 if args and args[0].startswith("--host=") else 0
cmd = args[cmd_idx] if len(args) > cmd_idx else ""
if cmd == "create":
    for arg in args:
        if arg.startswith("--name="):
            Path({str(recorded_name)!r}).write_text(arg.removeprefix("--name="), encoding="utf-8")
if cmd == "rm":
    sys.stderr.write("simulated cleanup failure\\n")
    raise SystemExit(1)
if cmd == "inspect" and "{{{{.Id}}}}" in args:
    sys.stderr.write("simulated inspect failure\\n")
    raise SystemExit(1)
os.execv({real_docker!r}, [{real_docker!r}, *args])
""",
        encoding="utf-8",
    )
    wrapper.chmod(0o700)
    blocked_runtime = DockerContainerRuntime(
        docker_bin=str(wrapper), limits=ContainerLimits(operation_timeout=10.0, cleanup_timeout=0.5)
    )
    blocked_backend = DockerWorkspaceBackend({"ws": ws}, image=sandbox_image, runtime=blocked_runtime)

    async def _run_blocked() -> None:
        try:
            await blocked_backend.verify_ready(deadline=Deadline.after(15))
            res1 = await blocked_backend.execute(
                scope, WorkspaceRequest("shell_run", {"script": "echo ok"}), deadline=Deadline.after(10)
            )

            assert res1.cleanup == "unconfirmed"
            assert blocked_runtime.is_blocked is True

            res2 = await blocked_backend.execute(
                scope, WorkspaceRequest("shell_run", {"script": "echo ok"}), deadline=Deadline.after(10)
            )

            assert res2.status == "unavailable"
            assert res2.cleanup == "not_started"
        finally:
            if recorded_name.exists():
                leftover = recorded_name.read_text(encoding="utf-8").strip()
                if leftover:
                    await run_bounded_docker_command(
                        [real_docker, "rm", "--force", "--volumes", leftover],
                        deadline=Deadline.after(15),
                        env=sanitized_docker_env(),
                    )

        assert await _list_sbx_containers() == []

    asyncio.run(_run_blocked())
