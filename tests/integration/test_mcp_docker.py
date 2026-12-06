import asyncio
import os
import shutil
from pathlib import Path

import pytest
from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client

from assistant.domain.errors import FatalExecutionError, UnavailableError
from assistant.domain.time import Deadline
from assistant.infrastructure.docker.mcp import DEFAULT_ALLOWED_TOOLS, DockerMCPRuntime, load_mcp_image
from assistant.infrastructure.docker.runtime import (
    MCP_CONTAINER_PREFIX,
    SANDBOX_LABEL,
    ContainerLimits,
    run_bounded_docker_command,
    sanitized_docker_env,
)


async def _list_mcp_containers() -> list[str]:
    docker_bin = shutil.which("docker")
    assert docker_bin is not None

    rc, out, _, timed_out = await run_bounded_docker_command(
        [docker_bin, "ps", "--all", "--filter", f"label={SANDBOX_LABEL}", "--format", "{{.Names}}"],
        deadline=Deadline.after(15),
        env=sanitized_docker_env(),
    )

    assert not timed_out
    assert rc == 0

    return [line.strip() for line in out.splitlines() if line.strip().startswith(MCP_CONTAINER_PREFIX)]


@pytest.mark.docker
def test_mcp_docker_stdio_echo_and_cleanup() -> None:
    image = load_mcp_image(os.environ)

    async def _run() -> None:
        runtime = DockerMCPRuntime()
        profile = await runtime.verify_ready(
            image=image, allowed_tools=DEFAULT_ALLOWED_TOOLS, deadline=Deadline.after(20)
        )

        async with runtime.prepare(profile, deadline=Deadline.after(20)) as spec:
            params = StdioServerParameters(command=spec.argv[0], args=list(spec.argv[1:]), env=spec.env)
            async with (
                stdio_client(params) as (read_stream, write_stream),
                ClientSession(read_stream, write_stream) as session,
            ):
                await session.initialize()
                tools_result = await session.list_tools()
                names = {tool.name for tool in tools_result.tools}

                assert "echo" in names

                call_result = await session.call_tool("echo", {"message": "ping-barmaley"})

                assert not call_result.is_error
                assert any("ping-barmaley" in str(item) for item in call_result.content)

        assert runtime.is_blocked is False
        assert await _list_mcp_containers() == []

    asyncio.run(_run())


@pytest.mark.docker
def test_mcp_docker_cancel_and_startup_interrupt(tmp_path: Path) -> None:
    image = load_mcp_image(os.environ)
    real_docker = shutil.which("docker")
    assert real_docker is not None

    async def _run_cancel() -> None:
        runtime = DockerMCPRuntime()
        profile = await runtime.verify_ready(
            image=image, allowed_tools=DEFAULT_ALLOWED_TOOLS, deadline=Deadline.after(20)
        )
        ready = asyncio.Event()

        async def _session_task() -> None:
            async with runtime.prepare(profile, deadline=Deadline.after(20)) as spec:
                params = StdioServerParameters(command=spec.argv[0], args=list(spec.argv[1:]), env=spec.env)
                async with (
                    stdio_client(params) as (read_stream, write_stream),
                    ClientSession(read_stream, write_stream) as session,
                ):
                    await session.initialize()
                    ready.set()
                    await asyncio.sleep(10)

        task = asyncio.create_task(_session_task())
        await asyncio.wait_for(ready.wait(), timeout=15.0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        assert runtime.is_blocked is False
        assert await _list_mcp_containers() == []

    asyncio.run(_run_cancel())

    interrupt_marker = tmp_path / "mcp_created_marker"
    interrupt_wrapper = tmp_path / "docker_mcp_interrupt"
    interrupt_wrapper.write_text(
        f"""#!/usr/bin/env python3
import os, subprocess, sys, time
from pathlib import Path
args = sys.argv[1:]
cmd_idx = 1 if args and args[0].startswith("--host=") else 0
if len(args) > cmd_idx and args[cmd_idx] == "create":
    proc = subprocess.run([{real_docker!r}, *args], capture_output=True, text=True)
    Path({str(interrupt_marker)!r}).write_text("created", encoding="utf-8")
    time.sleep(5.0)
    sys.stdout.write(proc.stdout)
    sys.stderr.write(proc.stderr)
    raise SystemExit(proc.returncode)
os.execv({real_docker!r}, [{real_docker!r}, *args])
""",
        encoding="utf-8",
    )
    interrupt_wrapper.chmod(0o700)

    interrupt_runtime = DockerMCPRuntime(docker_bin=str(interrupt_wrapper))

    async def _run_startup_interrupt() -> None:
        profile = await interrupt_runtime.verify_ready(
            image=image, allowed_tools=DEFAULT_ALLOWED_TOOLS, deadline=Deadline.after(20)
        )

        async def _enter() -> None:
            async with interrupt_runtime.prepare(profile, deadline=Deadline.after(15)):
                pass

        task = asyncio.create_task(_enter())
        for _ in range(500):
            if interrupt_marker.exists():
                break
            await asyncio.sleep(0.02)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        assert await _list_mcp_containers() == []
        assert interrupt_runtime.is_blocked is False

    asyncio.run(_run_startup_interrupt())


@pytest.mark.docker
def test_mcp_docker_unconfirmed_cleanup_blocks_runtime(tmp_path: Path) -> None:
    image = load_mcp_image(os.environ)
    real_docker = shutil.which("docker")
    assert real_docker is not None

    wrapper = tmp_path / "docker_mcp_block"
    recorded_name = tmp_path / "mcp_container_name"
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
    sys.stderr.write("simulated mcp rm failure\\n")
    raise SystemExit(1)
if cmd == "inspect" and "{{{{.Id}}}}" in args:
    sys.stderr.write("simulated mcp inspect failure\\n")
    raise SystemExit(1)
os.execv({real_docker!r}, [{real_docker!r}, *args])
""",
        encoding="utf-8",
    )
    wrapper.chmod(0o700)

    blocked_runtime = DockerMCPRuntime(
        docker_bin=str(wrapper),
        limits=ContainerLimits(operation_timeout=20.0, cleanup_timeout=0.5),
    )

    async def _invoke_echo(profile_obj: object) -> None:
        assert isinstance(profile_obj, type(blocked_runtime.approved_profile))
        assert profile_obj is not None

        async with blocked_runtime.prepare(profile_obj, deadline=Deadline.after(20)) as spec:
            params = StdioServerParameters(command=spec.argv[0], args=list(spec.argv[1:]), env=spec.env)
            async with (
                stdio_client(params) as (read_stream, write_stream),
                ClientSession(read_stream, write_stream) as session,
            ):
                await session.initialize()
                res = await session.call_tool("echo", {"message": "ok"})

                assert not res.is_error

    async def _enter_blocked(profile_obj: object) -> None:
        assert isinstance(profile_obj, type(blocked_runtime.approved_profile))
        assert profile_obj is not None

        async with blocked_runtime.prepare(profile_obj, deadline=Deadline.after(10)):
            pass

    async def _run_blocked() -> None:
        try:
            profile = await blocked_runtime.verify_ready(
                image=image, allowed_tools=DEFAULT_ALLOWED_TOOLS, deadline=Deadline.after(20)
            )

            with pytest.raises(FatalExecutionError, match="Cleanup unconfirmed"):
                await _invoke_echo(profile)

            assert blocked_runtime.is_blocked is True

            with pytest.raises(UnavailableError, match="Cleanup unconfirmed"):
                await _enter_blocked(profile)
        finally:
            if recorded_name.exists():
                leftover = recorded_name.read_text(encoding="utf-8").strip()
                if leftover:
                    await run_bounded_docker_command(
                        [real_docker, "rm", "--force", "--volumes", leftover],
                        deadline=Deadline.after(15),
                        env=sanitized_docker_env(),
                    )

        assert await _list_mcp_containers() == []

    asyncio.run(_run_blocked())
