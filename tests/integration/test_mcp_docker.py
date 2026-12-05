import asyncio
import importlib.metadata
import json
import os
import shutil
import subprocess
import tempfile
from pathlib import Path

import pytest
from mcp import Client, StdioServerParameters
from mcp.client.stdio import stdio_client
from mcp.types import CallToolResult, TextContent

from assistant.mcp_runtime import (
    MCP_CONTAINER_NAME_PREFIX,
    DockerMCPRuntime,
    MCPCleanupError,
    MCPUnavailableError,
    load_mcp_image,
)
from assistant.sandbox import SANDBOX_LABEL

pytestmark = pytest.mark.docker

_EXPECTED_EVERYTHING_PROTOCOL = "2025-03-26"


_DOCKER_CMD_TIMEOUT = 10.0


def _list_mcp_containers(*, docker_host: str | None = None, running_only: bool = False) -> list[str]:
    args = ["docker"]
    if docker_host is not None:
        args.append(f"--host={docker_host}")
    args.extend(["ps", "--filter", f"label={SANDBOX_LABEL}", "--format", "{{.Names}}"])
    if not running_only:
        args.append("--all")
    proc = subprocess.run(args, capture_output=True, text=True, check=True, timeout=_DOCKER_CMD_TIMEOUT)
    return [line.strip() for line in proc.stdout.splitlines() if line.strip().startswith(MCP_CONTAINER_NAME_PREFIX)]


def _deadline(seconds: float = 15.0) -> float:
    return asyncio.get_running_loop().time() + seconds


def test_m01_real_everything_protocol_discovery_echo_isolation_and_cleanup(
    monkeypatch: pytest.MonkeyPatch, record_property: pytest.RecordProperty
) -> None:
    monkeypatch.setenv("LITELLM_API_KEY", "mcp-secret-canary")
    image_ref = load_mcp_image()
    sdk_version = importlib.metadata.version("mcp")
    runtime = DockerMCPRuntime()

    async def _run() -> tuple[str, str, str]:
        profile = await runtime.verify_ready(image_ref)
        assert profile.id == "everything"
        assert profile.image.startswith("sha256:") and len(profile.image) == 71
        assert profile.allowed_tools == frozenset({"echo"})

        async with runtime.prepare(profile, deadline=_deadline()) as spec:
            assert "LITELLM_API_KEY" not in spec.env
            docker_host = spec.env["DOCKER_HOST"]
            assert docker_host.startswith("unix://")
            assert "DOCKER_CONTEXT" not in spec.env
            container_name = spec.argv[-1]
            assert container_name.startswith(MCP_CONTAINER_NAME_PREFIX)

            params = StdioServerParameters(command=spec.argv[0], args=list(spec.argv[1:]), env=spec.env)
            with tempfile.TemporaryFile(mode="w+") as errlog:
                async with Client(stdio_client(params, errlog=errlog)) as client:
                    protocol_version = client.protocol_version
                    assert protocol_version == _EXPECTED_EVERYTHING_PROTOCOL
                    assert client.server_info is not None

                    tools_result = await client.list_tools()
                    remote_names = {tool.name for tool in tools_result.tools}
                    assert "echo" in remote_names
                    assert len(remote_names) > 1

                    # Only allowlisted tools are exposed for MVP.
                    published = [tool for tool in tools_result.tools if tool.name in profile.allowed_tools]
                    assert [tool.name for tool in published] == ["echo"]
                    echo_schema = published[0].input_schema
                    assert echo_schema.get("type") == "object"
                    assert echo_schema.get("required") == ["message"]

                    # Verify actual container isolation while running on the pinned socket.
                    inspect_proc = await asyncio.to_thread(
                        subprocess.run,
                        ["docker", f"--host={docker_host}", "inspect", container_name],
                        capture_output=True,
                        text=True,
                        check=True,
                        timeout=_DOCKER_CMD_TIMEOUT,
                    )
                    inspected = json.loads(inspect_proc.stdout)[0]
                    assert inspected["Config"]["User"] == "1000:1000"
                    assert inspected["Config"]["Tty"] is False
                    assert inspected["Config"]["Labels"].get("barmaley.sandbox") == "true"
                    assert inspected["HostConfig"]["NetworkMode"] == "none"
                    assert inspected["HostConfig"]["ReadonlyRootfs"] is True
                    assert inspected["HostConfig"]["CapDrop"] == ["ALL"]
                    assert "no-new-privileges:true" in inspected["HostConfig"]["SecurityOpt"]
                    assert inspected["Mounts"] == []
                    container_env = dict(item.split("=", 1) for item in inspected["Config"]["Env"] if "=" in item)
                    assert "LITELLM_API_KEY" not in container_env
                    assert container_env.get("HTTP_PROXY") == ""
                    assert container_env.get("http_proxy") == ""

                    result = await client.session.call_tool("echo", {"message": "hello from barmaley"})
                    assert isinstance(result, CallToolResult)
                    assert not result.is_error
                    text_blocks = [block.text for block in result.content if isinstance(block, TextContent)]
                    assert text_blocks == ["Echo: hello from barmaley"]

                    return profile.image, protocol_version, docker_host

    image_id, protocol_version, docker_host = asyncio.run(_run())
    record_property("mcp_sdk_version", sdk_version)
    record_property("mcp_image_id", image_id)
    record_property("mcp_protocol_version", protocol_version)
    assert _list_mcp_containers(docker_host=docker_host) == []
    assert not runtime.is_blocked


def test_m03_real_active_call_timeout_cancel_startup_interrupt_and_cleanup_block(tmp_path: Path) -> None:
    image_ref = load_mcp_image()
    runtime = DockerMCPRuntime()

    async def _run() -> str:
        # Missing image fails cleanly without pulling or blocking runtime.
        with pytest.raises(MCPUnavailableError):
            await runtime.verify_ready("barmaley-mcp-missing:never")
        assert not runtime.is_blocked

        profile = await runtime.verify_ready(image_ref)
        docker_host = ""

        # Active-call timeout enforced directly by prepare()'s effective deadline (no outer caller timeout).
        timeout_progress = asyncio.Event()

        async def _on_timeout_progress(progress: float, total: float | None, message: str | None) -> None:
            timeout_progress.set()

        with pytest.raises(TimeoutError):
            async with runtime.prepare(profile, deadline=_deadline(3.0)) as spec:
                docker_host = spec.env["DOCKER_HOST"]
                params = StdioServerParameters(command=spec.argv[0], args=list(spec.argv[1:]), env=spec.env)
                with open(os.devnull, "w") as devnull:
                    async with Client(stdio_client(params, errlog=devnull)) as client:
                        await client.session.call_tool(
                            "longRunningOperation",
                            {"duration": 10, "steps": 20},
                            progress_callback=_on_timeout_progress,
                        )

        assert timeout_progress.is_set(), "Timeout fired before longRunningOperation started."
        assert _list_mcp_containers(docker_host=docker_host) == []
        assert not runtime.is_blocked

        # Active-call cancellation synchronized on observed request progress.
        cancel_progress = asyncio.Event()

        async def _on_cancel_progress(progress: float, total: float | None, message: str | None) -> None:
            cancel_progress.set()

        async def _cancel_target() -> None:
            async with runtime.prepare(profile, deadline=_deadline(15.0)) as spec:
                params = StdioServerParameters(command=spec.argv[0], args=list(spec.argv[1:]), env=spec.env)
                with open(os.devnull, "w") as devnull:
                    async with Client(stdio_client(params, errlog=devnull)) as client:
                        await client.session.call_tool(
                            "longRunningOperation",
                            {"duration": 10, "steps": 20},
                            progress_callback=_on_cancel_progress,
                        )

        task = asyncio.create_task(_cancel_target())
        await asyncio.wait_for(cancel_progress.wait(), timeout=8.0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        assert _list_mcp_containers(docker_host=docker_host) == []
        assert not runtime.is_blocked
        return docker_host

    docker_host = asyncio.run(_run())

    real_docker = shutil.which("docker")
    assert real_docker is not None

    # Startup interruption: cancel during docker create after daemon created the real container -> confirmed removal.
    interrupt_marker = tmp_path / "created_marker"
    interrupt_wrapper = tmp_path / "docker_interrupt"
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
    os.chmod(interrupt_wrapper, 0o755)
    interrupt_runtime = DockerMCPRuntime(docker_bin=str(interrupt_wrapper))

    async def _run_startup_interrupt() -> None:
        profile = await interrupt_runtime.verify_ready(image_ref)

        async def _enter() -> None:
            async with interrupt_runtime.prepare(profile, deadline=_deadline(15.0)):
                pass

        task = asyncio.create_task(_enter())
        async with asyncio.timeout(5.0):
            while not interrupt_marker.exists():
                await asyncio.sleep(0.02)

        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    asyncio.run(_run_startup_interrupt())
    assert _list_mcp_containers(docker_host=docker_host) == []
    assert not interrupt_runtime.is_blocked

    # Unconfirmed cleanup on a real container blocks subsequent MCP launches until operator reconciliation.
    wrapper = tmp_path / "docker_block"
    recorded_name = tmp_path / "container_name"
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
    os.chmod(wrapper, 0o755)
    blocked_runtime = DockerMCPRuntime(docker_bin=str(wrapper), cleanup_budget=0.5)

    async def _run_blocked() -> None:
        profile = await blocked_runtime.verify_ready(image_ref)
        with pytest.raises(MCPCleanupError):
            async with blocked_runtime.prepare(profile, deadline=_deadline()) as spec:
                params = StdioServerParameters(command=spec.argv[0], args=list(spec.argv[1:]), env=spec.env)
                with open(os.devnull, "w") as devnull:
                    async with Client(stdio_client(params, errlog=devnull)) as client:
                        res = await client.session.call_tool("echo", {"message": "ok"})
                        assert isinstance(res, CallToolResult)
                        assert not res.is_error

        assert blocked_runtime.is_blocked
        with pytest.raises(MCPUnavailableError):
            async with blocked_runtime.prepare(profile, deadline=_deadline()):
                pass

    try:
        asyncio.run(_run_blocked())
    finally:
        if recorded_name.exists():
            leftover = recorded_name.read_text(encoding="utf-8").strip()
            if leftover:
                subprocess.run(
                    [real_docker, f"--host={docker_host}", "rm", "--force", "--volumes", leftover],
                    check=False,
                    capture_output=True,
                    timeout=_DOCKER_CMD_TIMEOUT,
                )

    assert _list_mcp_containers(docker_host=docker_host) == []
