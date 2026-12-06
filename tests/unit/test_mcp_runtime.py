import asyncio
import json
from pathlib import Path

import pytest

from assistant.domain.errors import FatalExecutionError, UnavailableError
from assistant.domain.time import Deadline
from assistant.infrastructure.docker.mcp import (
    DEFAULT_ALLOWED_TOOLS,
    DEFAULT_MCP_IMAGE,
    DockerMCPRuntime,
    ServerProfile,
    load_mcp_image,
)
from assistant.infrastructure.docker.runtime import PROXY_ENV_VARS, SANDBOX_LABEL, ContainerLimits

_IMAGE_A = "sha256:" + ("a" * 64)
_IMAGE_B = "sha256:" + ("b" * 64)


def _write_docker_stub(tmp_path: Path, name: str, body: str) -> tuple[Path, Path]:
    log_path = tmp_path / f"{name}.jsonl"
    script = tmp_path / name
    script.write_text(
        f"""#!/usr/bin/env python3
import json, os, sys, time
from pathlib import Path

LOG = Path({str(log_path)!r})
args = sys.argv[1:]
with LOG.open("a", encoding="utf-8") as fh:
    fh.write(json.dumps({{"argv": args, "env": dict(os.environ)}}) + "\\n")
cmd_idx = 1 if args and args[0].startswith("--host=") else 0
cmd = args[cmd_idx] if len(args) > cmd_idx else ""
"""
        + body,
        encoding="utf-8",
    )
    script.chmod(0o700)
    return script, log_path


def test_load_mcp_image_validation() -> None:
    assert load_mcp_image({}) == DEFAULT_MCP_IMAGE
    assert load_mcp_image({"ASSISTANT_MCP_IMAGE": "mcp/custom:1.0"}) == "mcp/custom:1.0"
    for bad in ("", "  ", " --bad-flag", "mcp/everything latest", "mcp/everything\0"):
        with pytest.raises(ValueError, match="ASSISTANT_MCP_IMAGE"):
            load_mcp_image({"ASSISTANT_MCP_IMAGE": bad})


def test_mcp_runtime_rejects_root_or_invalid_user() -> None:
    for invalid_user in ("0:0", "0:1000", "1000:0", "root:root", "1000"):
        with pytest.raises(ValueError, match="non-root"):
            DockerMCPRuntime(container_user=invalid_user)


def test_mcp_runtime_prepare_requires_verify_ready() -> None:
    runtime = DockerMCPRuntime()
    profile = ServerProfile("everything", _IMAGE_A, DEFAULT_ALLOWED_TOOLS)

    async def _run() -> None:
        async with runtime.prepare(profile, deadline=Deadline.after(5)):
            pass

    with pytest.raises(UnavailableError, match="not initialized"):
        asyncio.run(_run())


def test_mcp_config_profile_binding_and_volume_rejection(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("DOCKER_HOST", raising=False)
    monkeypatch.delenv("DOCKER_CONTEXT", raising=False)

    # Reject image declaring Docker volumes.
    vol_docker, _ = _write_docker_stub(
        tmp_path,
        "docker_volumes",
        f"""
if cmd == "context":
    print("unix:///var/run/docker.sock")
elif cmd == "image":
    print({_IMAGE_A!r})
    print(json.dumps({{"Volumes": {{"/data": {{}}}}}}))
""",
    )
    vol_runtime = DockerMCPRuntime(docker_bin=str(vol_docker))

    with pytest.raises(UnavailableError, match="volumes"):
        asyncio.run(vol_runtime.verify_ready(deadline=Deadline.after(5)))

    # Reject non-local DOCKER_HOST.
    with monkeypatch.context() as patch:
        patch.setenv("DOCKER_HOST", "tcp://127.0.0.1:2375")

        with pytest.raises(UnavailableError, match=r"unix://"):
            asyncio.run(vol_runtime.verify_ready(deadline=Deadline.after(5)))


def test_mcp_pinned_socket_create_start_deadline_and_profile_mismatch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("LITELLM_API_KEY", "secret-canary")
    monkeypatch.setenv("ASSISTANT_DATABASE_URL", "postgresql://secret")
    monkeypatch.delenv("DOCKER_HOST", raising=False)
    monkeypatch.delenv("DOCKER_CONTEXT", raising=False)

    pinned_socket = "unix:///tmp/barmaley-pinned.sock"
    docker_ok, log_path = _write_docker_stub(
        tmp_path,
        "docker_ok",
        f"""
if cmd == "context":
    print({pinned_socket!r})
elif cmd == "image":
    print({_IMAGE_A!r})
    print(json.dumps({{"WorkingDir": "/app"}}))
elif cmd == "ps":
    print("barmaley-sbx-unrelated")
elif cmd == "create":
    print("cid-mcp-1")
elif cmd == "rm":
    print(args[-1])
""",
    )
    limits = ContainerLimits(operation_timeout=0.35, cleanup_timeout=0.4)
    runtime = DockerMCPRuntime(docker_bin=str(docker_ok), limits=limits)

    async def _run() -> None:
        profile = await runtime.verify_ready(deadline=Deadline.after(5))

        assert profile == ServerProfile(id="everything", image=_IMAGE_A, allowed_tools=frozenset({"echo"}))

        # Reject mismatched image, server ID, OR modified/expanded allowed_tools.
        for bad_profile in (
            ServerProfile(id="everything", image=_IMAGE_B, allowed_tools=DEFAULT_ALLOWED_TOOLS),
            ServerProfile(id="other", image=_IMAGE_A, allowed_tools=DEFAULT_ALLOWED_TOOLS),
            ServerProfile(id="everything", image=_IMAGE_A, allowed_tools=frozenset({"echo", "exec"})),
            ServerProfile(id="everything", image=_IMAGE_A, allowed_tools=frozenset()),
        ):
            with pytest.raises(UnavailableError, match="approved"):
                async with runtime.prepare(bad_profile, deadline=Deadline.after(5)):
                    pass

        # Context env changes after startup and caller mutations to spec.env must not redirect launch or cleanup.
        monkeypatch.setenv("DOCKER_CONTEXT", "evil-remote-context")
        async with runtime.prepare(profile, deadline=Deadline.after(5)) as spec:
            assert spec.argv[1] == f"--host={pinned_socket}"
            assert spec.env["DOCKER_HOST"] == pinned_socket
            assert "LITELLM_API_KEY" not in spec.env
            assert "ASSISTANT_DATABASE_URL" not in spec.env
            spec.env["DOCKER_HOST"] = "tcp://evil:2375"

        # Operation deadline inside prepare triggers TimeoutError and cleans up container.
        with pytest.raises(TimeoutError):
            async with runtime.prepare(profile, deadline=Deadline.after(0.15)):
                await asyncio.sleep(1.0)

    asyncio.run(_run())

    calls = [json.loads(line) for line in log_path.read_text(encoding="utf-8").splitlines()]
    create_calls = [c for c in calls if len(c["argv"]) > 1 and c["argv"][1] == "create"]
    rm_calls = [c for c in calls if len(c["argv"]) > 1 and c["argv"][1] == "rm"]

    assert len(create_calls) == 2
    assert len(rm_calls) == 2

    create_argv = create_calls[0]["argv"]

    assert create_argv[:4] == [f"--host={pinned_socket}", "create", "--interactive", "--init"]
    assert "--network=none" in create_argv
    assert "--read-only" in create_argv
    assert "--cap-drop=ALL" in create_argv
    assert "--security-opt=no-new-privileges:true" in create_argv
    assert "--user=1000:1000" in create_argv
    assert "--pull=never" in create_argv
    assert "--no-healthcheck" in create_argv
    assert f"--label={SANDBOX_LABEL}" in create_argv
    assert "-t" not in create_argv
    assert "--tty" not in create_argv
    assert not any(arg.startswith("--mount") or arg in {"-v", "--volume"} for arg in create_argv)
    for proxy_var in PROXY_ENV_VARS:
        assert f"{proxy_var}=" in create_argv
    assert create_argv[-1] == _IMAGE_A

    for call in (*create_calls, *rm_calls):
        assert call["env"].get("DOCKER_HOST") == pinned_socket
        assert "DOCKER_CONTEXT" not in call["env"]


def test_mcp_interrupted_create_and_leftovers_block_runtime(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("DOCKER_HOST", raising=False)
    monkeypatch.delenv("DOCKER_CONTEXT", raising=False)

    # Leftover barmaley-mcp-* container blocks verify_ready.
    leftover_docker, _ = _write_docker_stub(
        tmp_path,
        "docker_leftover",
        f"""
if cmd == "context":
    print("unix:///var/run/docker.sock")
elif cmd == "image":
    print({_IMAGE_A!r})
    print(json.dumps({{}}))
elif cmd == "ps":
    print("barmaley-mcp-leftover")
""",
    )
    left_runtime = DockerMCPRuntime(docker_bin=str(leftover_docker))

    with pytest.raises(UnavailableError, match="barmaley-mcp-leftover"):
        asyncio.run(left_runtime.verify_ready(deadline=Deadline.after(5)))

    assert left_runtime.is_blocked is True

    # Interrupted docker create must NOT accept "No such container" absence as confirmed cleanup.
    slow_create_docker, slow_log = _write_docker_stub(
        tmp_path,
        "docker_slow_create",
        f"""
if cmd == "context":
    print("unix:///var/run/docker.sock")
elif cmd == "image":
    print({_IMAGE_A!r})
    print(json.dumps({{}}))
elif cmd == "ps":
    raise SystemExit(0)
elif cmd == "create":
    time.sleep(5.0)
elif cmd == "rm":
    raise SystemExit(0)
elif cmd == "inspect":
    sys.stderr.write("Error response from daemon: No such container: " + args[-1] + "\\n")
    raise SystemExit(1)
""",
    )
    runtime_ic = DockerMCPRuntime(
        docker_bin=str(slow_create_docker),
        limits=ContainerLimits(operation_timeout=5.0, cleanup_timeout=0.35),
    )

    async def _cancel_during_create() -> None:
        profile = await runtime_ic.verify_ready(deadline=Deadline.after(5))
        before = len(slow_log.read_text(encoding="utf-8").splitlines())

        async def _enter() -> None:
            async with runtime_ic.prepare(profile, deadline=Deadline.after(5)):
                pass

        task = asyncio.create_task(_enter())
        for _ in range(200):
            if len(slow_log.read_text(encoding="utf-8").splitlines()) > before:
                break
            await asyncio.sleep(0.01)

        task.cancel()

        with pytest.raises(asyncio.CancelledError):
            await task

        assert runtime_ic.is_blocked is True

        with pytest.raises(UnavailableError):
            async with runtime_ic.prepare(profile, deadline=Deadline.after(5)):
                pass

    asyncio.run(_cancel_during_create())

    # Lost daemon response on create (non-daemon stderr) blocks if removal cannot be confirmed.
    eof_create_docker, _ = _write_docker_stub(
        tmp_path,
        "docker_eof_create",
        f"""
if cmd == "context":
    print("unix:///var/run/docker.sock")
elif cmd == "image":
    print({_IMAGE_A!r})
    print(json.dumps({{}}))
elif cmd == "ps":
    raise SystemExit(0)
elif cmd == "create":
    sys.stderr.write("unexpected EOF\\n")
    raise SystemExit(1)
elif cmd == "rm":
    raise SystemExit(0)
elif cmd == "inspect":
    sys.stderr.write("Error response from daemon: No such container: " + args[-1] + "\\n")
    raise SystemExit(1)
""",
    )
    runtime_eof = DockerMCPRuntime(
        docker_bin=str(eof_create_docker),
        limits=ContainerLimits(operation_timeout=5.0, cleanup_timeout=0.3),
    )

    async def _eof_create() -> None:
        profile = await runtime_eof.verify_ready(deadline=Deadline.after(5))

        with pytest.raises(FatalExecutionError, match="Cleanup unconfirmed"):
            async with runtime_eof.prepare(profile, deadline=Deadline.after(5)):
                pass

    asyncio.run(_eof_create())

    assert runtime_eof.is_blocked is True
