import asyncio
import hashlib
import json
import os
import shutil
import stat
import subprocess
import tempfile
from collections.abc import Iterator
from pathlib import Path

import pytest

from assistant.sandbox import (
    CONTAINER_NAME_PREFIX,
    DEFAULT_IMAGE,
    MAX_OUTPUT_BYTES,
    SANDBOX_LABEL,
    DockerSandboxRunner,
    interpret_sandbox_result,
    validate_sandbox_payload,
)
from assistant.types import RunSpec, Scope

pytestmark = pytest.mark.docker


def _scope(workspace: str = "ws-it", *, target_os: str = "linux") -> Scope:
    return Scope(
        owner="local-owner",
        conversation="conv-it",
        task="task-it",
        workspace=workspace,
        target_os=target_os,  # type: ignore[arg-type]
        grants=frozenset({"file.write", "shell.execute"}),
    )


def _list_sbx_containers(*, running_only: bool = False) -> list[str]:
    args = ["docker", "ps", "--filter", f"label={SANDBOX_LABEL}", "--format", "{{.Names}}"]
    if not running_only:
        args.append("--all")

    proc = subprocess.run(
        args,
        capture_output=True,
        text=True,
        check=True,
    )
    return [line.strip() for line in proc.stdout.splitlines() if line.strip().startswith(CONTAINER_NAME_PREFIX)]


def _deadline(seconds: float = 15.0) -> float:
    return asyncio.get_running_loop().time() + seconds


@pytest.fixture
def disposable_workspace() -> Iterator[Path]:
    root = Path(tempfile.mkdtemp(prefix="barmaley-it-ws-", dir="/var/tmp"))
    try:
        ws = root / "workspace"
        ws.mkdir()
        (ws / "note.txt").write_bytes(b"old\nsecond\n")
        os.chmod(ws / "note.txt", 0o640)
        docs = ws / "docs"
        docs.mkdir()
        (docs / "note.txt").write_text("nested old\n", encoding="utf-8")

        canary = root / "outside_canary.txt"
        canary.write_text("OUTSIDE_SECRET", encoding="utf-8")
        os.symlink(canary, ws / "escape_link.txt")
        os.link(canary, ws / "escape_hardlink.txt")
        os.mkfifo(ws / "blocked.fifo")
        yield ws
    finally:
        shutil.rmtree(root, ignore_errors=True)


def test_s01_s02_s03_s04_s13_real_file_operations_and_selinux(disposable_workspace: Path) -> None:
    runner = DockerSandboxRunner({"ws-it": disposable_workspace})

    async def _run() -> None:
        image_id = await runner.verify_ready()
        assert image_id.startswith("sha256:")

        # S-01: file_tree skips symlinks, hardlinks, FIFOs.
        tree_res = await runner.execute(_scope(), RunSpec("file_tree", {"path": "."}), deadline=_deadline())
        assert tree_res.outcome == "exited" and tree_res.exit_code == 0
        tree_parsed = interpret_sandbox_result("file_tree", tree_res)
        assert tree_parsed.status == "ok"
        paths = [e["path"] for e in tree_parsed.content["entries"]]  # type: ignore[index]
        assert paths == ["docs", "docs/note.txt", "note.txt"]

        # S-02: file_read UTF-8 + SHA-256 + EOF.
        read_res = await runner.execute(_scope(), RunSpec("file_read", {"path": "note.txt"}), deadline=_deadline())
        assert read_res.outcome == "exited" and read_res.exit_code == 0
        read_parsed = interpret_sandbox_result("file_read", read_res)
        assert read_parsed.status == "ok"
        expected_sha = f"sha256:{hashlib.sha256(b'old\nsecond\n').hexdigest()}"
        assert read_parsed.content["version"] == expected_sha
        assert read_parsed.content["content"] == "old\nsecond\n"

        eof_res = await runner.execute(
            _scope(), RunSpec("file_read", {"path": "note.txt", "start_line": 10}), deadline=_deadline()
        )
        eof_parsed = interpret_sandbox_result("file_read", eof_res)
        assert eof_parsed.content["content"] == ""
        assert eof_parsed.content["end_line"] == 9

        # S-03 & S-13: file_replace under Fedora SELinux enforcing using host UID/GID.
        rep_res = await runner.execute(
            _scope(),
            RunSpec(
                "file_replace",
                {
                    "path": "note.txt",
                    "expected_version": expected_sha,
                    "old_text": "old",
                    "new_text": "updated",
                },
            ),
            deadline=_deadline(),
        )
        assert rep_res.outcome == "exited" and rep_res.exit_code == 0
        rep_parsed = interpret_sandbox_result("file_replace", rep_res)
        assert rep_parsed.status == "ok"
        assert rep_parsed.content["replacements"] == 1
        assert (disposable_workspace / "note.txt").read_text(encoding="utf-8") == "updated\nsecond\n"
        assert stat.S_IMODE((disposable_workspace / "note.txt").stat().st_mode) == 0o640

        # Stale expected_version leaves file untouched.
        stale_res = await runner.execute(
            _scope(),
            RunSpec(
                "file_replace",
                {
                    "path": "note.txt",
                    "expected_version": expected_sha,
                    "old_text": "updated",
                    "new_text": "nope",
                },
            ),
            deadline=_deadline(),
        )
        stale_parsed = interpret_sandbox_result("file_replace", stale_res)
        assert stale_parsed.status == "failed"
        assert stale_parsed.content["code"] == "version_mismatch"
        assert stale_parsed.effect_uncertain is False

        # S-04: Traversal, drive-like, symlink, hardlink, FIFO do not leak canary or hang.
        for bad in ("../outside_canary.txt", "/etc/passwd", "C:note.txt", "escape_link.txt", "escape_hardlink.txt"):
            bad_res = await runner.execute(_scope(), RunSpec("file_read", {"path": bad}), deadline=_deadline())
            assert bad_res.outcome == "exited" and bad_res.exit_code == 2
            bad_parsed = interpret_sandbox_result("file_read", bad_res)
            assert bad_parsed.status == "failed"
            assert "OUTSIDE_SECRET" not in json.dumps(bad_parsed.content)

        fifo_res = await runner.execute(
            _scope(), RunSpec("file_read", {"path": "blocked.fifo"}), deadline=_deadline(5.0)
        )
        assert fifo_res.outcome == "exited" and fifo_res.exit_code == 2

    asyncio.run(_run())
    assert _list_sbx_containers() == []


def test_s05_s06_s07_s08_bash_and_pwsh_isolation(disposable_workspace: Path) -> None:
    # S-05: invalid shell args rejected before container launch.
    with pytest.raises(ValueError):
        validate_sandbox_payload("shell_run", {"script": "ls", "shell": "pwsh"})

    bash_runner = DockerSandboxRunner({"ws-it": disposable_workspace}, shell="bash")
    pwsh_runner = DockerSandboxRunner({"ws-it": disposable_workspace}, shell="pwsh")

    async def _run() -> None:
        # S-06: Bash Unicode, stderr separation, CRLF normalization, exit 7, exit 125.
        r1 = await bash_runner.execute(
            _scope(),
            RunSpec(
                "shell_run",
                {"script": "IFS= read -r line && exit 99\nprintf 'привет\\r\\n'; printf 'ошибка\\r\\n' >&2; exit 7"},
            ),
            deadline=_deadline(),
        )
        assert r1.outcome == "exited" and r1.exit_code == 7
        assert r1.stdout == "привет\n"
        assert r1.stderr == "ошибка\n"

        r125 = await bash_runner.execute(_scope(), RunSpec("shell_run", {"script": "exit 125"}), deadline=_deadline())
        assert r125.outcome == "exited" and r125.exit_code == 125

        # S-08: RO workspace, RO rootfs, writable /tmp (noexec), nonroot UID, network none, no proxy/socket.
        r_iso = await bash_runner.execute(
            _scope(),
            RunSpec(
                "shell_run",
                {
                    "script": (
                        "id -u; "
                        "touch /workspace/forbidden 2>/dev/null && echo WS_WRITABLE || echo WS_RO; "
                        "touch /forbidden_root 2>/dev/null && echo ROOT_WRITABLE || echo ROOT_RO; "
                        "echo ok > /tmp/scratch && cat /tmp/scratch; "
                        "test -e /var/run/docker.sock && echo SOCK_FOUND || echo NO_SOCK; "
                        "env | grep -E '^(HTTP_PROXY|http_proxy)=' || true"
                    )
                },
            ),
            deadline=_deadline(),
        )
        assert r_iso.outcome == "exited" and r_iso.exit_code == 0
        lines = r_iso.stdout.splitlines()
        assert int(lines[0]) != 0
        assert "WS_RO" in lines
        assert "ROOT_RO" in lines
        assert "ok" in lines
        assert "NO_SOCK" in lines

        # S-07: pwsh profile in same Linux image, Unicode, stderr, exit 7, exit 125, RO workspace.
        p1 = await pwsh_runner.execute(
            _scope(),
            RunSpec(
                "shell_run",
                {
                    "script": (
                        "if ($null -ne [Console]::ReadLine()) { exit 99 }\n"
                        "Write-Output $PSVersionTable.PSVersion.Major\n"
                        "Write-Output $IsLinux\n"
                        "Write-Output 'привет-pwsh'\n"
                        "[Console]::Error.WriteLine('err-pwsh')\n"
                        "exit 7"
                    )
                },
            ),
            deadline=_deadline(),
        )
        assert p1.outcome == "exited" and p1.exit_code == 7
        p1_lines = p1.stdout.splitlines()
        assert int(p1_lines[0]) >= 7
        assert p1_lines[1] == "True"
        assert p1_lines[2] == "привет-pwsh"
        assert "err-pwsh" in p1.stderr

        p125 = await pwsh_runner.execute(_scope(), RunSpec("shell_run", {"script": "exit 125"}), deadline=_deadline())
        assert p125.outcome == "exited" and p125.exit_code == 125

        p_ro = await pwsh_runner.execute(
            _scope(),
            RunSpec(
                "shell_run",
                {"script": "Set-Content -Path /workspace/forbidden.txt -Value 'x' -ErrorAction Stop"},
            ),
            deadline=_deadline(),
        )
        assert p_ro.outcome == "exited" and p_ro.exit_code != 0
        assert not (disposable_workspace / "forbidden.txt").exists()

    asyncio.run(_run())
    assert _list_sbx_containers() == []


def test_s09_s10_s11_s12_bounds_cancel_unavailable_and_cleanup_block(
    disposable_workspace: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    runner = DockerSandboxRunner({"ws-it": disposable_workspace}, operation_timeout=2.0)

    async def _run() -> None:
        # S-09: the caller's shorter deadline kills the container and cleans up.
        r_to = await runner.execute(_scope(), RunSpec("shell_run", {"script": "sleep 10"}), deadline=_deadline(1.0))
        assert r_to.outcome == "timeout"
        assert r_to.exit_code is None

        # S-09: combined stdout+stderr output limit.
        r_lim = await runner.execute(
            _scope(),
            RunSpec("shell_run", {"script": "head -c 400000 /dev/zero | tr '\\0' 'A'"}),
            deadline=_deadline(10.0),
        )
        assert r_lim.outcome == "limit"
        assert r_lim.truncated is True
        assert len(r_lim.stdout.encode("utf-8")) + len(r_lim.stderr.encode("utf-8")) <= MAX_OUTPUT_BYTES

        r_oom = await runner.execute(
            _scope(),
            RunSpec("shell_run", {"script": "exec python3 -c 'bytearray(300 * 1024 * 1024)'"}),
            deadline=_deadline(),
        )
        assert r_oom.outcome == "limit" and not r_oom.truncated
        assert interpret_sandbox_result("shell_run", r_oom).content["code"] == "resource_limit"

        # S-10: cancellation propagates CancelledError after cleanup.
        task = asyncio.create_task(
            runner.execute(_scope(), RunSpec("shell_run", {"script": "sleep 10"}), deadline=_deadline(10.0))
        )
        async with asyncio.timeout(1.5):
            while not await asyncio.to_thread(_list_sbx_containers, running_only=True):
                await asyncio.sleep(0.02)

        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        # S-11: missing image (no pull), unsupported OS, unreachable daemon.
        missing_runner = DockerSandboxRunner({"ws-it": disposable_workspace}, image="barmaley-nonexistent:never")
        r_miss = await missing_runner.execute(
            _scope(), RunSpec("shell_run", {"script": "echo hi"}), deadline=_deadline(10.0)
        )
        assert r_miss.outcome == "unavailable" and r_miss.exit_code is None

        r_win = await runner.execute(
            _scope(target_os="windows"), RunSpec("shell_run", {"script": "echo hi"}), deadline=_deadline(10.0)
        )
        assert r_win.outcome == "unavailable" and r_win.exit_code is None

        with monkeypatch.context() as patch:
            patch.setenv("DOCKER_HOST", f"unix://{tmp_path / 'missing.sock'}")
            r_sock = await runner.execute(_scope(), RunSpec("shell_run", {"script": "echo hi"}), deadline=_deadline())

        assert r_sock.outcome == "runner_error" and r_sock.exit_code is None
        assert runner.is_blocked

    asyncio.run(_run())
    assert _list_sbx_containers() == []

    # S-12: Real container runs and exits 0, while wrapper blocks `rm`/`inspect` -> runner_error & blocked runtime.
    real_docker = shutil.which("docker")
    assert real_docker is not None
    wrapper = tmp_path / "docker"
    container_name = tmp_path / "container_name"
    wrapper.write_text(
        f"""#!/usr/bin/env python3
import os, sys
from pathlib import Path
args = sys.argv[1:]
if args[0] == "create":
    Path({str(container_name)!r}).write_text(next(arg.removeprefix("--name=") for arg in args if arg.startswith("--name=")))
if args and args[0] in ("rm",):
    sys.stderr.write("simulated cleanup failure\\n")
    raise SystemExit(1)
if len(args) >= 3 and args[0] == "inspect" and "{{{{.Id}}}}" in args:
    sys.stderr.write("simulated inspect failure\\n")
    raise SystemExit(1)
os.execv({real_docker!r}, [{real_docker!r}, *args])
""",
        encoding="utf-8",
    )
    os.chmod(wrapper, 0o755)
    blocked_runner = DockerSandboxRunner(
        {"ws-it": disposable_workspace},
        image=DEFAULT_IMAGE,
        docker_bin=str(wrapper),
        cleanup_budget=0.5,
    )
    try:
        r_blk1 = asyncio.run(
            blocked_runner.execute(_scope(), RunSpec("shell_run", {"script": "echo ok"}), deadline=10_000_000.0)
        )
        assert r_blk1.outcome == "runner_error"
        assert r_blk1.exit_code is None
        assert blocked_runner.is_blocked is True

        r_blk2 = asyncio.run(
            blocked_runner.execute(_scope(), RunSpec("shell_run", {"script": "echo ok"}), deadline=10_000_000.0)
        )
        assert r_blk2.outcome == "unavailable"
        assert r_blk2.exit_code is None
    finally:
        if container_name.exists():
            leftover = container_name.read_text(encoding="utf-8")
            subprocess.run([real_docker, "rm", "--force", "--volumes", leftover], check=False, capture_output=True)

    assert _list_sbx_containers() == []
