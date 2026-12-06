import asyncio
import json
from pathlib import Path
from uuid import uuid4

import pytest

from assistant.domain.errors import PersistenceError, UnavailableError
from assistant.domain.identity import Authorization, Scope
from assistant.domain.json import Object
from assistant.domain.time import Deadline
from assistant.domain.tools import EffectObservation, KnownEffectStatus, WorkspaceRequest
from assistant.infrastructure.docker.runtime import (
    CleanupResult,
    ContainerLimits,
    ContainerProfile,
    DockerContainerRuntime,
    has_nested_mounts,
    parse_container_state,
    sanitized_docker_env,
    validate_local_docker_env,
    validate_workspace_path,
)
from assistant.infrastructure.docker.workspace import (
    DockerWorkspaceBackend,
    _ExecutionReport,
    _interpret_execution,
    _observe_effect,
)

_IMAGE_SHA = "sha256:" + "a" * 64


def _make_scope(workspace_id: str = "ws-1") -> Scope:
    auth = Authorization(workspace_id, frozenset({"file.write", "shell.execute"}), "1", "1")
    return Scope("owner-1", uuid4(), 1, auth)


def _write_fake_docker(tmp_path: Path, state: dict[str, object], *, name: str = "fake_docker") -> tuple[Path, Path]:
    log_path = tmp_path / f"{name}.jsonl"
    script_path = tmp_path / name
    script_path.write_text(
        f"""#!/usr/bin/env python3
import json, os, sys, time
from pathlib import Path

STATE = {state!r}
LOG = Path({str(log_path)!r})
args = sys.argv[1:]
with LOG.open("a", encoding="utf-8") as fh:
    fh.write(json.dumps({{"argv": args, "env": dict(os.environ)}}) + "\\n")

cmd_idx = 1 if args and args[0].startswith("--host=") else 0
cmd = args[cmd_idx] if len(args) > cmd_idx else ""

if cmd == "context":
    sys.stdout.write("unix:///var/run/docker.sock\\n")
    raise SystemExit(0)

if cmd == "image":
    sys.stdout.write({_IMAGE_SHA!r} + "\\n")
    sys.stdout.write(json.dumps({{}}) + "\\n")
    raise SystemExit(0)

if cmd == "ps":
    for container_name in STATE.get("ps_names", []):
        sys.stdout.write(container_name + "\\n")
    raise SystemExit(0)

if cmd == "create":
    if STATE.get("create_delay"):
        time.sleep(float(STATE["create_delay"]))
    if STATE.get("create_rc", 0) != 0:
        sys.stderr.write(str(STATE.get("create_stderr", "create failed")) + "\\n")
        raise SystemExit(int(STATE["create_rc"]))
    sys.stdout.write("cid-123\\n")
    raise SystemExit(0)

if cmd == "start":
    if STATE.get("start_delay"):
        time.sleep(float(STATE["start_delay"]))
    flood = int(STATE.get("flood_bytes", 0))
    if flood:
        sys.stdout.write("A" * flood)
        sys.stdout.flush()
        sys.stderr.write("B" * flood)
        sys.stderr.flush()
    else:
        if STATE.get("stdout"):
            sys.stdout.write(str(STATE["stdout"]))
            sys.stdout.flush()
        if STATE.get("stderr"):
            sys.stderr.write(str(STATE["stderr"]))
            sys.stderr.flush()
    raise SystemExit(int(STATE.get("start_rc", 0)))

if cmd == "inspect":
    if "{{{{.Id}}}}" in args:
        if STATE.get("inspect_absent", False):
            sys.stderr.write("Error response from daemon: No such container: " + args[-1] + "\\n")
            raise SystemExit(1)
        sys.stdout.write("cid-123\\n")
        raise SystemExit(0)
    if STATE.get("state_inspect_delay"):
        time.sleep(float(STATE["state_inspect_delay"]))
    state_obj = STATE.get("state", {{
        "Status": "exited",
        "Running": False,
        "OOMKilled": False,
        "ExitCode": int(STATE.get("start_rc", 0)),
        "Error": "",
        "StartedAt": "2026-12-06T06:00:00Z",
    }})
    sys.stdout.write(json.dumps(state_obj) + "\\n")
    raise SystemExit(0)

if cmd == "rm":
    if STATE.get("rm_fail"):
        sys.stderr.write("rm failed\\n")
        raise SystemExit(1)
    sys.stdout.write(args[-1] + "\\n")
    raise SystemExit(0)

raise SystemExit(0)
""",
        encoding="utf-8",
    )
    script_path.chmod(0o700)
    return script_path, log_path


def test_validate_workspace_path_rejects_unsafe_paths(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="absolute"):
        validate_workspace_path("relative/dir")

    link = tmp_path / "symlink_ws"
    target = tmp_path / "real_ws"
    target.mkdir()
    link.symlink_to(target)

    with pytest.raises(ValueError, match="symlink"):
        validate_workspace_path(link)

    with pytest.raises(ValueError, match="filesystem root"):
        validate_workspace_path("/")

    project_root = tmp_path / "repo"
    project_root.mkdir()
    inside_repo = project_root / "workspace"
    inside_repo.mkdir()

    with pytest.raises(ValueError, match="outside"):
        validate_workspace_path(inside_repo, project_root=project_root)

    assert validate_workspace_path(target, project_root=project_root) == target.resolve()


def test_has_nested_mounts_detects_submount(tmp_path: Path) -> None:
    ws = tmp_path / "ws"
    ws.mkdir()
    mountinfo = tmp_path / "mountinfo"
    mountinfo.write_text(f"10 1 8:1 / {ws}/sub rw - ext4 /dev/sda1 rw\n", encoding="utf-8")

    assert has_nested_mounts(ws, mountinfo_path=mountinfo) is True

    mountinfo.write_text(f"10 1 8:1 / {ws} rw - ext4 /dev/sda1 rw\n", encoding="utf-8")

    assert has_nested_mounts(ws, mountinfo_path=mountinfo) is False


def test_sanitized_docker_env_strips_secrets() -> None:
    env = sanitized_docker_env(
        {
            "PATH": "/usr/bin",
            "DOCKER_HOST": "unix:///run/docker.sock",
            "LITELLM_API_KEY": "sk-secret",
            "ASSISTANT_DATABASE_URL": "postgresql://secret",
            "TELEGRAM_BOT_TOKEN": "123:secret",
        }
    )

    assert env == {"PATH": "/usr/bin", "DOCKER_HOST": "unix:///run/docker.sock"}


def test_validate_local_docker_env_rejects_remote_host() -> None:
    ok, err, _ = validate_local_docker_env({"DOCKER_HOST": "tcp://10.0.0.5:2375"})

    assert ok is False
    assert err is not None
    assert "unix://" in err

    ok, err, ctx = validate_local_docker_env({"DOCKER_HOST": "unix:///var/run/docker.sock"})

    assert ok is True
    assert err is None
    assert ctx is None


def test_parse_container_state_distinguishes_oom_and_never_started() -> None:
    assert parse_container_state('{"Status":"exited","Running":false,"OOMKilled":true,"ExitCode":137}') == "oom"
    assert (
        parse_container_state(
            '{"Status":"created","Running":false,"OOMKilled":false,"StartedAt":"0001-01-01T00:00:00Z"}'
        )
        == "never_started"
    )
    assert (
        parse_container_state(
            '{"Status":"exited","Running":false,"OOMKilled":false,'
            '"StartedAt":"2026-12-06T00:00:00Z","ExitCode":0,"Error":""}'
        )
        == 0
    )
    assert parse_container_state("not-json") is None


def test_container_profile_enforces_pinned_image_and_non_root(tmp_path: Path) -> None:
    sha = "sha256:" + "a" * 64

    with pytest.raises(ValueError, match="pinned image"):
        ContainerProfile("barmaley-sandbox:latest", "workspace_read", ("python3",), "1000:1000", tmp_path)
    with pytest.raises(ValueError, match="non-root"):
        ContainerProfile(sha, "workspace_read", ("python3",), "0:1000", tmp_path)
    with pytest.raises(ValueError, match="MCP must not"):
        ContainerProfile(sha, "mcp", ("node",), "1000:1000", tmp_path)


def test_interpret_execution_tracks_write_effect_uncertainty() -> None:
    status, content, effect, _ = _interpret_execution(
        "file_replace",
        _ExecutionReport(
            outcome="exited",
            exit_code=2,
            stdout="",
            stderr='{"code":"version_mismatch","message":"File has changed"}',
            truncated=False,
        ),
    )

    assert status == "failed"
    assert content["code"] == "version_mismatch"
    assert effect is not None
    assert effect.status == "failed"

    status2, _, effect2, _ = _interpret_execution(
        "file_replace",
        _ExecutionReport(
            outcome="exited",
            exit_code=2,
            stdout="",
            stderr='{"code":"commit_uncertain","message":"fsync failed"}',
            truncated=False,
        ),
    )

    assert status2 == "failed"
    assert effect2 is not None
    assert effect2.status == "uncertain"

    status3, _, effect3, _ = _interpret_execution(
        "file_replace",
        _ExecutionReport(
            outcome="timeout",
            exit_code=None,
            stdout="",
            stderr="timed out",
            truncated=False,
        ),
    )

    assert status3 == "failed"
    assert effect3 is not None
    assert effect3.status == "uncertain"


@pytest.mark.parametrize(("exit_code", "stdout", "stderr"), [(0, "[]", ""), (2, "", "[]")])
def test_non_object_helper_response_keeps_write_effect_uncertain(exit_code: int, stdout: str, stderr: str) -> None:
    report = _ExecutionReport("exited", exit_code, stdout, stderr, truncated=False)

    status, content, effect, _ = _interpret_execution("file_replace", report)

    assert status == "failed"
    assert content["code"] == "invalid_helper_result"
    assert effect is not None
    assert effect.status == "uncertain"


def test_workspace_backend_uninitialized_returns_unavailable(tmp_path: Path) -> None:
    backend = DockerWorkspaceBackend({"ws": tmp_path})

    assert backend.available is False

    scope = Scope("owner", uuid4(), 1, Authorization("ws", frozenset(), "1", "1"))

    result = asyncio.run(
        backend.execute(scope, WorkspaceRequest("file_tree", {"path": "."}), deadline=Deadline.after(5))
    )

    assert result.status == "unavailable"
    assert result.cleanup == "not_started"


def test_has_nested_mounts_fail_closed_and_escaped_paths(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    ws = tmp_path / "my ws"
    ws.mkdir()
    outside = tmp_path / "other"
    outside.mkdir()
    escaped_ws = str(ws.resolve()).replace(" ", r"\040")
    mountinfo = tmp_path / "mountinfo"

    # Valid mountinfo with no nested mount (only workspace itself and an outside mount)
    mountinfo.write_text(
        f"10 1 8:1 / {escaped_ws} rw - ext4 /dev/sda1 rw\n11 1 8:2 / {outside.resolve()} rw - ext4 /dev/sda2 rw\n",
        encoding="utf-8",
    )

    assert has_nested_mounts(ws, mountinfo_path=mountinfo) is False

    # Nested mount with escaped space inside workspace
    mountinfo.write_text(
        f"10 1 8:1 / {escaped_ws}/nested\\040dir rw - tmpfs tmpfs rw\n",
        encoding="utf-8",
    )

    assert has_nested_mounts(ws, mountinfo_path=mountinfo) is True

    # Missing mountinfo must fail closed (OSError)
    with pytest.raises(FileNotFoundError):
        has_nested_mounts(ws, mountinfo_path=tmp_path / "nonexistent_mountinfo")

    # PermissionError reading mountinfo must fail closed
    def _deny_read(self: Path) -> bytes:
        _ = self
        msg = "permission denied"
        raise PermissionError(msg)

    with monkeypatch.context() as patch:
        patch.setattr(Path, "read_bytes", _deny_read)

        with pytest.raises(PermissionError):
            has_nested_mounts(ws, mountinfo_path=mountinfo)

    # Empty, malformed, or non-UTF-8 mountinfo must fail closed (ValueError)
    bad_inputs = (
        b"",
        b"not a valid mountinfo line\n",
        b"10 1 8:1 / relative/path rw - ext4 /dev/sda1 rw\n",
        b"\xff\xfe",
    )
    for bad_bytes in bad_inputs:
        mountinfo.write_bytes(bad_bytes)

        with pytest.raises(ValueError, match=r"mountinfo|Mountinfo"):
            has_nested_mounts(ws, mountinfo_path=mountinfo)

    # DockerWorkspaceBackend.execute must reject without invoking Docker when mountinfo fails
    fake_docker, log_path = _write_fake_docker(tmp_path, {}, name="docker_mount_fail")
    backend = DockerWorkspaceBackend({"ws-1": ws}, docker_bin=str(fake_docker))
    asyncio.run(backend.verify_ready(deadline=Deadline.after(5)))
    before = len(log_path.read_text(encoding="utf-8").splitlines())

    def _broken_mountinfo(workspace_path: Path, *, mountinfo_path: Path = Path("/proc/self/mountinfo")) -> bool:
        _ = (workspace_path, mountinfo_path)
        msg = "mountinfo unreadable"
        raise PermissionError(msg)

    with monkeypatch.context() as patch:
        patch.setattr("assistant.infrastructure.docker.workspace.has_nested_mounts", _broken_mountinfo)

        res = asyncio.run(
            backend.execute(_make_scope(), WorkspaceRequest("file_tree", {"path": "."}), deadline=Deadline.after(5))
        )

    assert res.status == "unavailable"
    assert res.cleanup == "not_started"
    assert len(log_path.read_text(encoding="utf-8").splitlines()) == before


def test_workspace_runner_flags_env_combined_limit_and_state_mapping(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ws = tmp_path / "ws"
    ws.mkdir()
    monkeypatch.setenv("LITELLM_API_KEY", "top-secret-key")
    monkeypatch.setenv("HTTP_PROXY", "http://proxy.invalid:8080")
    monkeypatch.delenv("DOCKER_HOST", raising=False)
    monkeypatch.delenv("DOCKER_CONTEXT", raising=False)

    fake_docker, log_path = _write_fake_docker(
        tmp_path,
        {"start_rc": 125, "stdout": "line1\r\nline2\r\n", "stderr": "err\r\n"},
        name="docker_flags",
    )
    backend = DockerWorkspaceBackend({"ws-1": ws}, docker_bin=str(fake_docker))

    async def _run_flags() -> None:
        image_id = await backend.verify_ready(deadline=Deadline.after(5))

        assert image_id == _IMAGE_SHA

        res = await backend.execute(
            _make_scope(), WorkspaceRequest("shell_run", {"script": "exit 125"}), deadline=Deadline.after(5)
        )

        assert res.status == "failed"
        assert res.cleanup == "confirmed"
        assert res.content["exit_code"] == 125
        assert res.content["stdout"] == "line1\nline2\n"
        assert res.content["stderr"] == "err\n"

    asyncio.run(_run_flags())

    calls = [json.loads(line) for line in log_path.read_text(encoding="utf-8").splitlines()]
    create_call = next(c for c in calls if "create" in c["argv"])
    argv = create_call["argv"]

    assert "--pull=never" in argv
    assert "--shm-size=16m" in argv
    assert "--log-driver=none" in argv
    assert "--no-healthcheck" in argv
    assert "--label=barmaley.sandbox=true" in argv
    assert any("bind-propagation=rprivate,bind-recursive=readonly" in arg for arg in argv)
    assert "HTTP_PROXY=" in argv
    assert "http_proxy=" in argv
    assert "LITELLM_API_KEY" not in create_call["env"]
    assert _IMAGE_SHA in argv


def test_workspace_runner_combined_output_limit_and_oom_mapping(tmp_path: Path) -> None:
    ws = tmp_path / "ws"
    ws.mkdir()

    # Combined output cap limits total stdout + stderr <= max_output_bytes.
    fake_flood, _ = _write_fake_docker(tmp_path, {"flood_bytes": 1000}, name="docker_flood")
    backend_flood = DockerWorkspaceBackend({"ws-1": ws}, docker_bin=str(fake_flood), max_output_bytes=200)

    async def _run_flood() -> None:
        await backend_flood.verify_ready(deadline=Deadline.after(5))

        res = await backend_flood.execute(
            _make_scope(), WorkspaceRequest("shell_run", {"script": "flood"}), deadline=Deadline.after(5)
        )

        assert res.status == "limit"
        assert res.truncated is True
        stdout = res.content["stdout"]
        stderr = res.content["stderr"]
        assert isinstance(stdout, str)
        assert isinstance(stderr, str)
        assert len(stdout.encode("utf-8")) + len(stderr.encode("utf-8")) <= 200

    asyncio.run(_run_flood())

    # OOMKilled and created-but-never-started mappings.
    fake_oom, _ = _write_fake_docker(
        tmp_path,
        {
            "state": {
                "Status": "exited",
                "Running": False,
                "OOMKilled": True,
                "ExitCode": 137,
                "Error": "",
                "StartedAt": "2026-12-06T06:00:00Z",
            }
        },
        name="docker_oom",
    )
    backend_oom = DockerWorkspaceBackend({"ws-1": ws}, docker_bin=str(fake_oom))

    async def _run_oom() -> None:
        await backend_oom.verify_ready(deadline=Deadline.after(5))

        res = await backend_oom.execute(
            _make_scope(), WorkspaceRequest("shell_run", {"script": "oom"}), deadline=Deadline.after(5)
        )

        assert res.status == "limit"
        assert res.truncated is False
        assert res.content["code"] == "resource_limit"

    asyncio.run(_run_oom())


def test_workspace_cleanup_blocking_cancel_and_leftover_verify_ready(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ws = tmp_path / "ws"
    ws.mkdir()
    monkeypatch.delenv("DOCKER_HOST", raising=False)
    monkeypatch.delenv("DOCKER_CONTEXT", raising=False)

    # Leftover container blocks verify_ready
    fake_leftover, _ = _write_fake_docker(tmp_path, {"ps_names": ["barmaley-sbx-leftover"]}, name="docker_leftover")
    backend_leftover = DockerWorkspaceBackend({"ws-1": ws}, docker_bin=str(fake_leftover))

    with pytest.raises(UnavailableError, match="barmaley-sbx-leftover"):
        asyncio.run(backend_leftover.verify_ready(deadline=Deadline.after(5)))

    assert backend_leftover.runtime.is_blocked is True

    # Unconfirmed cleanup blocks subsequent executions
    fake_rm_fail, _ = _write_fake_docker(tmp_path, {"rm_fail": True}, name="docker_rm_fail")
    limits = ContainerLimits(operation_timeout=5.0, cleanup_timeout=0.35)
    backend_blk = DockerWorkspaceBackend({"ws-1": ws}, docker_bin=str(fake_rm_fail), limits=limits)

    async def _run_blocked() -> None:
        await backend_blk.verify_ready(deadline=Deadline.after(5))

        r1 = await backend_blk.execute(
            _make_scope(), WorkspaceRequest("shell_run", {"script": "echo ok"}), deadline=Deadline.after(5)
        )

        assert r1.cleanup == "unconfirmed"
        assert backend_blk.runtime.is_blocked is True

        r2 = await backend_blk.execute(
            _make_scope(), WorkspaceRequest("shell_run", {"script": "echo ok"}), deadline=Deadline.after(5)
        )

        assert r2.status == "unavailable"
        assert r2.cleanup == "not_started"

    asyncio.run(_run_blocked())

    # Cancellation runs bounded cleanup and propagates CancelledError without blocking when confirmed
    fake_slow, slow_log = _write_fake_docker(tmp_path, {"start_delay": 5.0}, name="docker_slow_start")
    backend_cancel = DockerWorkspaceBackend({"ws-1": ws}, docker_bin=str(fake_slow), limits=limits)

    async def _run_cancel() -> None:
        await backend_cancel.verify_ready(deadline=Deadline.after(5))
        task = asyncio.create_task(
            backend_cancel.execute(
                _make_scope(), WorkspaceRequest("shell_run", {"script": "sleep 10"}), deadline=Deadline.after(10)
            )
        )
        await asyncio.sleep(0.2)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    asyncio.run(_run_cancel())
    slow_calls = [json.loads(line)["argv"] for line in slow_log.read_text(encoding="utf-8").splitlines()]

    assert any("rm" in argv for argv in slow_calls)
    assert backend_cancel.runtime.is_blocked is False


@pytest.mark.parametrize(
    ("create_stderr", "rm_fail", "expected_cleanup", "expected_blocked"),
    [
        ("Error response from daemon: No such image: barmaley-missing", True, "confirmed", False),
        ("Error response from daemon: No such image: barmaley-missing", False, "confirmed", False),
        ("unexpected EOF", False, "confirmed", False),
        ("unexpected EOF", True, "unconfirmed", True),
    ],
)
def test_failed_create_reconciles_container(
    tmp_path: Path,
    create_stderr: str,
    rm_fail: bool,
    expected_cleanup: str,
    expected_blocked: bool,
) -> None:
    ws = tmp_path / "ws"
    ws.mkdir()
    fake_docker, log = _write_fake_docker(
        tmp_path,
        {"create_rc": 1, "create_stderr": create_stderr, "rm_fail": rm_fail, "inspect_absent": True},
        name="docker_failed_create",
    )
    limits = ContainerLimits(operation_timeout=5.0, cleanup_timeout=0.35)
    backend = DockerWorkspaceBackend({"ws-1": ws}, docker_bin=str(fake_docker), limits=limits)

    async def _run() -> None:
        await backend.verify_ready(deadline=Deadline.after(5))

        res = await backend.execute(
            _make_scope(), WorkspaceRequest("shell_run", {"script": "echo hi"}), deadline=Deadline.after(5)
        )

        assert res.cleanup == expected_cleanup
        assert backend.runtime.is_blocked is expected_blocked

    asyncio.run(_run())
    calls = [json.loads(line)["argv"] for line in log.read_text(encoding="utf-8").splitlines()]

    assert any("rm" in argv for argv in calls)
    assert not any("start" in argv for argv in calls)


def test_cancel_create_blocks_when_removal_cannot_be_confirmed(tmp_path: Path) -> None:
    ws = tmp_path / "ws"
    ws.mkdir()
    fake_docker, log = _write_fake_docker(
        tmp_path,
        {"create_delay": 10, "rm_fail": True, "inspect_absent": True},
        name="docker_cancel_create",
    )
    limits = ContainerLimits(operation_timeout=5.0, cleanup_timeout=0.35)
    backend = DockerWorkspaceBackend({"ws-1": ws}, docker_bin=str(fake_docker), limits=limits)

    async def _run() -> None:
        await backend.verify_ready(deadline=Deadline.after(5))
        before = len(log.read_text(encoding="utf-8").splitlines())

        task = asyncio.create_task(
            backend.execute(
                _make_scope(), WorkspaceRequest("shell_run", {"script": "echo hi"}), deadline=Deadline.after(5)
            )
        )
        for _ in range(200):
            if len(log.read_text(encoding="utf-8").splitlines()) > before:
                break
            await asyncio.sleep(0.01)

        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    asyncio.run(_run())

    assert backend.runtime.is_blocked is True


def test_state_inspect_respects_operation_deadline(tmp_path: Path) -> None:
    ws = tmp_path / "ws"
    ws.mkdir()
    fake_docker, log = _write_fake_docker(
        tmp_path,
        {"state_inspect_delay": 5},
        name="docker_inspect_delay",
    )
    runtime = DockerContainerRuntime(
        docker_bin=str(fake_docker), limits=ContainerLimits(operation_timeout=5.0, cleanup_timeout=2.0)
    )
    backend = DockerWorkspaceBackend({"ws-1": ws}, runtime=runtime)

    async def _run() -> float:
        await backend.verify_ready(deadline=Deadline.after(5))
        started = asyncio.get_running_loop().time()

        res = await backend.execute(
            _make_scope(), WorkspaceRequest("shell_run", {"script": "echo hi"}), deadline=Deadline.after(1.0)
        )
        elapsed = asyncio.get_running_loop().time() - started

        assert res.status == "failed"
        assert res.content["code"] == "timeout"
        assert res.cleanup == "confirmed"
        return elapsed

    elapsed = asyncio.run(_run())

    assert elapsed < 1.8
    assert runtime.is_blocked is False

    calls = [json.loads(line)["argv"] for line in log.read_text(encoding="utf-8").splitlines()]

    assert any("inspect" in argv for argv in calls)
    assert any("rm" in argv for argv in calls)


def test_observe_effect_error_races() -> None:
    effect = EffectObservation("succeeded", {"path": "notes.txt", "version": "sha256:" + "b" * 64})

    async def _error_without_cancel() -> None:
        async def fail_observe(status: KnownEffectStatus, result: Object) -> None:
            _ = (status, result)
            await asyncio.sleep(0)
            msg = "store_unavailable"
            raise PersistenceError(msg, "db down")

        with pytest.raises(PersistenceError, match="db down"):
            await _observe_effect(fail_observe, effect)

    async def _error_simultaneous_with_cancel() -> None:
        started = asyncio.Event()
        release = asyncio.Event()

        async def fail_observe(status: KnownEffectStatus, result: Object) -> None:
            _ = (status, result)
            started.set()
            await release.wait()
            msg = "store_unavailable"
            raise PersistenceError(msg, "db failed during cancel")

        caller = asyncio.create_task(_observe_effect(fail_observe, effect))
        await started.wait()

        release.set()
        caller.cancel()

        with pytest.raises(PersistenceError, match="db failed during cancel"):
            await caller

    asyncio.run(_error_without_cancel())
    asyncio.run(_error_simultaneous_with_cancel())


def test_observe_effect_cancel_and_child_cancel() -> None:
    effect = EffectObservation("succeeded", {"path": "notes.txt", "version": "sha256:" + "b" * 64})

    async def _success_simultaneous_with_repeated_cancel() -> None:
        started = asyncio.Event()
        release = asyncio.Event()
        recorded = False

        async def ok_observe(status: KnownEffectStatus, result: Object) -> None:
            nonlocal recorded
            _ = (status, result)
            started.set()
            await release.wait()
            recorded = True

        caller = asyncio.create_task(_observe_effect(ok_observe, effect))
        await started.wait()

        caller.cancel()
        await asyncio.sleep(0)
        caller.cancel()
        release.set()

        cancelled = await caller

        assert recorded is True
        assert cancelled is True

    async def _child_task_cancelled() -> None:
        started = asyncio.Event()
        child_holder: list[asyncio.Task[object]] = []

        async def cancel_self(status: KnownEffectStatus, result: Object) -> None:
            _ = (status, result)
            current = asyncio.current_task()
            assert current is not None
            child_holder.append(current)
            started.set()
            await asyncio.sleep(10)

        caller = asyncio.create_task(_observe_effect(cancel_self, effect))
        await started.wait()
        child_holder[0].cancel()

        with pytest.raises(PersistenceError, match="cancelled before confirmation"):
            await caller

    asyncio.run(_success_simultaneous_with_repeated_cancel())
    asyncio.run(_child_task_cancelled())


def test_execute_preserves_persistence_error_on_cleanup_cancel(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    ws = tmp_path / "ws"
    ws.mkdir()
    ok_stdout = json.dumps(
        {
            "path": "notes.txt",
            "previous_version": "sha256:" + "a" * 64,
            "version": "sha256:" + "b" * 64,
            "replacements": 1,
        }
    )
    replace_req = WorkspaceRequest(
        "file_replace",
        {
            "path": "notes.txt",
            "expected_version": "sha256:" + "a" * 64,
            "old_text": "old",
            "new_text": "new",
            "replace_all": False,
        },
    )
    fake_rm_fail, _ = _write_fake_docker(
        tmp_path,
        {"stdout": ok_stdout, "rm_fail": True},
        name="docker_obs_err_cleanup_cancel",
    )
    limits = ContainerLimits(operation_timeout=5.0, cleanup_timeout=0.3)
    backend_err = DockerWorkspaceBackend({"ws-1": ws}, docker_bin=str(fake_rm_fail), limits=limits)

    async def _run_err_during_cleanup() -> None:
        await backend_err.verify_ready(deadline=Deadline.after(5))
        cleanup_started = asyncio.Event()
        cleanup_release = asyncio.Event()

        async def _signaling_cleanup(*args: object, **kwargs: object) -> CleanupResult:
            cleanup_started.set()
            await cleanup_release.wait()
            _ = (args, kwargs)
            return CleanupResult(confirmed=False, reason="rm failed")

        async def failing_observe(status: KnownEffectStatus, result: Object) -> None:
            _ = (status, result)
            await asyncio.sleep(0)
            msg = "store_unavailable"
            raise PersistenceError(msg, "observer db error")

        with monkeypatch.context() as patch:
            patch.setattr("assistant.infrastructure.docker.workspace.cleanup_docker_container", _signaling_cleanup)
            exec_task = asyncio.create_task(
                backend_err.execute(_make_scope(), replace_req, deadline=Deadline.after(5), observe=failing_observe)
            )
            await cleanup_started.wait()
            exec_task.cancel()
            cleanup_release.set()

            with pytest.raises(PersistenceError, match="observer db error"):
                await exec_task

        assert backend_err.runtime.is_blocked is True

    asyncio.run(_run_err_during_cleanup())


def test_execute_preserves_deferred_cancel_after_successful_observer(tmp_path: Path) -> None:
    ws = tmp_path / "ws"
    ws.mkdir()
    ok_stdout = json.dumps(
        {
            "path": "notes.txt",
            "previous_version": "sha256:" + "a" * 64,
            "version": "sha256:" + "b" * 64,
            "replacements": 1,
        }
    )
    replace_req = WorkspaceRequest(
        "file_replace",
        {
            "path": "notes.txt",
            "expected_version": "sha256:" + "a" * 64,
            "old_text": "old",
            "new_text": "new",
            "replace_all": False,
        },
    )
    limits = ContainerLimits(operation_timeout=5.0, cleanup_timeout=0.3)
    fake_ok, ok_log = _write_fake_docker(tmp_path, {"stdout": ok_stdout}, name="docker_obs_ok_cancel")
    backend_ok = DockerWorkspaceBackend({"ws-1": ws}, docker_bin=str(fake_ok), limits=limits)

    async def _run_ok_with_cancel() -> None:
        await backend_ok.verify_ready(deadline=Deadline.after(5))
        obs_started = asyncio.Event()
        obs_release = asyncio.Event()
        observed: list[KnownEffectStatus] = []

        async def ok_observe(status: KnownEffectStatus, result: Object) -> None:
            _ = result
            obs_started.set()
            await obs_release.wait()
            observed.append(status)

        exec_task = asyncio.create_task(
            backend_ok.execute(_make_scope(), replace_req, deadline=Deadline.after(5), observe=ok_observe)
        )
        await obs_started.wait()
        exec_task.cancel()
        obs_release.set()

        with pytest.raises(asyncio.CancelledError):
            await exec_task

        assert observed == ["succeeded"]
        assert backend_ok.runtime.is_blocked is False

    asyncio.run(_run_ok_with_cancel())
    calls = [json.loads(line)["argv"] for line in ok_log.read_text(encoding="utf-8").splitlines()]

    assert any("rm" in argv for argv in calls)


def test_execute_preserves_observer_persistence_error_when_cleanup_raises_and_marks_blocked(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ws = tmp_path / "ws"
    ws.mkdir()
    ok_stdout = json.dumps(
        {
            "path": "notes.txt",
            "previous_version": "sha256:" + "a" * 64,
            "version": "sha256:" + "b" * 64,
            "replacements": 1,
        }
    )
    replace_req = WorkspaceRequest(
        "file_replace",
        {
            "path": "notes.txt",
            "expected_version": "sha256:" + "a" * 64,
            "old_text": "old",
            "new_text": "new",
            "replace_all": False,
        },
    )
    fake_ok, _ = _write_fake_docker(tmp_path, {"stdout": ok_stdout}, name="docker_cleanup_exc")
    backend = DockerWorkspaceBackend({"ws-1": ws}, docker_bin=str(fake_ok))

    async def _exploding_cleanup(*args: object, **kwargs: object) -> CleanupResult:
        _ = (args, kwargs)
        await asyncio.sleep(0)
        msg = "docker daemon crashed during cleanup"
        raise RuntimeError(msg)

    async def _failing_observe(status: KnownEffectStatus, result: Object) -> None:
        _ = (status, result)
        await asyncio.sleep(0)
        msg = "store_unavailable"
        raise PersistenceError(msg, "observer db error")

    async def _run() -> None:
        await backend.verify_ready(deadline=Deadline.after(5))

        with monkeypatch.context() as patch:
            patch.setattr("assistant.infrastructure.docker.workspace.cleanup_docker_container", _exploding_cleanup)
            with pytest.raises(PersistenceError, match="observer db error"):
                await backend.execute(_make_scope(), replace_req, deadline=Deadline.after(5), observe=_failing_observe)

        assert backend.runtime.is_blocked is True

    asyncio.run(_run())
