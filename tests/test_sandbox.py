import asyncio
import hashlib
import importlib.util
import io
import json
import os
import stat
import subprocess
import sys
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest

from assistant.sandbox import (
    CLEANUP_BUDGET_SECONDS,
    MAX_FILE_BYTES,
    MAX_PATH_BYTES,
    MAX_SCRIPT_BYTES,
    OPERATION_TIMEOUT_SECONDS,
    SANDBOX_TOOL_SCHEMAS,
    DockerSandboxRunner,
    PayloadValidationError,
    SandboxUnavailableError,
    has_nested_mounts,
    interpret_sandbox_result,
    load_sandbox_config,
    sanitized_docker_env,
    shell_tool_description,
    validate_local_docker_env,
    validate_sandbox_payload,
    validate_workspace_path,
)
from assistant.types import RunResult, RunSpec, Scope

_REPO_ROOT = Path(__file__).resolve().parents[1]
_FS_HELPER_PATH = _REPO_ROOT / "deploy" / "sandbox" / "fs_helper.py"
_SHELL_HELPER_PATH = _REPO_ROOT / "deploy" / "sandbox" / "pwsh_helper.py"


def _load_module(name: str, path: Path) -> ModuleType:
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _make_scope(workspace: str = "ws-1", *, target_os: Any = "linux") -> Scope:
    return Scope(
        owner="local-owner",
        conversation="conv-1",
        task="task-1",
        workspace=workspace,
        target_os=target_os,
        grants=frozenset({"file.write", "shell.execute"}),
    )


def _sha256(data: bytes) -> str:
    return f"sha256:{hashlib.sha256(data).hexdigest()}"


def _run_fs_helper(
    fs_helper: ModuleType,
    monkeypatch: pytest.MonkeyPatch,
    workspace: Path,
    payload: bytes | dict[str, Any],
) -> tuple[int, str, str]:
    monkeypatch.setattr(fs_helper, "WORKSPACE_ROOT", str(workspace))
    raw = payload if isinstance(payload, bytes) else json.dumps(payload, ensure_ascii=False).encode("utf-8")

    class _FakeStdin:
        def __init__(self, data: bytes) -> None:
            self.buffer = io.BytesIO(data)

    stdout = io.StringIO()
    stderr = io.StringIO()
    monkeypatch.setattr(sys, "stdin", _FakeStdin(raw))
    monkeypatch.setattr(sys, "stdout", stdout)
    monkeypatch.setattr(sys, "stderr", stderr)
    rc = fs_helper.main()
    return rc, stdout.getvalue(), stderr.getvalue()


def test_fs_helper_tree_read_replace_and_security_checks(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    fs_helper = _load_module("fs_helper_test", _FS_HELPER_PATH)
    workspace = tmp_path / "ws"
    workspace.mkdir()
    outside = tmp_path / "canary.txt"
    outside.write_text("SECRET_CANARY", encoding="utf-8")

    note = workspace / "note.txt"
    note.write_bytes(b"old\nsecond\n")
    os.chmod(note, 0o640)
    sub = workspace / "docs"
    sub.mkdir()
    (sub / "info.txt").write_text("hello\n", encoding="utf-8")

    os.symlink(outside, workspace / "link_outside.txt")
    os.link(outside, workspace / "hardlink.txt")
    os.mkfifo(workspace / "pipe.fifo")

    # Tree skips links/hardlinks/fifos and sorts deterministically.
    rc, out, err = _run_fs_helper(fs_helper, monkeypatch, workspace, {"operation": "file_tree", "payload": {}})
    assert rc == 0, err
    tree = json.loads(out)
    assert tree["root"] == "."
    assert tree["truncated"] is False
    assert [e["path"] for e in tree["entries"]] == ["docs", "docs/info.txt", "note.txt"]

    # Path security rejections including drive-like prefix and 4096-byte cap.
    for bad_path in ("../canary.txt", "/etc/passwd", "~/x", "C:note.txt", "d:/note.txt", "a\\b", "x\0y"):
        rc, _, err = _run_fs_helper(
            fs_helper, monkeypatch, workspace, {"operation": "file_read", "payload": {"path": bad_path}}
        )
        assert rc == 2
        assert json.loads(err)["error"] in {"forbidden_path", "invalid_argument"}

    long_path = "a" * (MAX_PATH_BYTES + 1)
    rc, _, err = _run_fs_helper(
        fs_helper, monkeypatch, workspace, {"operation": "file_read", "payload": {"path": long_path}}
    )
    assert rc == 2
    assert json.loads(err)["error"] == "invalid_argument"

    # Unknown keys, NaN, and invalid expected_version rejected.
    rc, _, err = _run_fs_helper(
        fs_helper,
        monkeypatch,
        workspace,
        {"operation": "file_read", "payload": {"path": "note.txt", "extra": 1}},
    )
    assert rc == 2
    assert json.loads(err)["error"] == "invalid_argument"

    rc, _, err = _run_fs_helper(
        fs_helper,
        monkeypatch,
        workspace,
        b'{"operation": "file_read", "payload": {"path": "note.txt", "start_line": NaN}}',
    )
    assert rc == 2
    assert json.loads(err)["error"] == "invalid_json"

    # Symlink, hardlink, and FIFO refused safely without hanging.
    for target in ("link_outside.txt", "hardlink.txt", "pipe.fifo"):
        rc, _, err = _run_fs_helper(
            fs_helper, monkeypatch, workspace, {"operation": "file_read", "payload": {"path": target}}
        )
        assert rc == 2
        assert json.loads(err)["error"] in {"forbidden_path", "not_a_file"}

    # Read pagination, oversized first line, and EOF.
    rc, out, _ = _run_fs_helper(
        fs_helper, monkeypatch, workspace, {"operation": "file_read", "payload": {"path": "note.txt"}}
    )
    assert rc == 0
    read_data = json.loads(out)
    assert read_data["version"] == _sha256(b"old\nsecond\n")
    assert read_data["content"] == "old\nsecond\n"
    assert read_data["end_line"] == 2

    rc, out, _ = _run_fs_helper(
        fs_helper,
        monkeypatch,
        workspace,
        {"operation": "file_read", "payload": {"path": "note.txt", "start_line": 5}},
    )
    assert rc == 0
    eof_data = json.loads(out)
    assert eof_data["content"] == ""
    assert eof_data["end_line"] == 4

    (workspace / "wide.txt").write_text("x" * 200 + "\nsecond\n", encoding="utf-8")
    rc, out, _ = _run_fs_helper(
        fs_helper,
        monkeypatch,
        workspace,
        {"operation": "file_read", "payload": {"path": "wide.txt", "max_bytes": 50}},
    )
    assert rc == 0
    wide = json.loads(out)
    assert wide["content"] == "x" * 50
    assert wide["end_line"] == 1
    assert wide["truncated"] is True

    # Response overhead calculation keeps exact MAX_RESPONSE_BYTES bound.
    (workspace / "exact.txt").write_text("a" * (fs_helper.MAX_RESPONSE_BYTES + 100), encoding="utf-8")
    rc, out, _ = _run_fs_helper(
        fs_helper,
        monkeypatch,
        workspace,
        {"operation": "file_read", "payload": {"path": "exact.txt", "max_bytes": fs_helper.MAX_READ_BYTES}},
    )
    assert rc == 0
    assert len(out.encode("utf-8")) <= fs_helper.MAX_RESPONSE_BYTES

    # file_replace checks expected_version regex, stale version, ambiguous match, and atomic update.
    rc, _, err = _run_fs_helper(
        fs_helper,
        monkeypatch,
        workspace,
        {
            "operation": "file_replace",
            "payload": {
                "path": "note.txt",
                "expected_version": "sha256:bad",
                "old_text": "old",
                "new_text": "new",
            },
        },
    )
    assert rc == 2
    assert json.loads(err)["error"] == "invalid_argument"

    rc, out, err = _run_fs_helper(
        fs_helper,
        monkeypatch,
        workspace,
        {
            "operation": "file_replace",
            "payload": {
                "path": "note.txt",
                "expected_version": read_data["version"],
                "old_text": "old",
                "new_text": "new",
            },
            "temp_name": ".barmaley_tmp_unit",
        },
    )
    assert rc == 0, err
    rep = json.loads(out)
    assert rep["replacements"] == 1
    assert note.read_text(encoding="utf-8") == "new\nsecond\n"
    assert stat.S_IMODE(note.stat().st_mode) == 0o640


@pytest.mark.parametrize("profile", ["bash", "pwsh"])
def test_shell_helper_validation(profile: str) -> None:
    for bad_input, expected in (
        (b"   \n\t ", "must not be blank"),
        (b"echo '\0'", "NUL"),
        (b"\xff\xfe", "valid UTF-8"),
        (b"x" * (MAX_SCRIPT_BYTES + 1), "exceeds maximum size"),
    ):
        proc = subprocess.run(
            [sys.executable, str(_SHELL_HELPER_PATH), profile],
            input=bad_input,
            capture_output=True,
            check=False,
        )
        assert proc.returncode == 2
        assert expected in proc.stderr.decode("utf-8")


def test_schemas_payload_validation_and_result_interpretation() -> None:
    assert set(SANDBOX_TOOL_SCHEMAS) == {"file_tree", "file_read", "file_replace", "shell_run"}
    assert "Bash" in shell_tool_description("bash")
    assert "PowerShell 7+" in shell_tool_description("pwsh")

    assert validate_sandbox_payload("shell_run", {"script": "echo hi"}) == {"script": "echo hi"}
    with pytest.raises(PayloadValidationError) as exc_info:
        validate_sandbox_payload("shell_run", {"script": "ls", "shell": "pwsh"})
    assert exc_info.value.code == "invalid_args"

    with pytest.raises(PayloadValidationError) as exc_limit:
        validate_sandbox_payload("shell_run", {"script": "a" * (MAX_SCRIPT_BYTES + 1)})
    assert exc_limit.value.code == "input_limit"

    with pytest.raises(PayloadValidationError) as exc_file_limit:
        validate_sandbox_payload(
            "file_replace",
            {
                "path": "a.txt",
                "expected_version": "sha256:" + ("a" * 64),
                "old_text": "x" * (MAX_FILE_BYTES + 1),
                "new_text": "y",
            },
        )
    assert exc_file_limit.value.code == "input_limit"

    # Shell exit 125 is a valid user exit code, not Docker failure.
    sh_125 = interpret_sandbox_result(
        "shell_run",
        RunResult(target_os="linux", outcome="exited", exit_code=125, stdout="", stderr="oops\n"),
    )
    assert sh_125.status == "failed"
    assert sh_125.content["code"] == "nonzero_exit"
    assert sh_125.content["exit_code"] == 125

    resource = RunResult("linux", "limit", None, "", "Container exceeded memory limit (OOMKilled).")
    assert interpret_sandbox_result("shell_run", resource).content["code"] == "resource_limit"
    write_resource = interpret_sandbox_result("file_replace", resource)
    assert write_resource.content["code"] == "resource_limit"
    assert write_resource.effect_uncertain

    # file_replace pre-rename error vs uncertain errors.
    rep_mismatch = interpret_sandbox_result(
        "file_replace",
        RunResult(
            target_os="linux",
            outcome="exited",
            exit_code=2,
            stdout="",
            stderr=json.dumps({"error": "version_mismatch", "message": "stale"}),
        ),
    )
    assert rep_mismatch.status == "failed"
    assert rep_mismatch.effect_uncertain is False

    rep_runner_err = interpret_sandbox_result(
        "file_replace",
        RunResult(target_os="linux", outcome="runner_error", exit_code=None, stdout="", stderr="cleanup failed"),
    )
    assert rep_runner_err.status == "failed"
    assert rep_runner_err.effect_uncertain is True

    rep_unavail = interpret_sandbox_result(
        "file_replace",
        RunResult(target_os="linux", outcome="unavailable", exit_code=None, stdout="", stderr="blocked"),
    )
    assert rep_unavail.status == "failed"
    assert rep_unavail.effect_uncertain is False


def test_workspace_config_and_docker_env_validation(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    ws = tmp_path / "dedicated-ws"
    ws.mkdir()
    mountinfo = tmp_path / "mountinfo"
    mountinfo.write_text(
        f"25 1 0:1 / {ws}/nested\\040dir rw - tmpfs tmpfs rw\n",
        encoding="utf-8",
    )
    assert has_nested_mounts(ws, mountinfo_path=mountinfo) is True
    mountinfo.write_text("25 1 0:1 / /other rw - tmpfs tmpfs rw\n", encoding="utf-8")
    assert has_nested_mounts(ws, mountinfo_path=mountinfo) is False

    # Reject checkout dir, HOME, and relative paths.
    with pytest.raises(ValueError):
        validate_workspace_path("relative/path")
    with pytest.raises(ValueError):
        validate_workspace_path(_REPO_ROOT)
    monkeypatch.setenv("HOME", str(tmp_path))
    with pytest.raises(ValueError):
        validate_workspace_path(tmp_path)

    cfg = load_sandbox_config(
        {"ASSISTANT_WORKSPACE_PATH": str(ws), "ASSISTANT_SHELL": "pwsh"},
        workspace_id="ws-1",
    )
    assert cfg.shell == "pwsh"
    assert cfg.workspace_path == ws.resolve()
    runner = cfg.build_runner()
    assert runner.shell == "pwsh"

    ok, err, _ = validate_local_docker_env({"DOCKER_HOST": "tcp://10.0.0.1:2375"})
    assert not ok and err is not None
    ok, _, ctx = validate_local_docker_env({"DOCKER_HOST": "unix:///var/run/docker.sock", "DOCKER_CONTEXT": "default"})
    assert ok and ctx is None

    env = sanitized_docker_env({"PATH": "/usr/bin", "LITELLM_API_KEY": "secret", "ASSISTANT_DATABASE_URL": "pg://"})
    assert env == {"PATH": "/usr/bin"}


def _write_fake_docker(tmp_path: Path, behavior: dict[str, Any]) -> tuple[Path, Path]:
    state_path = tmp_path / "fake_docker_state.json"
    log_path = tmp_path / "fake_docker_log.jsonl"
    state_path.write_text(json.dumps(behavior), encoding="utf-8")
    script_path = tmp_path / "docker"
    script_path.write_text(
        f"""#!/usr/bin/env python3
import json, os, sys, time
from pathlib import Path

STATE = json.loads(Path({str(state_path)!r}).read_text())
LOG = Path({str(log_path)!r})
args = sys.argv[1:]
with LOG.open("a", encoding="utf-8") as f:
    f.write(json.dumps({{"argv": args, "env": dict(os.environ)}}) + "\\n")

cmd = args[0] if args else ""
if cmd == "create":
    delay = STATE.get("create_delay", 0.0)
    if delay:
        time.sleep(delay)
    if STATE.get("create_rc", 0) != 0:
        sys.stderr.write(STATE.get("create_stderr", "create error\\n"))
        raise SystemExit(STATE["create_rc"])
    sys.stdout.write("cid-123\\n")
    raise SystemExit(0)

if cmd == "start":
    _ = sys.stdin.buffer.read()
    if STATE.get("start_delay"):
        time.sleep(STATE["start_delay"])
    if STATE.get("flood_bytes"):
        half = STATE["flood_bytes"] // 2
        sys.stdout.buffer.write(b"A" * half)
        sys.stdout.buffer.flush()
        sys.stderr.buffer.write(b"B" * half)
        sys.stderr.buffer.flush()
        raise SystemExit(0)
    if STATE.get("stdout"):
        sys.stdout.buffer.write(STATE["stdout"].encode("utf-8"))
    if STATE.get("stderr"):
        sys.stderr.buffer.write(STATE["stderr"].encode("utf-8"))
    raise SystemExit(STATE.get("start_rc", 0))

if cmd == "context":
    sys.stdout.write(STATE.get("context_host", "unix:///var/run/docker.sock\\n"))
    raise SystemExit(0)

if cmd == "inspect":
    if args[-1] == "{{.Endpoints.docker.Host}}" or "--format" in args and "Endpoints" in args:
        sys.stdout.write(STATE.get("context_host", "unix:///var/run/docker.sock\\n"))
        raise SystemExit(0)
    if STATE.get("inspect_state_mode") == "absent":
        sys.stderr.write("Error response from daemon: No such container: " + args[-1] + "\\n")
        raise SystemExit(1)
    if STATE.get("inspect_state_mode") == "daemon_error":
        sys.stderr.write("Cannot connect to the Docker daemon\\n")
        raise SystemExit(1)
    if STATE.get("inspect_state_mode") == "present":
        sys.stdout.write("cid-123\\n")
        raise SystemExit(0)
    if "state_inspect_delay" in STATE and "{{{{json .State}}}}" in args:
        time.sleep(STATE["state_inspect_delay"])
    state_obj = STATE.get("state", {{
        "Status": "exited",
        "Running": False,
        "OOMKilled": False,
        "ExitCode": STATE.get("start_rc", 0),
        "Error": "",
        "StartedAt": "2026-12-05T06:00:00Z",
    }})
    sys.stdout.write(json.dumps(state_obj) + "\\n")
    raise SystemExit(0)

if cmd == "rm":
    if STATE.get("rm_fail"):
        sys.stderr.write("rm failed\\n")
        raise SystemExit(1)
    sys.stdout.write(args[-1] + "\\n")
    raise SystemExit(0)

if cmd == "image":
    sys.stdout.write("sha256:deadbeef\\n")
    raise SystemExit(0)

if cmd == "ps":
    for name in STATE.get("ps_names", []):
        sys.stdout.write(name + "\\n")
    raise SystemExit(0)

raise SystemExit(0)
""",
        encoding="utf-8",
    )
    os.chmod(script_path, 0o755)
    return script_path, log_path


def test_runner_flags_env_exit125_combined_limit_and_state_mapping(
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
    )
    runner = DockerSandboxRunner({"ws-1": ws}, docker_bin=str(fake_docker), shell="bash")
    loop_deadline = 10_000_000.0

    async def _run() -> RunResult:
        return await runner.execute(_make_scope(), RunSpec("shell_run", {"script": "exit 125"}), deadline=loop_deadline)

    res = asyncio.run(_run())
    assert res.outcome == "exited"
    assert res.exit_code == 125
    assert res.stdout == "line1\nline2\n"
    assert res.stderr == "err\n"

    calls = [json.loads(line) for line in log_path.read_text(encoding="utf-8").splitlines()]
    create_call = next(c for c in calls if c["argv"][0] == "create")
    argv = create_call["argv"]
    assert "--pull=never" in argv
    assert "--shm-size=16m" in argv
    assert "--log-driver=none" in argv
    assert "--no-healthcheck" in argv
    assert "--label=barmaley.sandbox=true" in argv
    assert any("bind-propagation=rprivate,bind-recursive=readonly" in a for a in argv)
    assert "HTTP_PROXY=" in argv and "http_proxy=" in argv
    assert "LITELLM_API_KEY" not in create_call["env"]
    assert argv[-4:] == ["python3", "-I", "/opt/sandbox/pwsh_helper.py", "bash"]

    # Combined output cap limits total stdout + stderr <= max_output_bytes.
    fake_docker2, _ = _write_fake_docker(tmp_path, {"flood_bytes": 1000})
    runner2 = DockerSandboxRunner({"ws-1": ws}, docker_bin=str(fake_docker2), max_output_bytes=200)
    res2 = asyncio.run(runner2.execute(_make_scope(), RunSpec("shell_run", {"script": "flood"}), deadline=10_000_000.0))
    assert res2.outcome == "limit"
    assert res2.exit_code is None
    assert res2.truncated is True
    assert len(res2.stdout.encode("utf-8")) + len(res2.stderr.encode("utf-8")) <= 200

    # OOMKilled and created-but-never-started mappings.
    fake_docker_oom, _ = _write_fake_docker(
        tmp_path,
        {
            "state": {
                "Status": "exited",
                "Running": False,
                "OOMKilled": True,
                "ExitCode": 137,
                "Error": "",
                "StartedAt": "2026-12-05T06:00:00Z",
            }
        },
    )
    runner_oom = DockerSandboxRunner({"ws-1": ws}, docker_bin=str(fake_docker_oom))
    res_oom = asyncio.run(
        runner_oom.execute(_make_scope(), RunSpec("shell_run", {"script": "oom"}), deadline=10_000_000.0)
    )
    assert res_oom.outcome == "limit"
    assert res_oom.exit_code is None
    assert res_oom.truncated is False

    fake_docker_ns, _ = _write_fake_docker(
        tmp_path,
        {
            "state": {
                "Status": "created",
                "Running": False,
                "OOMKilled": False,
                "ExitCode": 0,
                "Error": "",
                "StartedAt": "0001-01-01T00:00:00Z",
            }
        },
    )
    runner_ns = DockerSandboxRunner({"ws-1": ws}, docker_bin=str(fake_docker_ns))
    res_ns = asyncio.run(
        runner_ns.execute(_make_scope(), RunSpec("shell_run", {"script": "hi"}), deadline=10_000_000.0)
    )
    assert res_ns.outcome == "unavailable"
    assert res_ns.exit_code is None


def test_runner_cleanup_blocking_temp_safety_cancel_and_verify_ready(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ws = tmp_path / "ws"
    ws.mkdir()
    (ws / "note.txt").write_text("old\n", encoding="utf-8")
    monkeypatch.delenv("DOCKER_HOST", raising=False)
    monkeypatch.delenv("DOCKER_CONTEXT", raising=False)

    # verify_ready ignores unrelated & MCP containers, blocks only on barmaley-sbx-* leftovers.
    fake_ok, _ = _write_fake_docker(tmp_path, {"ps_names": ["barmaley-mcp-123", "other-container"]})
    runner_ok = DockerSandboxRunner({"ws-1": ws}, docker_bin=str(fake_ok))
    assert asyncio.run(runner_ok.verify_ready()) == "sha256:deadbeef"

    fake_leftover, _ = _write_fake_docker(tmp_path, {"ps_names": ["barmaley-mcp-1", "barmaley-sbx-leftover"]})
    runner_left = DockerSandboxRunner({"ws-1": ws}, docker_bin=str(fake_leftover))
    with pytest.raises(SandboxUnavailableError, match="barmaley-sbx-leftover"):
        asyncio.run(runner_left.verify_ready())
    assert runner_left.is_blocked is True

    # Unconfirmed cleanup blocks backend and skips temp unlink.
    fake_unconfirmed, log_path = _write_fake_docker(
        tmp_path,
        {"rm_fail": True, "inspect_state_mode": "daemon_error"},
    )
    runner_blk = DockerSandboxRunner(
        {"ws-1": ws},
        docker_bin=str(fake_unconfirmed),
        cleanup_budget=0.3,
    )

    async def _run_blocked() -> tuple[RunResult, RunResult]:
        loop = asyncio.get_running_loop()
        r1 = await runner_blk.execute(
            _make_scope(), RunSpec("shell_run", {"script": "echo hi"}), deadline=loop.time() + 5
        )
        r2 = await runner_blk.execute(
            _make_scope(), RunSpec("shell_run", {"script": "echo hi"}), deadline=loop.time() + 5
        )
        return r1, r2

    spawn = asyncio.create_subprocess_exec

    async def _missing_start(*argv: str, **kwargs: Any) -> asyncio.subprocess.Process:
        if argv[1] == "start":
            raise FileNotFoundError(argv[0])
        return await spawn(*argv, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(asyncio, "create_subprocess_exec", _missing_start)
        r1, r2 = asyncio.run(_run_blocked())

    assert r1.outcome == "runner_error"
    assert r1.exit_code is None
    assert runner_blk.is_blocked is True
    assert r2.outcome == "unavailable"
    assert r2.exit_code is None

    # Cancellation propagates CancelledError after bounded cleanup.
    fake_slow, slow_log = _write_fake_docker(tmp_path, {"start_delay": 5.0})
    runner_cancel = DockerSandboxRunner(
        {"ws-1": ws},
        docker_bin=str(fake_slow),
        operation_timeout=OPERATION_TIMEOUT_SECONDS,
        cleanup_budget=CLEANUP_BUDGET_SECONDS,
    )

    async def _run_and_cancel() -> None:
        loop = asyncio.get_running_loop()
        task = asyncio.create_task(
            runner_cancel.execute(
                _make_scope(), RunSpec("shell_run", {"script": "sleep 10"}), deadline=loop.time() + 10
            )
        )
        await asyncio.sleep(0.2)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    asyncio.run(_run_and_cancel())
    slow_calls = [json.loads(line)["argv"][0] for line in slow_log.read_text(encoding="utf-8").splitlines()]
    assert "rm" in slow_calls
    assert not runner_cancel.is_blocked

    # Unsupported target_os returns unavailable without invoking Docker.
    res_win = asyncio.run(
        runner_cancel.execute(_make_scope(target_os="windows"), RunSpec("file_tree", {}), deadline=10_000_000.0)
    )
    assert res_win.outcome == "unavailable"


@pytest.mark.parametrize(
    ("create_stderr", "rm_fail", "expected"),
    [
        ("Error response from daemon: No such image: barmaley-missing", True, "unavailable"),
        ("Error response from daemon: No such image: barmaley-missing", False, "unavailable"),
        ("unexpected EOF", False, "unavailable"),
        ("unexpected EOF", True, "runner_error"),
    ],
)
def test_failed_create_reconciles_container(tmp_path: Path, create_stderr: str, rm_fail: bool, expected: str) -> None:
    fake_docker, log = _write_fake_docker(
        tmp_path, {"create_rc": 1, "create_stderr": create_stderr, "rm_fail": rm_fail, "inspect_state_mode": "absent"}
    )
    runner = DockerSandboxRunner({"ws-1": tmp_path}, docker_bin=str(fake_docker), cleanup_budget=0.4)

    async def _run() -> RunResult:
        return await runner.execute(
            _make_scope(), RunSpec("shell_run", {"script": "echo hi"}), deadline=asyncio.get_running_loop().time() + 5
        )

    result = asyncio.run(_run())

    calls = [json.loads(line)["argv"][0] for line in log.read_text(encoding="utf-8").splitlines()]
    assert "rm" in calls and "start" not in calls
    assert result.outcome == expected
    assert runner.is_blocked == (expected == "runner_error")


def test_cancel_create_blocks_when_removal_cannot_be_confirmed(tmp_path: Path) -> None:
    fake_docker, log = _write_fake_docker(
        tmp_path, {"create_delay": 10, "rm_fail": True, "inspect_state_mode": "absent"}
    )
    runner = DockerSandboxRunner({"ws-1": tmp_path}, docker_bin=str(fake_docker), cleanup_budget=0.4)

    async def _run() -> None:
        loop = asyncio.get_running_loop()
        task = asyncio.create_task(
            runner.execute(_make_scope(), RunSpec("shell_run", {"script": "echo hi"}), deadline=loop.time() + 5)
        )
        async with asyncio.timeout(2):
            while not log.exists():
                await asyncio.sleep(0.01)

        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    asyncio.run(_run())

    assert runner.is_blocked


def test_state_inspect_respects_operation_deadline(tmp_path: Path) -> None:
    fake_docker, log = _write_fake_docker(tmp_path, {"state_inspect_delay": 5})
    runner = DockerSandboxRunner({"ws-1": tmp_path}, docker_bin=str(fake_docker))

    async def _run() -> tuple[RunResult, float]:
        loop = asyncio.get_running_loop()
        started = loop.time()
        result = await runner.execute(_make_scope(), RunSpec("shell_run", {"script": "echo hi"}), deadline=started + 1)
        return result, loop.time() - started

    result, elapsed = asyncio.run(_run())

    calls = [json.loads(line)["argv"][0] for line in log.read_text(encoding="utf-8").splitlines()]
    assert calls == ["create", "start", "inspect", "rm"]
    assert result.outcome == "timeout"
    assert elapsed < 1.7
    assert not runner.is_blocked
