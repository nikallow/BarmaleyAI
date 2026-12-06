import asyncio
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import UUID, uuid4

import pytest

from assistant.bootstrap import main
from assistant.channels.cli import _deliver, _print_task, _write
from assistant.config import load_settings
from assistant.domain.errors import UnavailableError
from assistant.domain.identity import RequestKey
from assistant.domain.tasks import TaskStatus, TaskView


def test_cli_help_exits_zero(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    monkeypatch.setattr(sys, "argv", ["assistant", "--help"])

    with pytest.raises(SystemExit) as exc_info:
        main()

    assert exc_info.value.code == 0
    captured = capsys.readouterr()
    assert "check-config" in captured.out
    assert "serve" in captured.out
    assert "chat" in captured.out


def test_check_config_valid_and_invalid(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    valid_env = {
        "ASSISTANT_OWNER_ID": "owner-1",
        "ASSISTANT_WORKSPACE_ID": "ws-1",
        "ASSISTANT_WORKSPACE_PATH": str(tmp_path),
        "ASSISTANT_TIMEZONE": "UTC",
        "ASSISTANT_POLICY_VERSION": "1",
        "ASSISTANT_WORKSPACE_VERSION": "1",
        "ASSISTANT_DATABASE_URL": "postgresql://assistant:secret@127.0.0.1:5432/assistant_db",
        "LITELLM_BASE_URL": "http://127.0.0.1:4000/v1",
        "LITELLM_API_KEY": "sk-test",
        "ASSISTANT_CONTEXT_WINDOW": "8192",
    }
    settings = load_settings(valid_env)

    assert settings.owner_id == "owner-1"
    assert settings.docker.shell == "bash"

    monkeypatch.setattr(sys, "argv", ["assistant", "check-config"])
    for key, value in valid_env.items():
        monkeypatch.setenv(key, value)

    assert main() == 0
    assert "valid" in capsys.readouterr().out.lower()

    monkeypatch.delenv("ASSISTANT_OWNER_ID")

    assert main() == 2
    assert "Invalid configuration" in capsys.readouterr().err


def test_terminal_sanitization_escapes_bidi_and_control(capsys: pytest.CaptureFixture[str]) -> None:
    raw = "safe\x1b[31mred\u202ereversed\n\tok"

    _write(raw)

    sanitized = capsys.readouterr().out

    assert "\x1b" not in sanitized
    assert "\u202e" not in sanitized
    assert "\\x1b" in sanitized
    assert "\\u202e" in sanitized
    assert "\n\tok" in sanitized


def test_deliver_retries_once_with_same_request_key() -> None:
    seen_keys: list[str] = []

    async def flaky(request: RequestKey) -> UUID:
        await asyncio.sleep(0)
        seen_keys.append(request.key)
        if len(seen_keys) == 1:
            msg = "store_unavailable"
            raise UnavailableError(msg, "transient")
        return uuid4()

    asyncio.run(_deliver("owner-1", flaky))

    assert len(seen_keys) == 2
    assert seen_keys[0] == seen_keys[1]


@pytest.mark.parametrize("status", ["failed", "cancelled", "uncertain"])
def test_print_task_shows_known_effects_for_unsuccessful_tasks(
    status: TaskStatus, capsys: pytest.CaptureFixture[str]
) -> None:
    view = TaskView(
        id=7,
        owner_id="owner-1",
        conversation_id=uuid4(),
        source="cli",
        kind="effect",
        status=status,
        queue_expires_at=datetime.now(UTC) + timedelta(minutes=5),
        execution_deadline_at=datetime.now(UTC) + timedelta(minutes=5),
        cancel_requested=status == "cancelled",
        final_text=None,
        error_code="cleanup_unconfirmed" if status == "failed" else status,
        known_effects=("file_replace (notes.txt): succeeded",),
    )

    _print_task(view)

    output = capsys.readouterr().out

    assert f"Task 7: {status}" in output
    assert "Known effects: file_replace (notes.txt): succeeded" in output
