from datetime import UTC, datetime

import pytest

from assistant.agent.context import history_groups
from assistant.domain.json import parse_json
from assistant.domain.memory import Embedding, HistoryItem
from assistant.domain.messages import AssistantMessage, TextMessage, ToolCall, ToolMessage, Transcript
from assistant.domain.reminders import parse_reminder
from assistant.domain.tasks import reconcile_status
from assistant.tools.catalog import BUILTINS, relative_path


def test_json_rejects_duplicate_and_nonfinite() -> None:
    for value in ('{"a":1,"a":2}', '{"n":NaN}', '{"n":1e999}', '{"x":"\\u0000"}', '{"x":"\\ud800"}'):
        with pytest.raises(ValueError, match=r"Duplicate|Non-finite|NUL|surrogate|utf-8"):
            parse_json(value, max_bytes=1024)


def test_embedding_float32_and_nonzero() -> None:
    for values in ((0.0,), (float("nan"),), (1e-100,), (1e100,)):
        with pytest.raises(ValueError, match=r"float32|finite|nonzero"):
            Embedding("test", values)

    assert Embedding("test", (1.0, 0.0)).values == (1.0, 0.0)


def test_catalog_defaults_and_validation() -> None:
    specs = {definition.name: definition for definition in BUILTINS}

    assert specs["file_tree"].validate("{}") == {"path": ".", "max_depth": 4, "max_entries": 200}

    for invalid in ('{"path":"../file"}', '{"path":"file","start_line":true}', '{"path":"file","offset":0}'):
        with pytest.raises(ValueError, match=r"Forbidden|integer|Unknown"):
            specs["file_read"].validate(invalid)

    with pytest.raises(ValueError, match="blank"):
        specs["shell_run"].validate('{"script":" "}')

    assert relative_path("src//./app.py", allow_root=False) == "src/app.py"


def test_transcript_requires_pairs_and_unique_ids() -> None:
    user = TextMessage("user", "Read")
    call = AssistantMessage(None, (ToolCall("a", "file_read", "{}"),))
    result = ToolMessage("a", "{}")
    answer = AssistantMessage("Done")

    assert Transcript((user, call, result, answer)).final_text == "Done"

    with pytest.raises(ValueError, match="Unpaired"):
        Transcript((user, call, answer))

    with pytest.raises(ValueError, match="Duplicate"):
        Transcript((user, call, result, call, result, answer))


def test_history_groups_events_separately() -> None:
    items = (
        HistoryItem(1, 1, "message", {"role": "user", "content": "Hi"}),
        HistoryItem(2, 1, "message", {"role": "assistant", "content": "Hi"}),
        HistoryItem(3, 2, "event", {"name": "confirmed"}),
        HistoryItem(4, 2, "event", {"name": "completed"}),
    )

    assert [len(group) for group in history_groups(items)] == [2, 1, 1]

    with pytest.raises(ValueError, match="Event splits"):
        history_groups((items[0], items[2], items[1]))


def test_uncertain_precedes_cancellation() -> None:
    assert reconcile_status(proposed="completed", cancel_requested=True, unresolved_effect=True) == "uncertain"
    assert reconcile_status(proposed="completed", cancel_requested=True, unresolved_effect=False) == "cancelled"


def test_reminder_timezone_and_dst() -> None:
    now = datetime(2026, 1, 1, tzinfo=UTC)

    draft = parse_reminder("Test", "2026-10-25T02:30:00+02:00", "Europe/Berlin", now=now)

    assert draft.scheduled_at == datetime(2026, 10, 25, 0, 30, tzinfo=UTC)

    other = parse_reminder("Test", "2026-10-25T02:30:00+01:00", "Europe/Berlin", now=now)

    assert other.scheduled_at.hour == 1

    with pytest.raises(ValueError, match="timezone"):
        parse_reminder("Test", "2026-03-29T02:30:00+01:00", "Europe/Berlin", now=now)
